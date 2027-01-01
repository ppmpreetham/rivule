use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt::Display;
use std::future::{Future, ready};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::BytesMut;
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_postgres::Client;
use tokio_postgres::config::{SslMode, SslNegotiation};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_util::either::Either;

use super::replication::Failure;
use super::tls::{CONNECT_TIMEOUT, Fallback, Session, Settings, Tls, timed_out};

const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);
const LEAST: Duration = Duration::from_millis(1);

pub struct Wire(Either<TcpStream, Tls<TcpStream>>);

pub struct Ready;

#[derive(Clone, Copy)]
pub struct Attempt<'s> {
    session: Session<'s>,
    mode: SslMode,
    deadline: Instant,
}

pub trait Retry {
    fn refused(&self) -> bool;
    fn failed_io(&self) -> bool;
    fn timed_out(&self) -> bool;
}

pub async fn connect<'s, T, E, F>(
    settings: &'s Settings,
    mut attempt: impl FnMut(Attempt<'s>) -> F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
    E: Retry + StdError + 'static,
{
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let session = settings.load();
    let fallback = session.fallback();
    let first = match fallback {
        Fallback::Encrypted => attempt(Attempt { session, mode: SslMode::Disable, deadline }),
        Fallback::Never | Fallback::Plain => {
            attempt(Attempt { session, mode: session.ssl_mode(), deadline })
        }
    }
    .await;
    let error = match first {
        Ok(connected) => return Ok(connected),
        Err(error) => error,
    };
    let retried = match fallback {
        Fallback::Encrypted if error.refused() || error.failed_io() => {
            let session = settings.encrypted();
            attempt(Attempt { session, mode: SslMode::Require, deadline }).await
        }
        Fallback::Plain if error.refused() || error.timed_out() => {
            attempt(Attempt { session, mode: SslMode::Disable, deadline }).await
        }
        _ => return Err(error),
    };
    retried.map_err(|retry| {
        let retry: &dyn StdError = &retry;
        tracing::warn!(error = retry, "the connection failed again with the other TLS mode");
        error
    })
}

pub async fn open(
    host: &str,
    port: u16,
    Attempt { session, mode, deadline }: Attempt<'_>,
) -> Result<(Wire, SocketAddr), Failure> {
    let mut tcp = dial(host, port, deadline).await?;
    if mode == SslMode::Disable {
        return Wire::plain(tcp);
    }
    let limit = session.response_timeout().map_err(|error| Failure::Tls(error.into()))?;
    if session.negotiation() == SslNegotiation::Postgres {
        match answer(&mut tcp, limit).await? {
            b'S' => {}
            b'N' | b'E' if mode == SslMode::Require => return Err(Failure::NoTls),
            b'N' => return Wire::plain(tcp),
            b'E' => return Wire::plain(dial(host, port, deadline).await?),
            _ => return Err(Failure::SslSetup),
        }
    }
    let peer = tcp.peer_addr()?;
    let mut connector = session.connector();
    let handshake = match MakeTlsConnect::<TcpStream>::make_tls_connect(&mut connector, host) {
        Ok(handshake) => handshake,
        Err(never) => match never {},
    };
    Ok((Wire(Either::Right(handshake.connect(tcp).await?)), peer))
}

async fn dial(host: &str, port: u16, deadline: Instant) -> io::Result<TcpStream> {
    let deadline = deadline.max(Instant::now() + LEAST);
    let connecting = timeout_at(deadline, TcpStream::connect((host, port))).await;
    let tcp = connecting
        .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "Connect timed out")))?;
    tcp.set_nodelay(true)?;
    Ok(tcp)
}

async fn answer(tcp: &mut TcpStream, limit: Option<Duration>) -> Result<u8, Failure> {
    let mut request = BytesMut::new();
    frontend::ssl_request(&mut request);
    tcp.write_all(&request).await?;
    let read = tcp.read_u8();
    let answered = match limit {
        Some(limit) => timeout(limit, read).await.unwrap_or_else(|_| Err(timed_out())),
        None => read.await,
    };
    Ok(answered?)
}

pub async fn cancelled<E: Display>(request: impl Future<Output = Result<(), E>>) {
    match timeout(CANCEL_TIMEOUT, request).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => ignored(&error),
        Err(elapsed) => ignored(&elapsed),
    }
}

fn ignored(error: &dyn Display) {
    tracing::debug!(%error, "Ignoring exception on cancel request");
}

pub async fn cancel(client: &Client, host: &str, port: u16) {
    let token = client.cancel_token();
    cancelled(async {
        let tcp = dial(host, port, Instant::now() + CANCEL_TIMEOUT).await?;
        let (wire, _) = Wire::plain(tcp).map_err(io::Error::other)?;
        token.cancel_query_raw(wire, Ready).await.map_err(io::Error::other)
    })
    .await;
}

impl Wire {
    fn plain(tcp: TcpStream) -> Result<(Self, SocketAddr), Failure> {
        let peer = tcp.peer_addr()?;
        Ok((Self(Either::Left(tcp)), peer))
    }

    pub fn binding(&self) -> Option<Vec<u8>> {
        match &self.0 {
            Either::Left(_) => None,
            Either::Right(tls) => tls.binding(),
        }
    }
}

impl TlsConnect<Wire> for Ready {
    type Stream = Wire;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Wire, Infallible>>;

    fn connect(self, stream: Wire) -> Self::Future {
        ready(Ok(stream))
    }
}

impl TlsStream for Wire {
    fn channel_binding(&self) -> ChannelBinding {
        self.binding().map_or_else(ChannelBinding::none, ChannelBinding::tls_server_end_point)
    }
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(context, buffer)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(context)
    }
}
