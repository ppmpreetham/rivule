use std::io;
use std::net::SocketAddr;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use fallible_iterator::FallibleIterator;
use pg_walstream::CancellationToken;
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::{
    ChannelBinding, SCRAM_SHA_256, SCRAM_SHA_256_PLUS, ScramSha256,
};
use postgres_protocol::message::backend::{ErrorFields, Header, Message};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_postgres::config::{SslMode, SslNegotiation};
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_util::either::Either;

use super::catalog::STREAMING;
use super::config::{Config, session_options};
use super::tls::{Failure as TlsFailure, Fallback, Session, Tls};

const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);
const CHUNK: usize = 64 * 1024;
const HEADROOM: usize = 8 * 1024;
const POSTGRES_EPOCH_MILLIS: u128 = 946_684_800_000;
const UNSUPPORTED: &str = "Check that you have configured the pg_hba.conf file to include the client's IP address or subnet, and that it is using an authentication scheme supported by the driver.";

#[derive(Debug, Default)]
pub struct Server {
    pub severity: Box<str>,
    pub code: Box<str>,
    pub message: Box<str>,
    pub detail: Option<Box<str>>,
    pub hint: Option<Box<str>>,
    pub place: Option<Box<str>>,
}

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Tls(#[from] TlsFailure),
    #[error("The server does not support SSL.")]
    NoTls,
    #[error("{}: {}", .0.severity, .0.message)]
    Server(Box<Server>),
    #[error("The authentication type {0} is not supported. {UNSUPPORTED}")]
    Authentication(u8),
    #[error("none of the server's SASL mechanisms are supported")]
    Sasl,
    #[error("Protocol error.  Session setup failed.")]
    Protocol,

    #[error("the server ended the replication stream")]
    Ended,
    #[error("Operation cancelled")]
    Cancelled,
}

impl Failure {
    #[must_use]
    pub fn server(&self) -> Option<&Server> {
        match self {
            Self::Server(server) => Some(server),
            _ => None,
        }
    }

    #[must_use]
    pub fn sqlstate(&self) -> Option<SqlState> {
        self.server()
            .filter(|server| !server.code.is_empty())
            .map(|server| SqlState::from_code(&server.code))
    }

    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    fn refused(&self) -> bool {
        self.sqlstate() == Some(SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    }

    const fn failed_io(&self) -> bool {
        matches!(self, Self::Io(_))
    }
}

pub struct Rows(Vec<Vec<Option<String>>>);

impl Rows {
    #[must_use]
    pub fn value(&self, row: usize, column: usize) -> Option<&str> {
        self.0.get(row)?.get(column)?.as_deref()
    }
}

enum Incoming {
    Message(Message),
    CopyBoth,
}

pub struct Replication {
    wire: Either<TcpStream, Tls<TcpStream>>,
    input: BytesMut,
    output: BytesMut,
    peer: SocketAddr,
    key: Option<(i32, i32)>,
}

#[derive(Clone, Copy)]
pub struct Cancel {
    peer: SocketAddr,
    process: i32,
    secret: i32,
}

impl Cancel {
    pub async fn send(self) {
        let sent = timeout(CANCEL_TIMEOUT, self.request())
            .await
            .unwrap_or_else(|elapsed| Err(elapsed.into()));
        if let Err(error) = sent {
            tracing::debug!(%error, "Ignoring exception on cancel request");
        }
    }

    async fn request(self) -> io::Result<()> {
        let mut tcp = TcpStream::connect(self.peer).await?;
        let mut request = BytesMut::new();
        frontend::cancel_request(self.process, self.secret, &mut request);
        tcp.write_all(&request).await?;
        tcp.read_to_end(&mut Vec::new()).await.map(drop)
    }
}

impl Replication {
    pub async fn connect(config: &Config) -> Result<Self, Failure> {
        let session = config.tls.load();
        let fallback = session.fallback();
        let first = match fallback {
            Fallback::Encrypted => Self::open(config, session, SslMode::Disable).await,
            Fallback::Never | Fallback::Plain => {
                Self::open(config, session, session.ssl_mode()).await
            }
        };
        let error = match first {
            Ok(connected) => return Ok(connected),
            Err(error) => error,
        };
        let retried = match fallback {
            Fallback::Encrypted if error.refused() || error.failed_io() => {
                Self::open(config, config.tls.encrypted(), SslMode::Require).await
            }
            Fallback::Plain if error.refused() => {
                Self::open(config, session, SslMode::Disable).await
            }
            _ => return Err(error),
        };
        retried.map_err(|retry| {
            let retry: &dyn std::error::Error = &retry;
            tracing::warn!(error = retry, "the connection failed again with the other TLS mode");
            error
        })
    }

    async fn open(config: &Config, session: Session<'_>, mode: SslMode) -> Result<Self, Failure> {
        let mut tcp = TcpStream::connect((config.host.as_str(), config.port)).await?;
        tcp.set_nodelay(true)?;
        let peer = tcp.peer_addr()?;
        let wire = match mode {
            SslMode::Disable => Either::Left(tcp),
            _ if session.negotiation() == SslNegotiation::Postgres
                && !accepts_tls(&mut tcp).await? =>
            {
                if mode == SslMode::Require {
                    return Err(Failure::NoTls);
                }
                Either::Left(tcp)
            }
            _ => {
                let mut connector = session.connector();
                let handshake = match MakeTlsConnect::<TcpStream>::make_tls_connect(
                    &mut connector,
                    &config.host,
                ) {
                    Ok(handshake) => handshake,
                    Err(never) => match never {},
                };
                Either::Right(handshake.connect(tcp).await?)
            }
        };
        let input = BytesMut::with_capacity(CHUNK);
        let mut connection = Self { wire, input, output: BytesMut::new(), peer, key: None };
        connection.start(config).await?;
        Ok(connection)
    }

    async fn start(&mut self, config: &Config) -> Result<(), Failure> {
        let parameters = [
            ("user", config.user.as_str()),
            ("database", config.database.as_str()),
            ("client_encoding", "UTF8"),
            ("replication", "database"),
            ("options", session_options()),
            ("application_name", STREAMING),
        ];
        frontend::startup_message(parameters, &mut self.output)?;
        self.send().await?;
        self.authenticate(config).await?;
        loop {
            match self.message().await? {
                Message::ReadyForQuery(_) => return Ok(()),
                Message::BackendKeyData(body) => {
                    self.key = Some((body.process_id(), body.secret_key()));
                }
                Message::ParameterStatus(_) => {}
                Message::NoticeResponse(body) => notice(&server(body.fields())?),
                Message::ErrorResponse(body) => return Err(failed(body.fields())?),
                _ => return Err(Failure::Protocol),
            }
        }
    }

    #[must_use]
    pub fn cancel(&self) -> Option<Cancel> {
        let (process, secret) = self.key?;
        Some(Cancel { peer: self.peer, process, secret })
    }

    async fn authenticate(&mut self, config: &Config) -> Result<(), Failure> {
        let password = config.password.as_bytes();
        match self.message().await? {
            Message::AuthenticationOk => return Ok(()),
            Message::AuthenticationCleartextPassword => self.password(password).await?,
            Message::AuthenticationMd5Password(body) => {
                let hashed = md5_hash(config.user.as_bytes(), password, body.salt());
                self.password(hashed.as_bytes()).await?;
            }
            Message::AuthenticationSasl(body) => {
                let mut mechanisms = body.mechanisms();
                let (mut plain, mut plus) = (false, false);
                while let Some(mechanism) = mechanisms.next()? {
                    plain |= mechanism == SCRAM_SHA_256;
                    plus |= mechanism == SCRAM_SHA_256_PLUS;
                }
                self.scram(password, plain, plus).await?;
            }
            Message::AuthenticationKerberosV5 => return Err(Failure::Authentication(2)),
            Message::AuthenticationScmCredential => return Err(Failure::Authentication(6)),
            Message::AuthenticationGss => return Err(Failure::Authentication(7)),
            Message::AuthenticationSspi => return Err(Failure::Authentication(9)),
            Message::ErrorResponse(body) => return Err(failed(body.fields())?),
            _ => return Err(Failure::Protocol),
        }
        match self.message().await? {
            Message::AuthenticationOk => Ok(()),
            Message::ErrorResponse(body) => Err(failed(body.fields())?),
            _ => Err(Failure::Protocol),
        }
    }

    async fn password(&mut self, password: &[u8]) -> Result<(), Failure> {
        frontend::password_message(password, &mut self.output)?;
        self.send().await
    }

    async fn scram(&mut self, password: &[u8], plain: bool, plus: bool) -> Result<(), Failure> {
        let bound = match &self.wire {
            Either::Left(_) => None,
            Either::Right(tls) => tls.binding(),
        };
        let (binding, mechanism) = match (plus, plain, bound) {
            (true, _, Some(bound)) => {
                (ChannelBinding::tls_server_end_point(bound), SCRAM_SHA_256_PLUS)
            }
            (true, _, None) | (false, true, None) => (ChannelBinding::unsupported(), SCRAM_SHA_256),
            (false, true, Some(_)) => (ChannelBinding::unrequested(), SCRAM_SHA_256),
            (false, false, _) => return Err(Failure::Sasl),
        };
        let mut scram = ScramSha256::new(password, binding);
        frontend::sasl_initial_response(mechanism, scram.message(), &mut self.output)?;
        self.send().await?;
        match self.message().await? {
            Message::AuthenticationSaslContinue(body) => scram.update(body.data())?,
            Message::ErrorResponse(body) => return Err(failed(body.fields())?),
            _ => return Err(Failure::Protocol),
        }
        frontend::sasl_response(scram.message(), &mut self.output)?;
        self.send().await?;
        match self.message().await? {
            Message::AuthenticationSaslFinal(body) => Ok(scram.finish(body.data())?),
            Message::ErrorResponse(body) => Err(failed(body.fields())?),
            _ => Err(Failure::Protocol),
        }
    }

    pub async fn query(&mut self, sql: &str) -> Result<Rows, Failure> {
        frontend::query(sql, &mut self.output)?;
        self.send().await?;
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            match self.incoming().await? {
                Incoming::Message(Message::DataRow(body)) => {
                    let text = |range: Option<std::ops::Range<usize>>| {
                        range.map(|range| {
                            String::from_utf8_lossy(&body.buffer()[range]).into_owned()
                        })
                    };
                    rows.push(body.ranges().map(|range| Ok(text(range))).collect()?);
                }
                Incoming::Message(Message::ErrorResponse(body)) => {
                    error = Some(failed(body.fields())?);
                }
                Incoming::Message(Message::ReadyForQuery(_)) => {
                    return error.map_or(Ok(Rows(rows)), Err);
                }
                Incoming::Message(Message::NoticeResponse(body)) => notice(&server(body.fields())?),
                Incoming::Message(
                    Message::RowDescription(_)
                    | Message::CommandComplete(_)
                    | Message::EmptyQueryResponse
                    | Message::ParameterStatus(_),
                ) => {}
                Incoming::Message(_) | Incoming::CopyBoth => return Err(Failure::Protocol),
            }
        }
    }

    pub async fn stream(&mut self, command: &str) -> Result<(), Failure> {
        tracing::debug!(command, "starting the replication stream");
        frontend::query(command, &mut self.output)?;
        self.send().await?;
        let mut error = None;
        loop {
            match self.incoming().await? {
                Incoming::CopyBoth => return Ok(()),
                Incoming::Message(Message::ErrorResponse(body)) => {
                    error = Some(failed(body.fields())?);
                }
                Incoming::Message(Message::ReadyForQuery(_)) => {
                    return Err(error.unwrap_or(Failure::Protocol));
                }
                Incoming::Message(Message::NoticeResponse(body)) => notice(&server(body.fields())?),
                Incoming::Message(
                    Message::RowDescription(_)
                    | Message::DataRow(_)
                    | Message::CommandComplete(_)
                    | Message::ParameterStatus(_),
                ) => {}
                Incoming::Message(_) => return Err(Failure::Protocol),
            }
        }
    }

    pub async fn next(&mut self, stop: &CancellationToken) -> Result<Bytes, Failure> {
        tokio::select! {
            biased;
            () = stop.cancelled() => Err(Failure::Cancelled),
            copied = self.copied() => copied,
        }
    }

    async fn copied(&mut self) -> Result<Bytes, Failure> {
        loop {
            match self.message().await? {
                Message::CopyData(body) => return Ok(body.into_bytes()),
                Message::NoticeResponse(body) => notice(&server(body.fields())?),
                Message::ParameterStatus(_) => {}
                Message::ErrorResponse(body) => return Err(failed(body.fields())?),
                Message::CopyDone => return Err(Failure::Ended),
                _ => return Err(Failure::Protocol),
            }
        }
    }

    pub async fn report(
        &mut self,
        [received, flushed, applied]: [u64; 3],
        reply: bool,
    ) -> Result<(), Failure> {
        tracing::debug!(received, flushed, applied, reply, "standby status update");
        self.output.put_u8(b'd');
        self.output.put_i32(38);
        self.output.put_u8(b'r');
        self.output.put_u64(received);
        self.output.put_u64(flushed);
        self.output.put_u64(applied);
        self.output.put_i64(clock());
        self.output.put_u8(u8::from(reply));
        self.send().await
    }

    async fn send(&mut self) -> Result<(), Failure> {
        self.wire.write_all_buf(&mut self.output).await?;
        Ok(self.wire.flush().await?)
    }

    async fn message(&mut self) -> Result<Message, Failure> {
        match self.incoming().await? {
            Incoming::Message(message) => Ok(message),
            Incoming::CopyBoth => Err(Failure::Protocol),
        }
    }

    async fn incoming(&mut self) -> Result<Incoming, Failure> {
        loop {
            if let Some(header) = Header::parse(&self.input)?
                && header.tag() == b'W'
            {
                let length = header.len() as usize + 1;
                if self.input.len() >= length {
                    self.input.advance(length);
                    return Ok(Incoming::CopyBoth);
                }
            } else if let Some(message) = Message::parse(&mut self.input)? {
                return Ok(Incoming::Message(message));
            }
            if self.input.capacity() - self.input.len() < HEADROOM {
                self.input.reserve(CHUNK);
            }
            if self.wire.read_buf(&mut self.input).await? == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }
    }
}

async fn accepts_tls(tcp: &mut TcpStream) -> Result<bool, Failure> {
    let mut request = BytesMut::new();
    frontend::ssl_request(&mut request);
    tcp.write_all(&request).await?;
    Ok(tcp.read_u8().await? == b'S')
}

fn clock() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_millis());
    (now.saturating_sub(POSTGRES_EPOCH_MILLIS) * 1000) as i64
}

fn server(mut fields: ErrorFields<'_>) -> io::Result<Server> {
    let mut server = Server::default();
    while let Some(field) = fields.next()? {
        let value = String::from_utf8_lossy(field.value_bytes()).into();
        match field.type_() {
            b'S' => server.severity = value,
            b'C' => server.code = value,
            b'M' => server.message = value,
            b'D' => server.detail = Some(value),
            b'H' => server.hint = Some(value),
            b'W' => server.place = Some(value),
            _ => tracing::trace!(field = field.type_(), %value, "server error field not shown"),
        }
    }
    Ok(server)
}

fn failed(fields: ErrorFields<'_>) -> io::Result<Failure> {
    Ok(Failure::Server(Box::new(server(fields)?)))
}

fn notice(server: &Server) {
    tracing::debug!("Server-side message: '{}', state = {}, code = 0", server.message, server.code);
}

#[cfg(test)]
mod tests {
    use bytes::{BufMut, BytesMut};
    use pg_walstream::CancellationToken;
    use postgres_protocol::authentication::md5_hash;
    use rivule_config::Properties;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::super::config::Config;
    use super::{Cancel, Failure, Replication};

    type Outcome = Result<(), Box<dyn std::error::Error + Send + Sync>>;

    fn config(port: u16, extra: &str) -> Config {
        let text = format!(
            "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=127.0.0.1\n\
             debezium.source.database.port={port}\ndebezium.source.database.user=u\n\
             debezium.source.database.password=p\ndebezium.source.database.dbname=d\n{extra}"
        );
        Config::new(&mut Properties::parse(&text).expect("properties")).expect("config")
    }

    fn message(tag: u8, body: &[u8]) -> BytesMut {
        let mut out = BytesMut::new();
        out.put_u8(tag);
        out.put_i32(i32::try_from(body.len()).expect("length") + 4);
        out.put_slice(body);
        out
    }

    async fn read(socket: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
        let tag = socket.read_u8().await?;
        let mut body = vec![0; socket.read_i32().await? as usize - 4];
        socket.read_exact(&mut body).await?;
        Ok((tag, body))
    }

    async fn walsender(listener: TcpListener) -> Outcome {
        let (mut socket, _) = listener.accept().await?;
        let mut startup = vec![0; socket.read_i32().await? as usize - 4];
        socket.read_exact(&mut startup).await?;
        let text = String::from_utf8_lossy(&startup);
        assert!(text.contains("replication\0database\0"));
        assert!(text.contains("application_name\0Debezium Streaming\0"));
        socket.write_all(&message(b'R', &[0, 0, 0, 5, 1, 2, 3, 4])).await?;
        let (tag, password) = read(&mut socket).await?;
        assert_eq!(
            (tag, &password[..]),
            (b'p', format!("{}\0", md5_hash(b"u", b"p", [1, 2, 3, 4])).as_bytes())
        );
        socket.write_all(&message(b'R', &[0, 0, 0, 0])).await?;
        socket.write_all(&message(b'S', b"server_version\x0018\0")).await?;
        socket.write_all(&message(b'K', &[0, 0, 0, 7, 0, 0, 0, 9])).await?;
        socket.write_all(&message(b'Z', b"I")).await?;
        assert_eq!(read(&mut socket).await?, (b'Q', b"IDENTIFY_SYSTEM\0".to_vec()));
        let mut row = BytesMut::new();
        row.put_i16(4);
        for value in [&b"7"[..], b"1", b"0/16B3748"] {
            row.put_i32(i32::try_from(value.len())?);
            row.put_slice(value);
        }
        row.put_i32(-1);
        socket.write_all(&message(b'D', &row)).await?;
        socket.write_all(&message(b'C', b"IDENTIFY_SYSTEM\0")).await?;
        socket.write_all(&message(b'Z', b"I")).await?;
        let (tag, command) = read(&mut socket).await?;
        assert_eq!((tag, &command[..]), (b'Q', &b"START_REPLICATION SLOT \"s\" LOGICAL 0/0\0"[..]));
        socket.write_all(&message(b'W', &[0, 0, 0])).await?;
        socket.write_all(&message(b'd', b"k12345678")).await?;
        let (tag, status) = read(&mut socket).await?;
        assert_eq!((tag, status.len(), status[0], status[8], status[33]), (b'd', 34, b'r', 5, 1));
        socket.write_all(&message(b'c', &[])).await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_walsender_is_logged_into_queried_and_streamed() -> Outcome {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config =
            config(listener.local_addr()?.port(), "debezium.source.database.sslmode=disable\n");
        let server = tokio::spawn(walsender(listener));
        let mut connection = Replication::connect(&config).await?;
        let key = connection.cancel().map(|cancel| (cancel.process, cancel.secret));
        assert_eq!(key, Some((7, 9)));
        let system = connection.query("IDENTIFY_SYSTEM").await?;
        assert_eq!((system.value(0, 2), system.value(0, 3)), (Some("0/16B3748"), None));
        connection.stream("START_REPLICATION SLOT \"s\" LOGICAL 0/0").await?;
        let stop = CancellationToken::new();
        assert_eq!(&connection.next(&stop).await?[..], b"k12345678");
        connection.report([5, 0, 0], true).await?;
        assert!(matches!(connection.next(&stop).await, Err(Failure::Ended)));
        stop.cancel();
        assert!(connection.next(&stop).await.is_err_and(|error| error.is_cancelled()));
        server.await?
    }

    #[tokio::test]
    async fn require_fails_when_the_server_refuses_tls() -> Outcome {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config =
            config(listener.local_addr()?.port(), "debezium.source.database.sslmode=require\n");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = [0; 8];
            socket.read_exact(&mut request).await?;
            assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
            socket.write_all(b"N").await?;
            Ok::<_, std::io::Error>(())
        });
        let failed = Replication::connect(&config).await.err().map(|error| error.to_string());
        assert_eq!(failed.as_deref(), Some("The server does not support SSL."));
        Ok(server.await??)
    }

    #[tokio::test]
    async fn a_cancel_request_goes_on_its_own_connection_like_pgjdbc() -> Outcome {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let peer = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = [0; 16];
            socket.read_exact(&mut request).await?;
            Ok::<_, std::io::Error>(request)
        });
        Cancel { peer, process: 7, secret: 9 }.send().await;
        assert_eq!(server.await??, [0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 7, 0, 0, 0, 9]);
        Ok(())
    }

    #[test]
    fn failures_read_like_pgjdbc() {
        let unsupported = Failure::Authentication(7).to_string();
        assert!(unsupported.starts_with("The authentication type 7 is not supported. Check"));
    }
}
