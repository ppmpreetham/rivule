use std::convert::Infallible;
use std::env::var;
use std::net::Ipv4Addr;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::{sleep, timeout};

use super::Error;
use super::exposition::Exposition;
use super::metrics::Meters;

const PORT: &str = "JMX_EXPORTER_PORT";
const CONFIG: &str = "JMX_EXPORTER_CONFIG";
const DEFAULT_CONFIG: &str = "config/metrics.yml";
const TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";
const HEALTHY: &str = "Exporter is healthy.\n";
const PAUSE: Duration = Duration::from_millis(100);
const HEADERS: Duration = Duration::from_secs(10);
const LIFETIME: Duration = Duration::from_secs(60);
const CONNECTIONS: usize = 16;

struct Shared {
    exposition: Exposition,
    connections: Semaphore,
}

pub struct Exporter {
    listener: TcpListener,
    shared: &'static Shared,
}

impl Exporter {
    pub async fn bind() -> Result<Option<Self>, Error> {
        let Some(port) = var(PORT).ok().filter(|port| !port.is_empty()) else { return Ok(None) };
        let port = port.parse::<u16>().map_err(|_| Error::ExporterPort(port.into()))?;
        if let Ok(config) = var(CONFIG)
            && config != DEFAULT_CONFIG
        {
            tracing::warn!(config, "only the rules of {DEFAULT_CONFIG} are applied to the metrics");
        }
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await;
        let listener = listener.map_err(Error::Exporter)?;
        let shared =
            Shared { exposition: Exposition::new()?, connections: Semaphore::new(CONNECTIONS) };
        Ok(Some(Self { listener, shared: Box::leak(Box::new(shared)) }))
    }

    pub async fn serve(self, meters: &'static Meters) -> Infallible {
        loop {
            let Ok(permit) = self.shared.connections.acquire().await else { continue };
            match self.listener.accept().await {
                Ok((stream, _)) => drop(tokio::spawn(answer(stream, meters, self.shared, permit))),
                Err(error) => {
                    tracing::warn!(%error, "a metrics connection was not accepted");
                    sleep(PAUSE).await;
                }
            }
        }
    }
}

async fn answer(
    stream: TcpStream,
    meters: &'static Meters,
    shared: &'static Shared,
    permit: SemaphorePermit<'static>,
) {
    let service = service_fn(move |request: Request<Incoming>| async move {
        Ok::<_, Infallible>(respond(request.uri().path(), meters, &shared.exposition))
    });
    let mut builder = http1::Builder::new();
    builder.timer(TokioTimer::new()).header_read_timeout(HEADERS);
    let served = timeout(LIFETIME, builder.serve_connection(TokioIo::new(stream), service)).await;
    if let Ok(Err(error)) = served {
        tracing::debug!(%error, "a metrics request failed");
    }
    drop(permit);
}

fn respond(path: &str, meters: &Meters, exposition: &Exposition) -> Response<Full<Bytes>> {
    let (status, body) = match path {
        "/metrics" => (StatusCode::OK, exposition.render(meters)),
        "/-/healthy" => (StatusCode::OK, HEALTHY.into()),
        _ => (StatusCode::NOT_FOUND, String::new()),
    };
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = status;
    response.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(TEXT));
    response
}
