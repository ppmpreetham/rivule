use std::convert::Infallible;
use std::env::var;
use std::io::Write;
use std::net::Ipv4Addr;
use std::time::Duration;

use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{
    ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, HeaderValue, TRANSFER_ENCODING,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use percent_encoding::percent_decode_str;
use rivule_config::java_trim;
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
const PLAIN: &str = "text/plain; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";
const OPEN_METRICS: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";
const PROTOBUF: &str =
    "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited";
const LANDING: &str = r#"<html>
<head><title>Prometheus Java Client</title></head>
<body>
<h1>Prometheus Java Client</h1>
<h2>Metrics Path</h2>
The metrics path is <a href="/metrics">/metrics</a>.
<h2>Name Filter</h2>
If you want to scrape only specific metrics, use the <tt>name[]</tt> parameter like this:
<ul>
<li><a href="/metrics?name[]=my_metric">/metrics?name[]=my_metric</a></li>
</ul>
You can also use multiple <tt>name[]</tt> parameters to query multiple metrics:
<ul>
<li><a href="/metrics?name[]=my_metric_a&name=my_metrics_b">/metrics?name[]=my_metric_a&amp;name=[]=my_metric_b</a></li>
</ul>
The <tt>name[]</tt> parameter can be used by the Prometheus server for scraping. Add the following snippet to your scrape job configuration in <tt>prometheus.yaml</tt>:
<pre>
params:
    name[]:
        - my_metric_a
        - my_metric_b
</pre>
<h2>Debug Parameter</h2>
The Prometheus Java metrics library supports multiple exposition formats.
The Prometheus server sends the <tt>Accept</tt> header to indicate which format it accepts.
By default, the Prometheus server accepts OpenMetrics text format, unless the Prometheus server is started with feature flag <tt>--enable-feature=native-histograms</tt>,
in which case the default is Prometheus protobuf.
The Prometheus Java metrics library supports a <tt>debug</tt> query parameter for viewing the different formats in a Web browser:
<ul>
<li><a href="/metrics?debug=openmetrics">/metrics?debug=openmetrics</a>: View OpenMetrics text format.</li>
<li><a href="/metrics?debug=text">/metrics?debug=text</a>: View Prometheus text format (this is the default when accessing the <a href="/metrics">/metrics</a> endpoint with a Web browser).</li>
<li><a href="/metrics?debug=prometheus-protobuf">/metrics?debug=prometheus-protobuf</a>: View a text representation of the Prometheus protobuf format.</li>
</ul>
Note that the <tt>debug</tt> parameter is only for viewing different formats in a Web browser, it should not be used by the Prometheus server for scraping. The Prometheus server uses the <tt>Accept</tt> header for indicating which format it accepts.
</body>
</html>
"#;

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
        Ok::<_, Infallible>(respond(&request, meters, &shared.exposition))
    });
    let mut builder = http1::Builder::new();
    builder.timer(TokioTimer::new()).header_read_timeout(HEADERS);
    let served = timeout(LIFETIME, builder.serve_connection(TokioIo::new(stream), service)).await;
    if let Ok(Err(error)) = served {
        tracing::debug!(%error, "a metrics request failed");
    }
    drop(permit);
}

fn respond<B>(
    request: &Request<B>,
    meters: &Meters,
    exposition: &Exposition,
) -> Response<Full<Bytes>> {
    let mut response = route(request, meters, exposition);
    if request.method() == Method::HEAD {
        let chunked = response.headers_mut().remove(TRANSFER_ENCODING).is_some();
        if chunked || response.status() == StatusCode::INTERNAL_SERVER_ERROR {
            *response.body_mut() = Full::default();
        }
    }
    response
}

fn route<B>(
    request: &Request<B>,
    meters: &Meters,
    exposition: &Exposition,
) -> Response<Full<Bytes>> {
    let path = percent_decode_str(request.uri().path()).decode_utf8_lossy();
    if path.starts_with("/-/healthy") {
        fixed(HEALTHY, PLAIN)
    } else if path.starts_with("/metrics") {
        metrics(request, meters, exposition).unwrap_or_else(|error| failure(&error))
    } else if path.starts_with('/') {
        fixed(LANDING, HTML)
    } else {
        let mut response = fixed("", PLAIN);
        *response.status_mut() = StatusCode::NOT_FOUND;
        response
    }
}

fn metrics<B>(
    request: &Request<B>,
    meters: &Meters,
    exposition: &Exposition,
) -> Result<Response<Full<Bytes>>, Malformed> {
    let query = request.uri().query();
    let names = parameters(query, "name[]")?;
    let scrape = exposition.scrape(meters, |name| {
        names.is_empty() || names.iter().any(|wanted| wanted.starts_with(name))
    });
    if let Some(debug) = parameters(query, "debug")?.first() {
        let (status, body) = match debug.as_str() {
            "openmetrics" => (StatusCode::OK, scrape.open_metrics().into_bytes()),
            "text" => (StatusCode::OK, scrape.text().into_bytes()),
            "prometheus-protobuf" => (StatusCode::OK, scrape.protobuf_text().into_bytes()),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, format!("debug={debug}: Unsupported query parameter. Valid values are 'openmetrics', 'text', and 'prometheus-protobuf'.").into_bytes()),
        };
        return Ok(chunked(status, PLAIN, body));
    }
    let accept =
        request.headers().get(ACCEPT).map(|value| String::from_utf8_lossy(value.as_bytes()));
    let accept = accept.as_deref().unwrap_or("");
    let (body, kind) = if accept.contains("application/vnd.google.protobuf")
        && accept.contains("proto=io.prometheus.client.MetricFamily")
    {
        (scrape.protobuf(), PROTOBUF)
    } else if accept.contains("application/openmetrics-text") {
        (scrape.open_metrics().into_bytes(), OPEN_METRICS)
    } else {
        (scrape.text().into_bytes(), TEXT)
    };
    if gzip(request) {
        let mut encoder =
            GzEncoder::new(Vec::with_capacity(body.len() / 4), Compression::default());
        let compressed = encoder.write_all(&body).and_then(|()| encoder.finish());
        let compressed =
            compressed.map_err(|error| Malformed(format!("java.io.IOException: {error}")))?;
        let mut response = chunked(StatusCode::OK, kind, compressed);
        response.headers_mut().insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        return Ok(response);
    }
    if body.is_empty() {
        return Ok(chunked(StatusCode::OK, kind, body));
    }
    Ok(with_type(Response::new(Full::new(Bytes::from(body))), kind))
}

fn gzip<B>(request: &Request<B>) -> bool {
    request.headers().get_all(ACCEPT_ENCODING).iter().any(|value| {
        String::from_utf8_lossy(value.as_bytes())
            .split(',')
            .any(|encoding| java_trim(encoding).eq_ignore_ascii_case("gzip"))
    })
}

fn with_type(mut response: Response<Full<Bytes>>, kind: &'static str) -> Response<Full<Bytes>> {
    response.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(kind));
    response
}

fn fixed(body: &'static str, kind: &'static str) -> Response<Full<Bytes>> {
    with_type(Response::new(Full::new(Bytes::from_static(body.as_bytes()))), kind)
}

fn chunked(status: StatusCode, kind: &'static str, body: Vec<u8>) -> Response<Full<Bytes>> {
    let mut response = with_type(Response::new(Full::new(Bytes::from(body))), kind);
    *response.status_mut() = status;
    response.headers_mut().insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
    response
}

fn failure(error: &Malformed) -> Response<Full<Bytes>> {
    let body = format!("An Exception occurred while scraping metrics: {}\n", error.0);
    let mut response = with_type(Response::new(Full::new(Bytes::from(body))), PLAIN);
    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    response
}

#[derive(Debug)]
struct Malformed(String);

fn parameters(query: Option<&str>, name: &str) -> Result<Vec<String>, Malformed> {
    let mut found = Vec::new();
    let pairs = query.into_iter().flat_map(|query| query.split('&'));
    for (key, value) in pairs.filter_map(|pair| pair.split_once('=')) {
        if decode(key)? == name {
            found.push(decode(value)?);
        }
    }
    Ok(found)
}

fn decode(text: &str) -> Result<String, Malformed> {
    let refused = |reason: &str| {
        Malformed(format!("java.lang.IllegalArgumentException: URLDecoder: {reason}"))
    };
    let mut out = String::with_capacity(text.len());
    let mut bytes = Vec::new();
    let mut rest = text;
    while let Some(char) = rest.chars().next() {
        rest = &rest[char.len_utf8()..];
        match char {
            '+' => out.push(' '),
            '%' => {
                bytes.clear();
                loop {
                    let mut digits = rest.chars();
                    let (Some(high), Some(low)) = (digits.next(), digits.next()) else {
                        return Err(refused("Incomplete trailing escape (%) pattern"));
                    };
                    bytes.push(hex(high, low).map_err(|reason| refused(&reason))?);
                    rest = digits.as_str();
                    match rest.strip_prefix('%') {
                        Some(next) => rest = next,
                        None => break,
                    }
                }
                out.push_str(&String::from_utf8_lossy(&bytes));
            }
            _ => out.push(char),
        }
    }
    Ok(out)
}

fn hex(high: char, low: char) -> Result<u8, String> {
    let invalid = |index: usize| {
        format!(
            "Illegal hex characters in escape (%) pattern - Error at index {index} in: \"{high}{low}\""
        )
    };
    let digit = |char: char, index| char.to_digit(16).ok_or_else(|| invalid(index));
    match high {
        '-' => match digit(low, 1)? {
            0 => Ok(0),
            _ => Err("Illegal hex characters in escape (%) pattern - negative value".into()),
        },
        '+' => digit(low, 1).map(|low| low as u8),
        _ => Ok((digit(high, 0)? * 16 + digit(low, 1)?) as u8),
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::io::Read;

    use bytes::Bytes;
    use flate2::read::GzDecoder;
    use http_body_util::{BodyExt, Full};
    use hyper::header::HeaderValue;
    use hyper::header::{
        ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING,
    };
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::super::exposition::Exposition;
    use super::super::metrics::{Meters, leaked};
    use super::{LANDING, decode, respond};

    fn meters() -> &'static Meters {
        let meters = leaked();
        meters.register();
        meters.snapshot.finished("s1.a", 4);
        meters
    }

    fn get(
        target: &str,
        headers: &[(&str, &str)],
        meters: &Meters,
    ) -> Result<Response<Full<Bytes>>, Box<dyn StdError>> {
        let mut request = Request::get(target);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        Ok(respond(&request.body(())?, meters, &Exposition::new()?))
    }

    async fn body(response: Response<Full<Bytes>>) -> Result<Vec<u8>, Box<dyn StdError>> {
        Ok(response.into_body().collect().await?.to_bytes().to_vec())
    }

    fn header<'a>(response: &'a Response<Full<Bytes>>, name: &str) -> Option<&'a [u8]> {
        response.headers().get(name).map(HeaderValue::as_bytes)
    }

    #[tokio::test]
    async fn paths_match_by_prefix_like_the_jdk_server() -> Result<(), Box<dyn StdError>> {
        let meters = meters();
        let landing = get("/other/page", &[], meters)?;
        assert_eq!(landing.status(), StatusCode::OK);
        assert_eq!(header(&landing, "content-type"), Some(&b"text/html; charset=utf-8"[..]));
        assert_eq!(body(landing).await?, LANDING.as_bytes());
        let healthy = get("/-/healthyz", &[], meters)?;
        assert_eq!(header(&healthy, "content-type"), Some(&b"text/plain; charset=utf-8"[..]));
        assert_eq!(body(healthy).await?, b"Exporter is healthy.\n");
        let metrics = get("/%6Detricsx", &[], meters)?;
        let text = String::from_utf8(body(metrics).await?)?;
        assert!(text.starts_with("# HELP debezium_metrics_"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn names_filter_by_prefix_of_the_requested_name() -> Result<(), Box<dyn StdError>> {
        let target = "/metrics?name%5B%5D=debezium_metrics_RowsScanned_total&name[]=nothing";
        let text = String::from_utf8(body(get(target, &[], meters())?).await?)?;
        let families = text.lines().filter(|line| line.starts_with("# TYPE")).count();
        assert_eq!(families, 1, "{text}");
        assert!(text.contains("debezium_metrics_RowsScanned{"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn accept_picks_the_format() -> Result<(), Box<dyn StdError>> {
        let meters = meters();
        let open = get(
            "/metrics",
            &[(ACCEPT.as_str(), "application/openmetrics-text; version=1.0.0")],
            meters,
        )?;
        assert_eq!(
            header(&open, CONTENT_TYPE.as_str()),
            Some(&b"application/openmetrics-text; version=1.0.0; charset=utf-8"[..])
        );
        let text = String::from_utf8(body(open).await?)?;
        assert!(text.ends_with("# EOF\n") && text.starts_with("# TYPE "), "{text}");
        let protobuf = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.7,text/plain;q=0.3";
        let binary = get("/metrics", &[(ACCEPT.as_str(), protobuf)], meters)?;
        assert!(
            header(&binary, CONTENT_TYPE.as_str())
                .is_some_and(|kind| kind.starts_with(b"application/vnd.google.protobuf"))
        );
        let plain = get("/metrics", &[(ACCEPT.as_str(), "*/*")], meters)?;
        assert_eq!(
            header(&plain, CONTENT_TYPE.as_str()),
            Some(&b"text/plain; version=0.0.4; charset=utf-8"[..])
        );
        Ok(())
    }

    #[tokio::test]
    async fn gzip_is_used_when_accepted() -> Result<(), Box<dyn StdError>> {
        let meters = meters();
        let zipped = get("/metrics", &[(ACCEPT_ENCODING.as_str(), "deflate, GZIP ")], meters)?;
        assert_eq!(header(&zipped, CONTENT_ENCODING.as_str()), Some(&b"gzip"[..]));
        assert_eq!(header(&zipped, TRANSFER_ENCODING.as_str()), Some(&b"chunked"[..]));
        let mut text = String::new();
        GzDecoder::new(&body(zipped).await?[..]).read_to_string(&mut text)?;
        assert_eq!(text, String::from_utf8(body(get("/metrics", &[], meters)?).await?)?);
        let weighted = get("/metrics", &[(ACCEPT_ENCODING.as_str(), "gzip;q=1")], meters)?;
        assert!(header(&weighted, CONTENT_ENCODING.as_str()).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn debug_and_bad_escapes_answer_like_the_scrape_handler() -> Result<(), Box<dyn StdError>>
    {
        let meters = meters();
        let unknown = get("/metrics?debug=x", &[], meters)?;
        assert_eq!(unknown.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            body(unknown).await?,
            b"debug=x: Unsupported query parameter. Valid values are 'openmetrics', 'text', and 'prometheus-protobuf'."
        );
        let debug = get(
            "/metrics?debug=prometheus-protobuf&name[]=debezium_metrics_RowsScanned",
            &[],
            meters,
        )?;
        let text = String::from_utf8(body(debug).await?)?;
        assert!(text.starts_with("name: \"debezium_metrics_RowsScanned\"\nhelp: \"java.util.Map<java.lang.String, java.lang.Long> (debezium.test<"), "{text}");
        assert!(text.ends_with("  label {\n    name: \"table\"\n    value: \"s1.a\"\n  }\n  gauge {\n    value: 4.0\n  }\n}\n"), "{text}");
        let broken = get("/metrics?x%zz=1", &[], meters)?;
        assert_eq!(broken.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            String::from_utf8(body(broken).await?)?,
            "An Exception occurred while scraping metrics: java.lang.IllegalArgumentException: URLDecoder: Illegal hex characters in escape (%) pattern - Error at index 0 in: \"zz\"\n"
        );
        Ok(())
    }

    #[test]
    fn query_text_is_decoded_like_url_decoder() {
        assert_eq!(decode("a+b%41%c3%a9%+1").ok().as_deref(), Some("a bAé\u{1}"));
        assert_eq!(decode("%-0").ok().as_deref(), Some("\0"));
        let message = |text| decode(text).err().map(|error| error.0);
        assert!(
            message("%4")
                .is_some_and(|text| text.ends_with("Incomplete trailing escape (%) pattern"))
        );
        assert!(message("%-1").is_some_and(|text| text.ends_with("pattern - negative value")));
        assert!(message("%+z").is_some_and(|text| text.ends_with("Error at index 1 in: \"+z\"")));
        assert_eq!(decode("%ff").ok().as_deref(), Some("\u{fffd}"));
    }

    async fn exchange(meters: &'static Meters, request: &str) -> Result<String, Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let exposition: &'static Exposition = Box::leak(Box::new(Exposition::new()?));
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accepted");
            let service = service_fn(move |request: Request<hyper::body::Incoming>| async move {
                Ok::<_, std::convert::Infallible>(respond(&request, meters, exposition))
            });
            http1::Builder::new().serve_connection(TokioIo::new(stream), service).await
        });
        let mut client = TcpStream::connect(address).await?;
        client.write_all(request.as_bytes()).await?;
        let mut answer = String::new();
        client.read_to_string(&mut answer).await?;
        server.await??;
        Ok(answer)
    }

    #[tokio::test]
    async fn head_on_chunked_answers_sends_no_length_like_the_jdk() -> Result<(), Box<dyn StdError>>
    {
        for target in ["/metrics", "/metrics?debug=text"] {
            let request = format!("HEAD {target} HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n");
            let answer = exchange(leaked(), &request).await?;
            let lower = answer.to_ascii_lowercase();
            assert!(lower.starts_with("http/1.1 200 ok\r\n"), "{answer}");
            assert!(!lower.contains(TRANSFER_ENCODING.as_str()), "{answer}");
            assert!(!lower.contains(CONTENT_LENGTH.as_str()), "{answer}");
            assert!(answer.ends_with("\r\n\r\n"), "{answer}");
        }
        let request = "HEAD /metrics?x%zz=1 HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n";
        let answer = exchange(leaked(), request).await?.to_ascii_lowercase();
        assert!(answer.starts_with("http/1.1 500 "), "{answer}");
        assert!(!answer.contains(CONTENT_LENGTH.as_str()), "{answer}");
        let request = "HEAD /metrics HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n";
        let answer = exchange(meters(), request).await?.to_ascii_lowercase();
        assert!(answer.contains("content-length: "), "{answer}");
        Ok(())
    }

    #[tokio::test]
    async fn empty_and_streamed_answers_are_chunked() -> Result<(), Box<dyn StdError>> {
        let request = "GET /metrics HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n";
        let answer = exchange(leaked(), request).await?;
        let lower = answer.to_ascii_lowercase();
        assert!(lower.contains("transfer-encoding: chunked\r\n"), "{answer}");
        assert!(!lower.contains(CONTENT_LENGTH.as_str()), "{answer}");
        assert!(answer.ends_with("\r\n\r\n0\r\n\r\n"), "{answer}");
        Ok(())
    }
}
