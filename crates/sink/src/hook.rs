use std::fmt::{self, Display, Formatter};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;
use std::vec::IntoIter;

use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderValue, USER_AGENT};
use http::{Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::connect::dns::Name;
use hyper_util::client::legacy::{Client, Error as ClientError};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use percent_encoding::{CONTROLS, utf8_percent_encode};
use rivule_client::Keystore;
use rivule_config::{JavaUri, UriError, java_trim};
use tokio::net::lookup_host;
use tokio::time::{sleep, timeout};
use tower_service::Service;
use unicode_normalization::UnicodeNormalization;

use super::error::Error;
use super::retry::{Chain, Retry};

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(30);
const CONNECT_GRACE: Duration = Duration::from_millis(50);
const KEEP_ALIVE: Duration = Duration::from_secs(30);
const JAVA_AGENT: &str = "Java-http-client/21";

pub struct Target(Box<str>);

#[derive(Clone, Copy)]
struct Resolver {
    private: bool,
}

pub struct Hook {
    client: Client<HttpsConnector<HttpConnector<Resolver>>, Full<Bytes>>,
    timeout: Duration,
    target: Target,
    uri: Bytes,
    host: Option<HeaderValue>,
    authorization: Option<Result<HeaderValue, Box<str>>>,
    private: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum BadTarget {
    #[error(
        "The 'notification.http.url' value is invalid: HTTP notification URL must be provided when the 'http' notification channel is enabled"
    )]
    Missing,
    #[error(
        "The 'notification.http.url' value is invalid: HTTP notification URL is not a valid URL: {0}"
    )]
    Parse(UriError),
    #[error(
        "The 'notification.http.url' value is invalid: HTTP notification URL must be a valid http(s) URL with a host"
    )]
    Scheme,
    #[error("The 'notification.http.url' value is invalid: {0}")]
    Refused(Refusal),
}

#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    #[error("URL resolves to non-public address: {0}")]
    Private(JavaAddress),
    #[error("Cannot resolve host: {0}: {1}")]
    Unresolved(Box<str>, io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum Failure<'h> {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("port out of range:{0}")]
    Port(i32),
    #[error("HTTP {}", .0.as_u16())]
    Status(StatusCode),
    #[error("HTTP connect timed out")]
    ConnectTimeout,
    #[error("request timed out")]
    Timeout,
    #[error("null")]
    ConnectRefused,
    #[error("HTTP/1.1 header parser received no bytes")]
    NoHeaders,
    #[error("fixed content-length: {expected}, bytes received: {received}")]
    ShortBody { expected: u64, received: u64 },
    #[error("invalid header value: \"{0}\"")]
    Header(&'h str),
    #[error(transparent)]
    Request(http::Error),
    #[error(transparent)]
    Exchange(ClientError),
    #[error(transparent)]
    Body(hyper::Error),
}

#[derive(Debug)]
pub struct JavaAddress(IpAddr);

impl Display for JavaAddress {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.0 {
            IpAddr::V4(address) => address.fmt(f),
            IpAddr::V6(address) => {
                address.segments().iter().enumerate().try_for_each(|(at, segment)| {
                    let colon = if at == 0 { "" } else { ":" };
                    write!(f, "{colon}{segment:x}")
                })
            }
        }
    }
}

type Cause = dyn std::error::Error + 'static;

fn causes(error: &Cause) -> impl Iterator<Item = &Cause> {
    std::iter::successors(Some(error), |&error| error.source())
}

fn kind_of(error: &Cause, kinds: &[io::ErrorKind]) -> bool {
    causes(error)
        .any(|cause| cause.downcast_ref::<io::Error>().is_some_and(|io| kinds.contains(&io.kind())))
}

fn closed(error: &Cause) -> bool {
    let kinds = [
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::UnexpectedEof,
    ];
    kind_of(error, &kinds)
        || causes(error).any(|cause| {
            cause.downcast_ref::<hyper::Error>().is_some_and(hyper::Error::is_incomplete_message)
        })
}

fn connect_timeout(error: &ClientError) -> bool {
    error.is_connect() && kind_of(error, &[io::ErrorKind::TimedOut])
}

impl Failure<'_> {
    fn rebound(&self) -> bool {
        matches!(self, Self::Exchange(error) if causes(error).any(Cause::is::<Refusal>))
    }
}

impl From<ClientError> for Failure<'_> {
    fn from(error: ClientError) -> Self {
        if connect_timeout(&error) {
            Self::ConnectTimeout
        } else if error.is_connect() && kind_of(&error, &[io::ErrorKind::ConnectionRefused]) {
            Self::ConnectRefused
        } else if !error.is_connect() && closed(&error) {
            Self::NoHeaders
        } else {
            Self::Exchange(error)
        }
    }
}

impl Display for Target {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Target {
    pub async fn new(text: Option<&str>, private: bool) -> Result<Self, BadTarget> {
        let text = text.filter(|text| !java_trim(text).is_empty()).ok_or(BadTarget::Missing)?;
        let uri = JavaUri::parse(text).map_err(BadTarget::Parse)?;
        if uri.host.is_none() || !matches!(uri.scheme, Some("http" | "https")) {
            return Err(BadTarget::Scheme);
        }
        let target = Self(text.into());
        target.check(private).await.map_err(BadTarget::Refused)?;
        Ok(target)
    }

    fn parts(&self) -> JavaUri<'_> {
        JavaUri::parse(&self.0).unwrap_or_default()
    }

    async fn check(&self, private: bool) -> Result<(), Refusal> {
        if private {
            return Ok(());
        }
        let host = self.parts().host.unwrap_or_default();
        let bracketed = host.strip_prefix('[').and_then(|inner| inner.strip_suffix(']'));
        let name = bracketed.map_or(host, |inner| inner.split('%').next().unwrap_or(inner));
        let literal = java_ipv4(name).map(IpAddr::V4);
        match literal.or_else(|| name.parse().ok().map(IpAddr::V6)) {
            Some(address) => public(address),
            None => lookup_host((name, 0))
                .await
                .map_err(|error| Refusal::Unresolved(name.into(), error))?
                .try_for_each(|address| public(address.ip())),
        }
    }

    fn port(&self) -> Option<i32> {
        self.parts().port.filter(|port| u16::try_from(*port).is_err())
    }

    fn authority(&self) -> String {
        let JavaUri { scheme, host, port, .. } = self.parts();
        let default = if scheme == Some("https") { 443 } else { 80 };
        match port.filter(|port| *port != default) {
            Some(port) => format!("{}:{port}", host.unwrap_or_default()),
            None => host.unwrap_or_default().to_owned(),
        }
    }

    fn uri(&self) -> Bytes {
        let JavaUri { scheme, path, query, .. } = self.parts();
        let path = path.filter(|path| !path.is_empty()).unwrap_or("/");
        let target = match query.filter(|query| !query.is_empty()) {
            Some(query) => format!("{path}?{query}"),
            None => path.to_owned(),
        };
        let target = target.nfc().collect::<String>();
        let target = utf8_percent_encode(&target, CONTROLS);
        let uri = format!("{}://{}{target}", scheme.unwrap_or_default(), self.authority());
        Bytes::from(uri)
    }

    fn host(&self) -> Result<Option<HeaderValue>, http::Error> {
        let plain = self.parts().scheme == Some("http");
        let host = plain.then(|| HeaderValue::from_str(&self.authority()));
        Ok(host.transpose()?)
    }
}

impl Service<Name> for Resolver {
    type Response = IntoIter<SocketAddr>;
    type Error = Refusal;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Refusal>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Refusal>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let private = self.private;
        Box::pin(async move {
            let host = name.as_str();
            let addresses = match java_ipv4(host) {
                Some(address) => vec![SocketAddr::new(address.into(), 0)],
                None => lookup_host((host, 0))
                    .await
                    .map_err(|error| Refusal::Unresolved(host.into(), error))?
                    .collect(),
            };
            if !private {
                addresses.iter().try_for_each(|address| public(address.ip()))?;
            }
            Ok(addresses.into_iter())
        })
    }
}

fn java_ipv4(name: &str) -> Option<Ipv4Addr> {
    if !name.contains('.') {
        let digits = name.bytes().all(|digit| digit.is_ascii_digit());
        return digits.then(|| name.parse::<u32>().ok().map(Ipv4Addr::from))?;
    }
    let mut parts = name.split('.');
    let mut octets = [0; 4];
    for octet in &mut octets {
        *octet = parts.next()?.parse().ok()?;
    }
    parts.next().is_none().then_some(Ipv4Addr::from(octets))
}

fn header_value(text: &str) -> Result<HeaderValue, Box<str>> {
    let valid = |c| matches!(c, ' ' | '\t' | '!'..='~' | '\u{80}'..='\u{ff}');
    let ascii = |c| u8::try_from(c).ok().filter(u8::is_ascii).unwrap_or(b'?');
    let bytes = text.chars().all(valid).then(|| text.chars().map(ascii).collect::<Vec<_>>());
    let mut value = bytes.and_then(|bytes| HeaderValue::from_bytes(&bytes).ok()).ok_or(text)?;
    value.set_sensitive(true);
    Ok(value)
}

const fn public(address: IpAddr) -> Result<(), Refusal> {
    let address = address.to_canonical();
    let private = match address {
        IpAddr::V4(ip) => {
            ip.is_loopback() || ip.is_private() || ip.is_link_local() || ip.is_unspecified()
        }
        IpAddr::V6(ip) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unicast_link_local()
                || ip.is_unique_local()
                || ip.segments()[0] & 0xffc0 == 0xfec0
        }
    };
    if private { Err(Refusal::Private(JavaAddress(address))) } else { Ok(()) }
}

impl Hook {
    pub fn new(
        target: Target,
        timeout: Duration,
        authorization: Option<&str>,
        private: bool,
    ) -> Result<Self, Error> {
        let authorization = authorization.filter(|value| !value.is_empty()).map(header_value);
        let mut http = HttpConnector::new_with_resolver(Resolver { private });
        http.enforce_http(false);
        http.set_connect_timeout(Some(timeout));
        http.set_nodelay(true);
        let tls = Keystore::default().tls_or_system_roots()?;
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_all_versions()
            .wrap_connector(http);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(KEEP_ALIVE)
            .http1_title_case_headers(true)
            .build(connector);
        let (uri, host) = (target.uri(), target.host()?);
        if target.port().is_none() {
            Uri::from_maybe_shared(uri.slice(..)).map_err(http::Error::from)?;
        }
        Ok(Self { client, timeout, target, uri, host, authorization, private })
    }

    pub const fn target(&self) -> &Target {
        &self.target
    }

    pub async fn post(&self, body: Vec<u8>, attempts: NonZeroU32) -> Result<(), Failure<'_>> {
        self.target.check(self.private).await?;
        if let Some(Err(value)) = &self.authorization {
            return Err(Failure::Header(value));
        }
        if let Some(port) = self.target.port() {
            return Err(Failure::Port(port));
        }
        let body = Bytes::from(body);
        let retries = attempts.get() - 1;
        let retry = Retry {
            attempts: attempts.get(),
            delay: FIRST_DELAY,
            longest: LONGEST_DELAY,
            factor: 2.0,
        };
        let mut pauses = retry.pauses().zip(1_u32..);
        loop {
            let Err(error) = self.attempt(body.slice(..)).await else { return Ok(()) };
            let Some((pause, attempt)) = pauses.next().filter(|_| !error.rebound()) else {
                return Err(error);
            };
            tracing::info!(
                error = %Chain(&error),
                "Runnable failed with retriable exception, will retry later; attempt #{attempt} out of {retries}"
            );
            sleep(pause).await;
        }
    }

    fn request(&self, body: Bytes) -> Result<Request<Full<Bytes>>, http::Error> {
        let mut request = Request::post(Uri::from_maybe_shared(self.uri.slice(..))?)
            .header(CONTENT_LENGTH, body.len());
        if let Some(host) = &self.host {
            request = request.header(HOST, host);
        }
        request = request.header(USER_AGENT, HeaderValue::from_static(JAVA_AGENT));
        if let Some(Ok(value)) = &self.authorization {
            request = request.header(AUTHORIZATION, value);
        }
        request
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .body(Full::new(body))
    }

    async fn attempt(&self, body: Bytes) -> Result<(), Failure<'static>> {
        let request = self.request(body).map_err(Failure::Request)?;
        let mut sent = pin!(self.client.request(request));
        let Ok(response) = timeout(self.timeout, &mut sent).await else {
            let late = timeout(CONNECT_GRACE, sent).await;
            let connecting = matches!(late, Ok(Err(error)) if connect_timeout(&error));
            return Err(if connecting { Failure::ConnectTimeout } else { Failure::Timeout });
        };
        let response = response?;
        let status = response.status();
        drained(response).await?;
        if status.is_success() { Ok(()) } else { Err(Failure::Status(status)) }
    }
}

async fn drained(response: Response<Incoming>) -> Result<(), Failure<'static>> {
    let expected = response.headers().get(CONTENT_LENGTH);
    let expected = expected.and_then(|value| value.to_str().ok()?.trim().parse::<u64>().ok());
    let mut body = response.into_body();
    let mut received = 0_u64;
    loop {
        match body.frame().await {
            Some(Ok(frame)) => {
                received += frame.data_ref().map_or(0, |data| data.len() as u64);
            }
            None => return Ok(()),
            Some(Err(error)) => {
                return Err(match expected {
                    Some(expected) if received < expected => {
                        Failure::ShortBody { expected, received }
                    }
                    _ => Failure::Body(error),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::num::NonZeroU32;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tokio::time::sleep;

    use super::super::http::tests::{header, serve};
    use hyper_util::client::legacy::connect::dns::Name;
    use tower_service::Service;

    use super::{BadTarget, Failure, Hook, JavaAddress, Refusal, Resolver, Target, public};

    fn refused(address: IpAddr) -> bool {
        matches!(public(address), Err(Refusal::Private(_)))
    }

    #[test]
    fn private_addresses_are_refused_like_java() {
        let private =
            ["127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.0.1", "0.0.0.0"];
        assert!(private.iter().filter_map(|text| text.parse().ok()).all(refused));
        let private = ["::1", "::", "fe80::1", "fd00::1", "fc00::1", "fec0::1", "::ffff:127.0.0.1"];
        assert!(private.iter().filter_map(|text| text.parse().ok()).all(refused));
        let public = ["8.8.8.8", "172.32.0.1", "2001:db8::1", "::127.0.0.1"];
        assert!(!public.iter().filter_map(|text| text.parse().ok()).any(refused));
    }

    #[test]
    fn addresses_are_written_like_java() {
        let address = JavaAddress(IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert_eq!(address.to_string(), "0:0:0:0:0:0:0:1");
        let address = JavaAddress(IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(address.to_string(), "127.0.0.1");
    }

    #[tokio::test]
    async fn connections_use_only_checked_addresses() -> Result<(), Box<dyn Error>> {
        let name = || "localhost".parse::<Name>();
        let refused = Resolver { private: false }.call(name()?).await;
        assert!(matches!(refused, Err(Refusal::Private(_))));
        let allowed = Resolver { private: true }.call(name()?).await?;
        assert!(allowed.into_iter().all(|address| address.ip().is_loopback()));
        Ok(())
    }

    async fn message(text: Option<&str>, private: bool) -> String {
        let error = Target::new(text, private).await.err().map(|error| error.to_string());
        error.unwrap_or_default().replace("The 'notification.http.url' value is invalid: ", "")
    }

    #[tokio::test]
    async fn targets_are_checked_like_java() {
        assert!(matches!(Target::new(Some(" "), true).await, Err(BadTarget::Missing)));
        let scheme = "HTTP notification URL must be a valid http(s) URL with a host";
        assert_eq!(message(Some("ftp://host/x"), true).await, scheme);
        assert_eq!(message(Some("HTTP://host/x"), true).await, scheme);
        assert_eq!(message(Some("host/x"), true).await, scheme);
        assert_eq!(message(Some("http://:80/x"), true).await, scheme);
        assert_eq!(message(Some("http:host/x"), true).await, scheme);
        assert_eq!(message(Some("http:/host/x"), true).await, scheme);
        assert_eq!(message(Some("http:///x"), true).await, scheme);
        assert_eq!(message(Some("http://h_1/x"), true).await, scheme);
        assert_eq!(message(Some("http://h:99999999999/x"), true).await, scheme);
        let invalid = "HTTP notification URL is not a valid URL: Illegal character in authority at index 8: http://a b/x";
        assert_eq!(message(Some("http://a b/x"), true).await, invalid);
        let escape = "HTTP notification URL is not a valid URL: Malformed escape pair at index 10: http://h/a%zz";
        assert_eq!(message(Some("http://h/a%zz"), true).await, escape);
        assert_eq!(message(Some("http://h:99999/x"), true).await, "");
        let loopback = "URL resolves to non-public address: 127.0.0.1";
        assert_eq!(message(Some("http://127.0.0.1:1/x"), false).await, loopback);
        let loopback = "URL resolves to non-public address: 0:0:0:0:0:0:0:1";
        assert_eq!(message(Some("http://[::1]:1/x"), false).await, loopback);
        let private = "URL resolves to non-public address: 10.0.0.1";
        assert_eq!(message(Some("http://010.0.0.1/x"), false).await, private);
        let loopback = "URL resolves to non-public address: 127.0.0.1";
        assert_eq!(message(Some("http://2130706433/x"), false).await, loopback);
        assert_eq!(message(Some("https://localhost:1/x"), true).await, "");
    }

    #[tokio::test]
    async fn a_port_out_of_range_fails_each_delivery_like_java() -> Result<(), Box<dyn Error>> {
        let target = Target::new(Some("http://u:p@h:70000/x"), true).await?;
        assert_eq!(target.to_string(), "http://u:p@h:70000/x");
        let hook = Hook::new(target, Duration::from_secs(1), None, true)?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MAX).await.err();
        let failure = failure.map(|failure| failure.to_string());
        assert_eq!(failure.as_deref(), Some("port out of range:70000"));
        Ok(())
    }

    #[tokio::test]
    async fn the_request_target_is_encoded_like_the_java_client() -> Result<(), Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let server = tokio::spawn(serve(listener, &["204 No Content"]));
        let url = format!("http://LocalHost:{port}/e\u{301}\u{20ac}%41?#frag");
        let hook =
            Hook::new(Target::new(Some(&url), true).await?, Duration::from_secs(5), None, true)?;
        hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.map_err(|failure| failure.to_string())?;
        let requests = server.await??;
        let lines = requests.iter().map(|request| request.lines().next()).collect::<Vec<_>>();
        assert_eq!(lines, [Some("POST /%C3%A9%E2%82%AC%41 HTTP/1.1")]);
        let hosts = requests.iter().map(|request| header(request, "host")).collect::<Vec<_>>();
        assert_eq!(hosts, [Some(format!("LocalHost:{port}").as_str())]);
        Ok(())
    }

    type Server = JoinHandle<io::Result<Vec<String>>>;

    async fn listening(
        statuses: &'static [&'static str],
        private: bool,
        userinfo: &str,
    ) -> Result<(Hook, Server, SocketAddr), Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let url = format!("http://{userinfo}{address}/hook?x=1#part");
        let server = tokio::spawn(serve(listener, statuses));
        let target = Target::new(Some(&url), true).await?;
        let hook = Hook::new(target, Duration::from_secs(5), Some("Bearer t"), private)?;
        Ok((hook, server, address))
    }

    #[tokio::test]
    async fn failures_are_tried_again_with_the_java_headers() -> Result<(), Box<dyn Error>> {
        let (hook, server, address) =
            listening(&["500 Internal Server Error", "204 No Content"], true, "u:p@").await?;
        hook.post(b"{}".to_vec(), NonZeroU32::MIN.saturating_add(1))
            .await
            .map_err(|failure| failure.to_string())?;
        let java = format!(
            "POST /hook?x=1 HTTP/1.1\r\nContent-Length: 2\r\nHost: {address}\r\n\
             User-Agent: Java-http-client/21\r\nAuthorization: Bearer t\r\n\
             Content-Type: application/json\r\n\r\n{{}}"
        );
        assert_eq!(server.await??, [java.as_str(), java.as_str()]);
        Ok(())
    }

    #[tokio::test]
    async fn the_last_failure_is_returned() -> Result<(), Box<dyn Error>> {
        let (hook, server, _) = listening(&["500 Internal Server Error"], true, "").await?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.err();
        assert_eq!(failure.map(|failure| failure.to_string()).as_deref(), Some("HTTP 500"));
        assert_eq!(server.await??.len(), 1);
        let (hook, server, _) = listening(&[], false, "").await?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await;
        assert!(matches!(failure, Err(Failure::Refused(Refusal::Private(_)))));
        assert_eq!(server.await??, Vec::<String>::new());
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_connection_reads_null_like_java() -> Result<(), Box<dyn Error>> {
        let address = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
        let target = Target::new(Some(&format!("http://{address}/hook")), true).await?;
        let hook = Hook::new(target, Duration::from_secs(10), None, true)?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.err();
        assert_eq!(failure.map(|failure| failure.to_string()).as_deref(), Some("null"));
        Ok(())
    }

    #[tokio::test]
    async fn a_silent_server_times_out() -> Result<(), Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/hook", listener.local_addr()?);
        let target = Target::new(Some(&url), true).await?;
        let hook = Hook::new(target, Duration::from_millis(200), None, true)?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await;
        assert!(matches!(failure, Err(Failure::Timeout)));
        drop(listener);
        Ok(())
    }

    #[tokio::test]
    async fn a_bad_authorization_fails_each_delivery_like_java() -> Result<(), Box<dyn Error>> {
        let target = || Target::new(Some("http://127.0.0.1:1/hook"), true);
        let hook = Hook::new(target().await?, Duration::from_secs(1), Some("a\nb"), true)?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MAX).await.err();
        let failure = failure.map(|failure| failure.to_string());
        assert_eq!(failure.as_deref(), Some("invalid header value: \"a\nb\""));
        for wide in ["\u{100}", "\u{7f}"] {
            let hook = Hook::new(target().await?, Duration::from_secs(1), Some(wide), true)?;
            let failure = hook.post(b"{}".to_vec(), NonZeroU32::MAX).await;
            assert!(matches!(failure, Err(Failure::Header(_))));
        }
        let (listener, url) = {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/hook", listener.local_addr()?);
            (listener, url)
        };
        let server = tokio::spawn(serve(listener, &["204 No Content"]));
        let target = Target::new(Some(&url), true).await?;
        let hook = Hook::new(target, Duration::from_secs(5), Some("caf\u{e9}\tx"), true)?;
        hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.map_err(|failure| failure.to_string())?;
        let requests = server.await??;
        assert_eq!(
            requests.iter().map(|request| header(request, "authorization")).collect::<Vec<_>>(),
            [Some("caf?\tx")]
        );
        Ok(())
    }

    async fn answered(
        replies: &'static [&'static [u8]],
        pause: Duration,
    ) -> Result<String, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/hook", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n{}") {
                let mut bytes = [0; 1024];
                let read = socket.read(&mut bytes).await?;
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&bytes[..read]);
            }
            for reply in replies {
                socket.write_all(reply).await?;
                sleep(pause).await;
            }
            Ok::<_, io::Error>(())
        });
        let target = Target::new(Some(&url), true).await?;
        let hook = Hook::new(target, Duration::from_millis(300), None, true)?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.err();
        server.await??;
        Ok(failure.map(|failure| failure.to_string()).unwrap_or_default())
    }

    #[tokio::test]
    async fn broken_answers_read_like_java() -> Result<(), Box<dyn Error>> {
        const SHORT: &[&[u8]] = &[b"HTTP/1.1 500 Oops\r\nContent-Length: 10\r\n\r\nabc"];
        let none = "HTTP/1.1 header parser received no bytes";
        assert_eq!(answered(&[], Duration::ZERO).await?, none);
        assert_eq!(answered(&[b"HTTP/1.1 200 OK\r\nContent-Le"], Duration::ZERO).await?, none);
        let short_body = "fixed content-length: 10, bytes received: 3";
        assert_eq!(answered(SHORT, Duration::ZERO).await?, short_body);
        Ok(())
    }

    #[tokio::test]
    async fn the_body_is_read_without_the_timeout_like_java() -> Result<(), Box<dyn Error>> {
        const SLOW: &[&[u8]] = &[b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc", b"defghij"];
        const FAILED: &[&[u8]] = &[b"HTTP/1.1 500 Oops\r\nContent-Length: 3\r\n\r\n", b"abc"];
        assert_eq!(answered(SLOW, Duration::from_millis(600)).await?, "");
        assert_eq!(answered(FAILED, Duration::from_millis(600)).await?, "HTTP 500");
        Ok(())
    }
}
