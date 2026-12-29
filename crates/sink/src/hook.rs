use std::fmt::{self, Display, Formatter};
use std::io;
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, StatusCode};
use rivule_client::cloud::http_builder;
use tokio::net::lookup_host;
use tokio::time::sleep;
use url::{Host, ParseError, Url};

use super::error::Error;
use super::retry::{Chain, Retry};

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(30);

pub struct Target(Url);

pub struct Hook {
    client: Client,
    target: Target,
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
    Parse(ParseError),
    #[error(
        "The 'notification.http.url' value is invalid: HTTP notification URL must be a valid http(s) URL with a host"
    )]
    Scheme,
    #[error("The 'notification.http.url' value is invalid: {0}")]
    Refused(Refusal),
}

#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    #[error("Invalid URL: no host in '{0}'")]
    NoHost(Box<str>),
    #[error("URL resolves to non-public address: {0}")]
    Private(JavaAddress),
    #[error("Cannot resolve host: {0}: {1}")]
    Unresolved(Box<str>, io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum Failure<'h> {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("HTTP {}", .0.as_u16())]
    Status(StatusCode),
    #[error("HTTP connect timed out")]
    ConnectTimeout,
    #[error("request timed out")]
    Timeout,
    #[error("null")]
    ConnectRefused,
    #[error("invalid header value: \"{0}\"")]
    Header(&'h str),
    #[error(transparent)]
    Http(reqwest::Error),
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

fn refused(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut causes = std::iter::successors(Some(error), |&error| error.source());
    causes.any(|cause| {
        cause
            .downcast_ref::<io::Error>()
            .is_some_and(|io| io.kind() == io::ErrorKind::ConnectionRefused)
    })
}

impl From<reqwest::Error> for Failure<'_> {
    fn from(error: reqwest::Error) -> Self {
        match (error.is_timeout(), error.is_connect()) {
            (true, true) => Self::ConnectTimeout,
            (true, false) => Self::Timeout,
            (false, true) if refused(&error) => Self::ConnectRefused,
            (false, _) => Self::Http(error.without_url()),
        }
    }
}

impl Display for Target {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.as_str())
    }
}

impl Target {
    pub async fn new(text: Option<&str>, private: bool) -> Result<Self, BadTarget> {
        let text = text.filter(|text| !text.trim().is_empty()).ok_or(BadTarget::Missing)?;
        ["http://", "https://"]
            .into_iter()
            .find_map(|scheme| text.strip_prefix(scheme))
            .filter(|rest| !rest.starts_with('/'))
            .ok_or(BadTarget::Scheme)?;
        let mut url = Url::parse(text).map_err(|error| match error {
            ParseError::EmptyHost => BadTarget::Scheme,
            error => BadTarget::Parse(error),
        })?;
        url.set_username("")
            .and_then(|()| url.set_password(None))
            .map_err(|()| BadTarget::Scheme)?;
        let target = Self(url);
        target.check(private).await.map_err(BadTarget::Refused)?;
        Ok(target)
    }

    async fn check(&self, private: bool) -> Result<(), Refusal> {
        if private {
            return Ok(());
        }
        match self.0.host() {
            Some(Host::Ipv4(address)) => public(address.into()),
            Some(Host::Ipv6(address)) => public(address.into()),
            Some(Host::Domain(name)) => lookup_host((name, 0))
                .await
                .map_err(|error| Refusal::Unresolved(name.into(), error))?
                .try_for_each(|address| public(address.ip())),
            None => Err(Refusal::NoHost(self.0.as_str().into())),
        }
    }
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
        let client = http_builder(timeout, timeout).no_proxy().build().map_err(Error::Http)?;
        Ok(Self { client, target, authorization, private })
    }

    pub const fn target(&self) -> &Target {
        &self.target
    }

    pub async fn post(&self, body: Vec<u8>, attempts: NonZeroU32) -> Result<(), Failure<'_>> {
        self.target.check(self.private).await?;
        if let Some(Err(value)) = &self.authorization {
            return Err(Failure::Header(value));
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
            let Some((pause, attempt)) = pauses.next() else { return Err(error) };
            tracing::info!(
                error = %Chain(&error),
                "Runnable failed with retriable exception, will retry later; attempt #{attempt} out of {retries}"
            );
            sleep(pause).await;
        }
    }

    async fn attempt(&self, body: Bytes) -> Result<(), Failure<'static>> {
        let request = self
            .client
            .post(self.target.0.as_str())
            .header(CONTENT_TYPE, "application/json")
            .body(body);
        let request = match &self.authorization {
            Some(Ok(value)) => request.header(AUTHORIZATION, value),
            _ => request,
        };
        let status = request.send().await.map_err(Failure::from)?.status();
        if status.is_success() { Ok(()) } else { Err(Failure::Status(status)) }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::num::NonZeroU32;
    use std::time::Duration;

    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use super::super::http::tests::{header, serve};
    use super::{BadTarget, Failure, Hook, JavaAddress, Refusal, Target, public};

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
        let invalid = "HTTP notification URL is not a valid URL: invalid port number";
        assert_eq!(message(Some("http://h:99999/x"), true).await, invalid);
        let loopback = "URL resolves to non-public address: 127.0.0.1";
        assert_eq!(message(Some("http://127.0.0.1:1/x"), false).await, loopback);
        let loopback = "URL resolves to non-public address: 0:0:0:0:0:0:0:1";
        assert_eq!(message(Some("http://[::1]:1/x"), false).await, loopback);
        assert_eq!(message(Some("https://localhost:1/x"), true).await, "");
    }

    async fn listening(
        statuses: &'static [&'static str],
        private: bool,
        userinfo: &str,
    ) -> Result<(Hook, JoinHandle<io::Result<Vec<String>>>), Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{userinfo}{}/hook", listener.local_addr()?);
        let server = tokio::spawn(serve(listener, statuses));
        let target = Target::new(Some(&url), true).await?;
        Ok((Hook::new(target, Duration::from_secs(5), Some("Bearer t"), private)?, server))
    }

    #[tokio::test]
    async fn failures_are_tried_again_with_the_java_headers() -> Result<(), Box<dyn Error>> {
        let (hook, server) =
            listening(&["500 Internal Server Error", "204 No Content"], true, "u:p@").await?;
        hook.post(b"{}".to_vec(), NonZeroU32::MIN.saturating_add(1))
            .await
            .map_err(|failure| failure.to_string())?;
        let requests = server.await??;
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|request| request.starts_with("POST /hook HTTP/1.1\r\n")
            && header(request, "content-type") == Some("application/json")
            && header(request, "authorization") == Some("Bearer t")
            && request.matches("authorization").count() == 1
            && request.ends_with("\r\n\r\n{}")));
        Ok(())
    }

    #[tokio::test]
    async fn the_last_failure_is_returned() -> Result<(), Box<dyn Error>> {
        let (hook, server) = listening(&["500 Internal Server Error"], true, "").await?;
        let failure = hook.post(b"{}".to_vec(), NonZeroU32::MIN).await.err();
        assert_eq!(failure.map(|failure| failure.to_string()).as_deref(), Some("HTTP 500"));
        assert_eq!(server.await??.len(), 1);
        let (hook, server) = listening(&[], false, "").await?;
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
}
