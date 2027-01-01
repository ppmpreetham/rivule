use std::fmt::Display;
use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use reqsign::{Signer, SigningCredential};
use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder};
use tokio::time::sleep;

const CONNECT: Duration = Duration::from_secs(10);

const AWS_THROTTLING: [&str; 12] = [
    "Throttling",
    "ThrottlingException",
    "ThrottledException",
    "ProvisionedThroughputExceededException",
    "SlowDown",
    "TooManyRequestsException",
    "RequestLimitExceeded",
    "BandwidthLimitExceeded",
    "RequestThrottled",
    "RequestThrottledException",
    "EC2ThrottledException",
    "TransactionInProgressException",
];

const AWS_TRANSIENT: [&str; 7] = [
    "RequestTimeout",
    "RequestTimeoutException",
    "PriorRequestNotComplete",
    "InternalError",
    "RequestTimeTooSkewed",
    "RequestExpired",
    "RequestInTheFuture",
];

const AWS_PARTITIONS: [(&str, &str); 6] = [
    ("cn", "amazonaws.com.cn"),
    ("us-iso", "c2s.ic.gov"),
    ("us-isob", "sc2s.sgov.gov"),
    ("eu-isoe", "cloud.adc-e.uk"),
    ("us-isof", "csp.hci.ic.gov"),
    ("eusc-de", "amazonaws.eu"),
];

fn in_partition(region: &str, prefix: &str) -> bool {
    let word = |part: &str| {
        !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    };
    let rest = region.strip_prefix(prefix).and_then(|rest| rest.strip_prefix('-'));
    let split = rest.and_then(|rest| rest.split_once('-'));
    split.is_some_and(|(name, number)| {
        word(name) && !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

#[must_use]
pub fn aws_domain(region: &str) -> &'static str {
    let global = match region {
        "aws-cn-global" => Some("amazonaws.com.cn"),
        "aws-iso-global" => Some("c2s.ic.gov"),
        "aws-iso-b-global" => Some("sc2s.sgov.gov"),
        _ => None,
    };
    if let Some(domain) = global {
        return domain;
    }
    AWS_PARTITIONS
        .iter()
        .find(|(prefix, _)| in_partition(region, prefix))
        .map_or("amazonaws.com", |(_, domain)| domain)
}

pub const AWS: Retry = Retry { tries: 4, transient: aws_transient, delay: aws_delay };

#[derive(Debug, thiserror::Error)]
pub enum CloudError {
    #[error("the request failed")]
    Http(#[source] reqwest::Error),
    #[error("the request cannot be signed")]
    Sign(#[from] reqsign::Error),
    #[error("the request is not valid")]
    Request(#[from] http::Error),
}

#[derive(Debug, Clone, Copy)]
pub struct Retry {
    pub tries: u32,
    pub transient: fn(StatusCode, &[u8]) -> bool,
    pub delay: fn(u32, Option<StatusCode>, &[u8]) -> Duration,
}

impl From<reqwest::Error> for CloudError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

impl CloudError {
    #[must_use]
    pub fn is_exchange(&self) -> bool {
        matches!(self, Self::Http(error) if !error.is_builder())
    }
}

impl Retry {
    pub async fn run<E: Display>(
        &self,
        retried: impl Fn(&E) -> bool,
        mut call: impl AsyncFnMut() -> Result<(StatusCode, Bytes), E>,
    ) -> Result<(StatusCode, Bytes), E> {
        for attempt in 1..self.tries {
            let pause = match call().await {
                Ok((status, body)) if (self.transient)(status, &body) => {
                    tracing::warn!(%status, attempt, "the request failed, trying again");
                    (self.delay)(attempt, Some(status), &body)
                }
                Err(error) if retried(&error) => {
                    tracing::warn!(%error, attempt, "the request failed, trying again");
                    (self.delay)(attempt, None, &[])
                }
                answer => return answer,
            };
            sleep(pause).await;
        }
        call().await
    }
}

#[must_use]
pub fn aws_code(body: &[u8]) -> Option<&str> {
    let text = str::from_utf8(body).ok()?;
    if let Some((_, rest)) = text.split_once("<Code>") {
        return rest.split_once("</Code>").map(|(code, _)| code.trim());
    }
    let (_, rest) = text.split_once("\"__type\"").or_else(|| text.split_once("\"code\""))?;
    let rest = rest.trim_start().strip_prefix(':')?.trim_start().strip_prefix('"')?;
    let (kind, _) = rest.split_once('"')?;
    let kind = kind.split(':').next().unwrap_or(kind);
    Some(kind.rsplit('#').next().unwrap_or(kind))
}

fn aws_throttled(status: Option<StatusCode>, body: &[u8]) -> bool {
    status.is_some_and(|status| status == StatusCode::TOO_MANY_REQUESTS)
        || aws_code(body).is_some_and(|code| AWS_THROTTLING.contains(&code))
}

fn aws_transient(status: StatusCode, body: &[u8]) -> bool {
    !status.is_success() && aws_failure(status, body)
}

fn aws_failure(status: StatusCode, body: &[u8]) -> bool {
    matches!(status.as_u16(), 500 | 502 | 503 | 504)
        || aws_throttled(Some(status), body)
        || aws_code(body).is_some_and(|code| AWS_TRANSIENT.contains(&code))
}

fn aws_delay(attempt: u32, status: Option<StatusCode>, body: &[u8]) -> Duration {
    let base = Duration::from_millis(if aws_throttled(status, body) { 500 } else { 100 });
    base.saturating_mul(1 << attempt.saturating_sub(1).min(20)).min(Duration::from_secs(20))
}

pub fn http_client(answer: Duration) -> reqwest::Result<Client> {
    http_builder(CONNECT, answer).build()
}

pub fn http_builder(connect: Duration, answer: Duration) -> ClientBuilder {
    Client::builder().redirect(Policy::none()).connect_timeout(connect).timeout(answer)
}

pub async fn exchange<K: SigningCredential>(
    client: &Client,
    signer: Option<&Signer<K>>,
    method: &Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Bytes,
) -> Result<(StatusCode, Bytes), CloudError> {
    let request = http::Request::builder().method(method).uri(url);
    let request =
        headers.iter().fold(request, |request, (name, value)| request.header(*name, *value));
    let (mut parts, body) = request.body(body)?.into_parts();
    if let Some(signer) = signer {
        signer.sign(&mut parts, None).await?;
    }
    let request = http::Request::from_parts(parts, body).try_into()?;
    let answer = client.execute(request).await?;
    let status = answer.status();
    Ok((status, answer.bytes().await?))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use http::StatusCode;

    use super::{AWS, aws_code};

    #[test]
    fn regions_take_the_domain_of_their_sdk_partition() {
        for (region, domain) in [
            ("eu-west-1", "amazonaws.com"),
            ("us-gov-west-1", "amazonaws.com"),
            ("cn-north-1", "amazonaws.com.cn"),
            ("cn-north", "amazonaws.com"),
            ("us-iso-east-1", "c2s.ic.gov"),
            ("us-isob-east-1", "sc2s.sgov.gov"),
            ("eu-isoe-west-1", "cloud.adc-e.uk"),
            ("us-isof-south-1", "csp.hci.ic.gov"),
            ("eusc-de-east-1", "amazonaws.eu"),
            ("aws-cn-global", "amazonaws.com.cn"),
            ("aws-iso-b-global", "sc2s.sgov.gov"),
        ] {
            assert_eq!(super::aws_domain(region), domain, "{region}");
        }
    }

    #[test]
    fn aws_errors_are_read_from_xml_and_json() {
        let xml = b"<ErrorResponse><Error><Code>Throttling</Code></Error></ErrorResponse>";
        let json = br#"{"__type":"com.amazonaws.kinesis#ProvisionedThroughputExceededException"}"#;
        let query = br#"{"__type": "AWS.SimpleQueueService.NonExistentQueue:http://x"}"#;
        assert_eq!(aws_code(xml), Some("Throttling"));
        assert_eq!(aws_code(json), Some("ProvisionedThroughputExceededException"));
        assert_eq!(aws_code(query), Some("AWS.SimpleQueueService.NonExistentQueue"));
        assert_eq!(aws_code(b"{}"), None);
    }

    #[test]
    fn aws_retries_like_the_legacy_sdk_policy() {
        let throttled = br#"{"__type":"ProvisionedThroughputExceededException"}"#;
        let cases: [(u16, &[u8], bool); 9] = [
            (500, b"", true),
            (502, b"", true),
            (504, b"", true),
            (429, b"", true),
            (400, throttled, true),
            (400, b"<Error><Code>RequestTimeout</Code></Error>", true),
            (400, br#"{"__type":"InvalidParameterValue"}"#, false),
            (200, b"<Failed><member><Code>Throttling</Code></member></Failed>", false),
            (403, b"", false),
        ];
        for (status, body, retried) in cases {
            let status = StatusCode::from_u16(status).expect("status");
            assert_eq!((AWS.transient)(status, body), retried, "{status}");
        }
        let millis = |attempt, status: u16, body: &[u8]| {
            (AWS.delay)(attempt, StatusCode::from_u16(status).ok(), body).as_millis()
        };
        assert_eq!(millis(1, 500, b""), 100);
        assert_eq!(millis(3, 500, b""), 400);
        assert_eq!(millis(1, 400, throttled), 500);
        assert_eq!(millis(2, 429, b""), 1000);
        assert_eq!((AWS.delay)(1, None, b""), Duration::from_millis(100));
        assert_eq!((AWS.delay)(12, None, b""), Duration::from_secs(20));
        assert_eq!(AWS.tries, 4);
    }
}
