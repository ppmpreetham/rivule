use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqsign::aws::{
    Credential, DefaultCredentialProvider, RequestSigner, StaticCredentialProvider,
};
use reqsign::{Signer, default_context};
use reqwest::Client;
use rivule_client::cloud::{exchange, http_client};
use rivule_config::flag;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::Error;
use super::blob::{Bucket, Retry};

pub(crate) const RETRY: Retry = Retry { tries: 4, transient, delay };

fn transient(status: StatusCode, body: &[u8]) -> bool {
    matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504)
        || status == StatusCode::BAD_REQUEST && contains(body, "<Code>RequestTimeout</Code>")
}

fn delay(attempt: u32, status: Option<StatusCode>) -> Duration {
    let throttled = status.is_some_and(|status| matches!(status.as_u16(), 429 | 503));
    let base = Duration::from_millis(if throttled { 500 } else { 100 });
    base.saturating_mul(1 << attempt.saturating_sub(1).min(20)).min(Duration::from_secs(20))
}
const ANSWER: Duration = Duration::from_secs(60);
pub(crate) const KEY: &AsciiSet =
    &NON_ALPHANUMERIC.remove(b'/').remove(b'-').remove(b'_').remove(b'.').remove(b'~');
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "access.key.id")]
    access_key: Option<Box<str>>,
    #[serde(rename = "secret.access.key")]
    secret_key: Option<Box<str>>,
    #[serde(rename = "region.name")]
    region: Box<str>,
    #[serde(rename = "bucket.name")]
    bucket: Box<str>,
    #[serde(rename = "object.name")]
    object: Box<str>,
    endpoint: Option<Box<str>>,
    #[serde(rename = "forcepathstyle", default, deserialize_with = "flag")]
    path_style: bool,
}

pub struct S3 {
    client: Client,
    signer: Signer<Credential>,
    service: Box<str>,
    container: Box<str>,
    object: Box<str>,
    bucket: Box<str>,
    location: Option<Box<str>>,
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Cloud(error.into())
}

pub(crate) fn signer(keys: Option<(&str, &str)>, region: &str) -> Signer<Credential> {
    let (context, request) = (default_context(), RequestSigner::new("s3", region));
    match keys {
        None => {
            tracing::info!("DefaultCredentialsProvider is used for authentication");
            Signer::new(context, DefaultCredentialProvider::new(), request)
        }
        Some((id, secret)) => {
            tracing::info!("StaticCredentialsProvider is used for authentication");
            Signer::new(context, StaticCredentialProvider::new(id, secret), request)
        }
    }
}

pub(crate) fn service(region: &str, endpoint: Option<&str>) -> String {
    let domain = if region.starts_with("cn-") { "amazonaws.com.cn" } else { "amazonaws.com" };
    endpoint.map_or_else(
        || format!("https://s3.{region}.{domain}"),
        |endpoint| endpoint.trim_end_matches('/').into(),
    )
}

pub(crate) fn container(service: &str, bucket: &str, path_style: bool) -> String {
    let (scheme, host) = service.split_once("://").unwrap_or(("https", service));
    let hostable = bucket.bytes().all(|byte| {
        byte.is_ascii_lowercase()
            || byte.is_ascii_digit()
            || byte == b'-'
            || (byte == b'.' && scheme == "http")
    });
    if path_style || !hostable {
        format!("{service}/{bucket}/")
    } else {
        format!("{scheme}://{bucket}.{host}/")
    }
}

impl S3 {
    pub fn new(settings: Settings) -> Result<Self, Error> {
        let Settings { access_key, secret_key, region, bucket, object, endpoint, path_style } =
            settings;
        let signer = match (access_key, secret_key) {
            (None, None) => signer(None, &region),
            (Some(id), Some(secret)) => signer(Some((&id, &secret)), &region),
            _ => {
                return Err(Error::Store(
                    "both s3.access.key.id and s3.secret.access.key must be set".into(),
                ));
            }
        };
        let service = service(&region, endpoint.as_deref());
        let base = container(&service, &bucket, path_style);
        let url = format!("{base}{}", utf8_percent_encode(&object, KEY));
        let pathed = base.starts_with(&*service);
        let container = if pathed { base.trim_end_matches('/') } else { &base };
        tracing::info!(%bucket, key = %object, %region, "Database history will be stored in S3");
        let location = (&*region != "us-east-1").then(|| {
            format!("<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>").into()
        });
        Ok(Self {
            client: http_client(ANSWER).map_err(failed)?,
            signer,
            service: service.into(),
            container: container.into(),
            object: url.into(),
            bucket,
            location,
        })
    }

    async fn call(
        &self,
        method: Method,
        url: &str,
        headers: &[(&str, &str)],
        body: Bytes,
    ) -> Result<(StatusCode, Bytes), Error> {
        let call = async || {
            exchange(&self.client, Some(&self.signer), &method, url, headers, body.slice(..)).await
        };
        RETRY.run(call).await.map_err(failed)
    }
}

fn sha256<'a>(body: &[u8], out: &'a mut [u8; 64]) -> &'a str {
    let _ = hex::encode_to_slice(Sha256::digest(body), out);
    str::from_utf8(out).unwrap_or(EMPTY)
}

fn contains(body: &[u8], text: &str) -> bool {
    body.windows(text.len()).any(|window| window == text.as_bytes())
}

fn refused(action: &str, status: StatusCode, body: &[u8]) -> Error {
    Error::Store(format!("{action}: {status} {}", String::from_utf8_lossy(body)).into())
}

impl Bucket for S3 {
    async fn container_exists(&self) -> Result<bool, Error> {
        let url = format!("{}/", self.service);
        let (status, body) =
            self.call(Method::GET, &url, &[("x-amz-content-sha256", EMPTY)], Bytes::new()).await?;
        if !status.is_success() {
            return Err(refused("cannot list the S3 buckets", status, &body));
        }
        let exists = contains(&body, &format!("<Name>{}</Name>", self.bucket));
        let state = if exists { "exists" } else { "does not exist yet" };
        tracing::info!(bucket = %self.bucket, "Bucket used to store database history {state}");
        Ok(exists)
    }

    async fn create_container(&self) -> Result<(), Error> {
        tracing::info!(bucket = %self.bucket, "Creating S3 bucket used to store database history");
        let body = self.location.as_deref().unwrap_or_default();
        let mut digest = [0; 64];
        let digest = sha256(body.as_bytes(), &mut digest);
        let headers = [("x-amz-content-sha256", digest)];
        let body = Bytes::copy_from_slice(body.as_bytes());
        let (status, body) = self.call(Method::PUT, &self.container, &headers, body).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(refused("cannot create the S3 bucket", status, &body))
        }
    }

    async fn read(&self) -> Result<Option<Bytes>, Error> {
        let url = format!("{}?response-content-type=text%2Fplain", self.object);
        let (status, body) =
            self.call(Method::GET, &url, &[("x-amz-content-sha256", EMPTY)], Bytes::new()).await?;
        if status == StatusCode::NOT_FOUND && contains(&body, "<Code>NoSuchKey</Code>") {
            return Ok(None);
        }
        if status.is_success() {
            Ok(Some(body))
        } else {
            Err(refused("Can't retrieve history object from S3", status, &body))
        }
    }

    async fn write(&self, content: &Bytes) -> Result<(), Error> {
        let mut digest = [0; 64];
        let headers = [
            ("content-type", "text/plain"),
            ("x-amz-content-sha256", sha256(content, &mut digest)),
        ];
        let (status, body) =
            self.call(Method::PUT, &self.object, &headers, content.slice(..)).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(refused("Can not store record to S3", status, &body))
        }
    }
}
