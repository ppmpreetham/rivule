use std::time::Duration;

use bytes::Bytes;
use http::Method;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use reqsign::Signer;
use reqsign::aws::Credential;
use reqwest::Client;
use rivule_client::cloud::{CloudError, exchange, http_client};
use rivule_config::flag;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::Error;
use super::history::s3::{KEY, RETRY, container, service, signer};

const ANSWER: Duration = Duration::from_secs(60);
const PATH: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

#[derive(Debug, Deserialize)]
pub struct ClaimSettings {
    #[serde(rename = "base.path")]
    base: Option<String>,
    region: Option<String>,
    endpoint: Option<String>,
    #[serde(rename = "force.path.style", default, deserialize_with = "flag")]
    path_style: bool,
    #[serde(rename = "access.key.id")]
    access_key: Option<String>,
    #[serde(rename = "secret.access.key")]
    secret_key: Option<String>,
}

pub struct Claims {
    client: Client,
    signer: Signer<Credential>,
    base: Box<str>,
    bucket: Box<str>,
    prefix: Box<str>,
}

fn invalid(text: &str) -> Error {
    Error::Claim(text.into())
}

fn text(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).filter(|value| !value.trim().is_empty())
}

fn prefix(path: &str) -> String {
    let path = path.trim_start_matches('/');
    match path {
        "" => String::new(),
        path if path.ends_with('/') => path.into(),
        path => format!("{path}/"),
    }
}

impl Claims {
    pub fn new(settings: &ClaimSettings) -> Result<Self, Error> {
        let base = text(settings.base.as_ref()).ok_or_else(|| {
            invalid("Configuration 'base.path' is required for S3OversizedRecordStorage")
        })?;
        let rest = base
            .get(..5)
            .filter(|scheme| scheme.eq_ignore_ascii_case("s3://"))
            .map(|_| &base[5..])
            .ok_or_else(|| invalid("Configuration 'base.path' must be an S3 URI in the form s3://bucket/optional-prefix"))?;
        let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
        let label = |label: &str| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        };
        if !bucket.split('.').all(label) || path.contains(['?', '#']) {
            return Err(invalid(
                "Configuration 'base.path' must be an S3 URI in the form s3://bucket/optional-prefix",
            ));
        }
        let region = text(settings.region.as_ref()).ok_or_else(|| {
            invalid("Configuration 'region' is required for S3OversizedRecordStorage")
        })?;
        let keys = text(settings.access_key.as_ref()).zip(text(settings.secret_key.as_ref()));
        let endpoint = text(settings.endpoint.as_ref());
        let absolute = |uri: &str| {
            uri.split_once(':').is_some_and(|(scheme, _)| {
                scheme.starts_with(|char: char| char.is_ascii_alphabetic())
                    && scheme
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte))
            })
        };
        if endpoint.is_some_and(|endpoint| !absolute(endpoint)) {
            return Err(invalid("Configuration 'endpoint' must be a valid absolute URI"));
        }
        let service = service(region, endpoint);
        Ok(Self {
            client: http_client(ANSWER).map_err(|error| Error::Claim(error.to_string().into()))?,
            signer: signer(keys, region),
            base: container(&service, bucket, settings.path_style).into(),
            bucket: bucket.into(),
            prefix: prefix(path).into(),
        })
    }

    pub async fn put(&self, key: &str, payload: Vec<u8>) -> Result<String, Error> {
        let payload = Bytes::from(payload);
        let object = format!("{}{key}", self.prefix);
        let mut digest = [0; 64];
        let _ = hex::encode_to_slice(Sha256::digest(&payload), &mut digest);
        let headers = [
            ("content-type", "application/json"),
            ("x-amz-content-sha256", str::from_utf8(&digest).unwrap_or_default()),
        ];
        let url = format!("{}{}", self.base, utf8_percent_encode(&object, KEY));
        let stored = RETRY.run(CloudError::is_exchange, async || {
            let body = payload.slice(..);
            exchange(&self.client, Some(&self.signer), &Method::PUT, &url, &headers, body).await
        });
        let failed = |reason: String| {
            Error::Claim(
                format!(
                    "Failed to store oversized record at s3://{}/{object}: {reason}",
                    self.bucket
                )
                .into(),
            )
        };
        match stored.await {
            Ok((status, _)) if status.is_success() => {
                Ok(format!("s3://{}/{}", self.bucket, utf8_percent_encode(&object, PATH)))
            }
            Ok((status, body)) => {
                Err(failed(format!("{status} {}", String::from_utf8_lossy(&body))))
            }
            Err(error) => Err(failed(error.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{ClaimSettings, Claims, prefix};

    #[tokio::test]
    async fn records_are_put_under_the_prefix() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        let served = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("a request");
            let mut request = vec![0; 8192];
            let read = socket.read(&mut request).await.expect("read");
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .expect("answered");
            String::from_utf8_lossy(&request[..read]).into_owned()
        });
        let settings = ClaimSettings {
            base: Some("s3://bucket/claims".into()),
            region: Some("eu-west-1".into()),
            endpoint: Some(format!("http://{address}")),
            path_style: true,
            access_key: Some("id".into()),
            secret_key: Some("secret".into()),
        };
        let claims = Claims::new(&settings).expect("claims");
        let uri = claims.put("t/offset-1.json", b"{}".to_vec()).await.expect("stored");
        assert_eq!(uri, "s3://bucket/claims/t/offset-1.json");
        let request = served.await.expect("served");
        assert!(request.starts_with("PUT /bucket/claims/t/offset-1.json HTTP/1.1"));
        assert!(request.to_ascii_lowercase().contains("content-type: application/json"));
        assert!(request.to_ascii_lowercase().contains("authorization: aws4-hmac-sha256"));
    }

    #[test]
    fn prefixes_are_normalized_like_java() {
        assert_eq!(prefix(""), "");
        assert_eq!(prefix("/"), "");
        assert_eq!(prefix("/a/b"), "a/b/");
        assert_eq!(prefix("a/"), "a/");
    }

    #[test]
    fn the_base_path_must_be_an_s3_uri() {
        let settings = |base: &str| ClaimSettings {
            base: Some(base.into()),
            region: Some("eu-west-1".into()),
            endpoint: None,
            path_style: false,
            access_key: None,
            secret_key: None,
        };
        assert!(Claims::new(&settings("s3://bucket/claims")).is_ok());
        assert!(Claims::new(&settings("http://bucket/claims")).is_err());
        assert!(Claims::new(&settings("s3:///claims")).is_err());
        assert!(Claims::new(&settings("s3://my_bucket/claims")).is_err());
    }
}
