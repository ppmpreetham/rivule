use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqsign::azure::{
    Credential, DefaultCredentialProvider, RequestSigner, StaticCredentialProvider,
};
use reqsign::{Signer, default_context};
use reqwest::Client;
use rivule_client::cloud::{CloudError, Retry, exchange, http_client};
use serde::Deserialize;

use super::Error;
use super::blob::Bucket;

const RETRY: Retry = Retry { tries: 4, transient, delay };

const fn transient(status: StatusCode, _: &[u8]) -> bool {
    matches!(status.as_u16(), 429 | 500 | 503)
}

fn delay(attempt: u32, _: Option<StatusCode>, _: &[u8]) -> Duration {
    let factor = (1_u32 << attempt.min(20)) - 1;
    Duration::from_secs(4).saturating_mul(factor).min(Duration::from_secs(120))
}
const ANSWER: Duration = Duration::from_secs(60);
const VERSION: (&str, &str) = ("x-ms-version", "2025-01-05");
const NAME: &AsciiSet =
    &NON_ALPHANUMERIC.remove(b'/').remove(b'-').remove(b'_').remove(b'.').remove(b'~');
const DEVELOPMENT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "storage.account.connectionstring", default)]
    connection: Box<str>,
    #[serde(rename = "storage.account.name", default)]
    account: Box<str>,
    #[serde(rename = "storage.account.blob.endpoint", default)]
    endpoint: Box<str>,
    #[serde(rename = "storage.account.container.name")]
    container: Box<str>,
    #[serde(rename = "storage.blob.name")]
    blob: Box<str>,
}

pub struct Azure {
    client: Client,
    signer: Signer<Credential>,
    container: Box<str>,
    container_url: Box<str>,
    blob_url: Box<str>,
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Cloud(error.into())
}

fn refused(action: &str, status: StatusCode, body: &[u8]) -> Error {
    Error::Store(format!("{action}: {status} {}", String::from_utf8_lossy(body)).into())
}

struct Account<'a> {
    endpoint: String,
    name: &'a str,
    key: Option<&'a str>,
    signature: Option<&'a str>,
}

fn parse(text: &str) -> Result<Account<'_>, Error> {
    let pairs = || text.split(';').filter_map(|pair| pair.trim().split_once('='));
    let value = |name: &str| {
        pairs().find(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value)
    };
    if value("UseDevelopmentStorage").is_some_and(|value| value.eq_ignore_ascii_case("true")) {
        let proxy = value("DevelopmentStorageProxyUri").unwrap_or("http://127.0.0.1");
        let (scheme, rest) = proxy.split_once("://").unwrap_or(("http", proxy));
        let host = rest.split(['/', ':']).next().unwrap_or(rest);
        let endpoint = format!("{scheme}://{host}:10000/devstoreaccount1");
        return Ok(Account {
            endpoint,
            name: "devstoreaccount1",
            key: Some(DEVELOPMENT_KEY),
            signature: None,
        });
    }
    let name = value("AccountName").unwrap_or_default();
    let endpoint = match value("BlobEndpoint") {
        Some(endpoint) => endpoint.trim_end_matches('/').into(),
        None if name.is_empty() => {
            return Err(Error::Store(
                "the Azure connection string names no account or blob endpoint".into(),
            ));
        }
        None => {
            let protocol = value("DefaultEndpointsProtocol").unwrap_or("https");
            let suffix = value("EndpointSuffix").unwrap_or("core.windows.net");
            format!("{protocol}://{name}.blob.{suffix}")
        }
    };
    Ok(Account {
        endpoint,
        name,
        key: value("AccountKey"),
        signature: value("SharedAccessSignature"),
    })
}

impl Azure {
    pub fn new(settings: Settings) -> Result<Self, Error> {
        let Settings { connection, account, endpoint, container, blob } = settings;
        if connection.is_empty() && !endpoint.is_empty() && !account.is_empty() {
            return Err(Error::Store(
                "Only one of 'schema.history.internal.azure.storage.account.blob.endpoint' or 'schema.history.internal.azure.storage.account.name' should be set, but not both.".into(),
            ));
        }
        let context = default_context();
        let (endpoint, signer) = if connection.is_empty() {
            let endpoint = if endpoint.is_empty() {
                format!("https://{account}.blob.core.windows.net")
            } else {
                endpoint.trim_end_matches('/').into()
            };
            (
                endpoint,
                Signer::new(
                    context,
                    DefaultCredentialProvider::builder().no_env().build(),
                    RequestSigner::new(),
                ),
            )
        } else {
            let Account { endpoint, name, key, signature } = parse(&connection)?;
            let provider = match (key, signature) {
                (Some(_), _) if name.is_empty() => {
                    return Err(Error::Store(
                        "the Azure connection string has an AccountKey but no AccountName".into(),
                    ));
                }
                (Some(key), _) => StaticCredentialProvider::new_shared_key(name, key),
                (None, Some(signature)) => StaticCredentialProvider::new_sas_token(signature),
                (None, None) => {
                    return Err(Error::Store(
                        "the Azure connection string has no AccountKey or SharedAccessSignature"
                            .into(),
                    ));
                }
            };
            (endpoint, Signer::new(context, provider, RequestSigner::new()))
        };
        let container_url = format!("{endpoint}/{}", utf8_percent_encode(&container, NAME));
        let blob_url = format!("{container_url}/{}", utf8_percent_encode(&blob, NAME));
        Ok(Self {
            client: http_client(ANSWER).map_err(failed)?,
            signer,
            container,
            container_url: container_url.into(),
            blob_url: blob_url.into(),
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
        RETRY.run(CloudError::is_exchange, call).await.map_err(failed)
    }
}

impl Bucket for Azure {
    async fn container_exists(&self) -> Result<bool, Error> {
        let url = format!("{}?restype=container", self.container_url);
        let (status, body) = self.call(Method::GET, &url, &[VERSION], Bytes::new()).await?;
        let exists = match status {
            StatusCode::NOT_FOUND => false,
            status if status.is_success() => true,
            status => return Err(refused("cannot check the Azure Blob container", status, &body)),
        };
        let state = if exists { "exists" } else { "does not exist yet" };
        tracing::info!(container = %self.container, "Container used to store database history {state}");
        Ok(exists)
    }

    async fn create_container(&self) -> Result<(), Error> {
        tracing::info!(container = %self.container, "Creating Azure Blob container used to store database history");
        let url = format!("{}?restype=container", self.container_url);
        let (status, body) = self.call(Method::PUT, &url, &[VERSION], Bytes::new()).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(refused("cannot create the Azure Blob container", status, &body))
        }
    }

    async fn read(&self) -> Result<Option<Bytes>, Error> {
        let (status, body) =
            self.call(Method::GET, &self.blob_url, &[VERSION], Bytes::new()).await?;
        match status {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => Ok(Some(body)),
            status => Err(refused("cannot download the schema history blob", status, &body)),
        }
    }

    async fn write(&self, content: &Bytes) -> Result<(), Error> {
        let mut length = itoa::Buffer::new();
        let headers = [
            VERSION,
            ("x-ms-blob-type", "BlockBlob"),
            ("content-type", "application/octet-stream"),
            ("content-length", length.format(content.len())),
        ];
        let (status, body) =
            self.call(Method::PUT, &self.blob_url, &headers, content.slice(..)).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(refused("cannot upload the schema history blob", status, &body))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{VERSION, parse};

    #[test]
    fn requests_name_the_latest_service_version_of_the_java_sdk() {
        assert_eq!(VERSION, ("x-ms-version", "2025-01-05"));
    }

    #[test]
    fn connection_strings_name_the_endpoint_and_the_key() -> Result<(), super::Error> {
        let account = parse(
            "DefaultEndpointsProtocol=http;AccountName=acc;AccountKey=a2V5;EndpointSuffix=example.net",
        )?;
        assert_eq!(
            (&*account.endpoint, account.name, account.key),
            ("http://acc.blob.example.net", "acc", Some("a2V5"))
        );
        let proxied =
            parse("UseDevelopmentStorage=true;DevelopmentStorageProxyUri=http://h:8080/x")?;
        assert_eq!(&*proxied.endpoint, "http://h:10000/devstoreaccount1");
        let local = parse("UseDevelopmentStorage=true")?;
        assert_eq!(
            (&*local.endpoint, local.name),
            ("http://127.0.0.1:10000/devstoreaccount1", "devstoreaccount1")
        );
        let given = parse("BlobEndpoint=http://h:1/a/;SharedAccessSignature=sv=1&sig=x")?;
        assert_eq!((&*given.endpoint, given.signature), ("http://h:1/a", Some("sv=1&sig=x")));
        Ok(())
    }
}
