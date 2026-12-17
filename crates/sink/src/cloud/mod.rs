mod kinesis;
mod pubsub;
mod sns;
mod sqs;

use std::mem::take;
use std::time::Duration;

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::header::CONTENT_TYPE;
use reqsign::aws::{DefaultCredentialProvider, DefaultCredentialProviderBuilder, RequestSigner};
use reqsign::{Signer, default_context};
use reqwest::Client;
use reqwest::redirect::Policy;
use rivule_config::Properties;
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub use kinesis::Kinesis;
pub use pubsub::PubSub;
pub use sns::Sns;
pub use sqs::Sqs;

use super::error::Error;

const FIFO: &str = ".fifo";

const CONNECT: Duration = Duration::from_secs(10);
const ANSWER: Duration = Duration::from_secs(30);

type Aws = Cloud<reqsign::aws::Credential>;

struct Cloud<K: reqsign::SigningCredential> {
    client: Client,
    signer: Option<Signer<K>>,
}

#[derive(Debug, Deserialize)]
struct AwsSettings {
    region: String,
    endpoint: Option<String>,
    #[serde(rename = "credentials.profile")]
    profile: Option<String>,
}

struct Encoded<'a>(&'a [u8]);

impl Serialize for Encoded<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(self.0, &STANDARD))
    }
}

fn client(answer: Duration) -> Result<Client, Error> {
    let client = Client::builder().redirect(Policy::none()).connect_timeout(CONNECT);
    Ok(client.timeout(answer).build()?)
}

impl AwsSettings {
    const KEYS: [&'static str; 3] = ["region", "endpoint", "credentials.profile"];
}

impl<K: reqsign::SigningCredential> Cloud<K> {
    async fn post(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        buffer: &mut Vec<u8>,
    ) -> Result<Bytes, Error> {
        let body = Bytes::from(take(buffer));
        let answer = self.send(url, headers, &body).await;
        *buffer = body.into();
        answer
    }

    async fn send(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        body: &Bytes,
    ) -> Result<Bytes, Error> {
        let request = http::Request::post(url);
        let request =
            headers.iter().fold(request, |request, (name, value)| request.header(*name, *value));
        let (mut parts, body) = request.body(body.slice(..))?.into_parts();
        if let Some(signer) = &self.signer {
            signer.sign(&mut parts, None).await?;
        }
        let request = http::Request::from_parts(parts, body).try_into()?;
        let answer = self.client.execute(request).await?;
        let status = answer.status();
        let text = answer.bytes().await?;
        if status.is_success() {
            return Ok(text);
        }
        Err(Error::Refused(status, String::from_utf8_lossy(&text).into()))
    }
}

impl Aws {
    fn new(properties: &Properties, prefix: &str, service: &str) -> Result<(Self, String), Error> {
        let AwsSettings { region, endpoint, profile } = properties.section(prefix)?;
        let provider = match profile {
            None => DefaultCredentialProvider::new(),
            Some(profile) => DefaultCredentialProviderBuilder::new()
                .with_profile(profile)
                .no_env()
                .no_web_identity()
                .no_ecs()
                .no_imds()
                .build(),
        };
        let domain = if region.starts_with("cn-") { "amazonaws.com.cn" } else { "amazonaws.com" };
        let url = endpoint.unwrap_or_else(|| format!("https://{service}.{region}.{domain}/"));
        let signer = Signer::new(default_context(), provider, RequestSigner::new(service, &region));
        Ok((Self { client: client(ANSWER)?, signer: Some(signer) }, url))
    }

    async fn call(
        &self,
        url: &str,
        kind: &str,
        target: &str,
        body: &mut Vec<u8>,
    ) -> Result<Bytes, Error> {
        let digest = hex::encode(Sha256::digest(&*body));
        let headers = [
            (CONTENT_TYPE.as_str(), kind),
            ("x-amz-target", target),
            ("x-amz-content-sha256", &digest),
        ];
        let headers = if target.is_empty() { &[headers[0], headers[2]][..] } else { &headers };
        self.post(url, headers, body).await
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::{Cloud, Duration, Error, client};

    type Plain = Cloud<reqsign::aws::Credential>;

    #[tokio::test]
    async fn redirects_and_silence_are_failures() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let _ = socket.read(&mut [0; 1024]).await?;
            let reply = b"HTTP/1.1 302 Found\r\nlocation: /login\r\ncontent-length: 0\r\n\r\n";
            socket.write_all(reply).await?;
            let _ = socket.read(&mut [0; 1024]).await?;
            Ok::<_, std::io::Error>((socket, listener.accept().await?))
        });
        let cloud = Plain { client: client(Duration::from_millis(300))?, signer: None };
        let mut body = b"{}".to_vec();
        let answer = cloud.post(&url, &[], &mut body).await;
        assert!(matches!(answer, Err(Error::Refused(status, _)) if status == 302));
        let silent = timeout(Duration::from_secs(5), cloud.post(&url, &[], &mut body)).await?;
        assert!(matches!(silent, Err(Error::Http(_))));
        assert_eq!(body, b"{}");
        server.abort();
        Ok(())
    }
}
