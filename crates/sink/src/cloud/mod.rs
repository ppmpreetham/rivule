mod kinesis;
mod pubsub;
mod sns;
mod sqs;

use std::mem::take;
use std::time::Duration;

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::Method;
use http::header::CONTENT_TYPE;
use reqsign::aws::{DefaultCredentialProvider, DefaultCredentialProviderBuilder, RequestSigner};
use reqsign::{Signer, default_context};
use reqwest::Client;
use rivule_client::cloud::{AWS, CloudError, Retry, exchange, http_client};
use rivule_config::{JavaUri, Properties};
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub use kinesis::Kinesis;
pub use pubsub::PubSub;
pub use sns::Sns;
pub use sqs::Sqs;

use super::error::Error;

const FIFO: &str = ".fifo";

const ANSWER: Duration = Duration::from_secs(30);

type Aws = Cloud<reqsign::aws::Credential>;

const ONCE: Retry = Retry { tries: 1, transient: |_, _| false, delay: |_, _, _| Duration::ZERO };

struct Cloud<K: reqsign::SigningCredential> {
    client: Client,
    signer: Option<Signer<K>>,
    sdk: Retry,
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
    Ok(http_client(answer)?)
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
        let signer = self.signer.as_ref();
        let call = async || {
            exchange(&self.client, signer, &Method::POST, url, headers, body.slice(..)).await
        };
        let (status, text) = self.sdk.run(CloudError::is_exchange, call).await?;
        if status.is_success() {
            return Ok(text);
        }
        Err(Error::Refused(status, String::from_utf8_lossy(&text).into()))
    }
}

impl Aws {
    fn new(properties: &Properties, prefix: &str, service: &str) -> Result<(Self, String), Error> {
        let AwsSettings { region, endpoint, profile } = properties.section(prefix)?;
        endpoint.as_deref().map(JavaUri::parse).transpose()?;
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
        Ok((Self { client: client(ANSWER)?, signer: Some(signer), sdk: AWS }, url))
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
pub(super) mod mock {
    use std::error::Error as StdError;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::task::JoinHandle;

    async fn request(socket: &mut TcpStream) -> std::io::Result<()> {
        let mut seen = Vec::with_capacity(4096);
        let mut chunk = [0; 4096];
        loop {
            let read = socket.read(&mut chunk).await?;
            seen.extend_from_slice(&chunk[..read]);
            let Some(end) = seen.windows(4).position(|window| window == b"\r\n\r\n") else {
                if read == 0 {
                    return Ok(());
                }
                continue;
            };
            let head = String::from_utf8_lossy(&seen[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|length| length.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if seen.len() >= end + 4 + length || read == 0 {
                return Ok(());
            }
        }
    }

    pub struct Server {
        pub url: String,
        calls: UnboundedReceiver<()>,
        task: JoinHandle<std::io::Result<()>>,
    }

    impl Server {
        pub async fn start(
            answers: &'static [(u16, &'static str)],
        ) -> Result<Self, Box<dyn StdError>> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/", listener.local_addr()?);
            let (sender, calls) = unbounded_channel();
            let task = tokio::spawn(async move {
                for at in 0.. {
                    let (mut socket, _) = listener.accept().await?;
                    if request(&mut socket).await.is_err() {
                        continue;
                    }
                    let _ = sender.send(());
                    let Some((status, body)) = answers.get(at).filter(|(status, _)| *status > 0)
                    else {
                        continue;
                    };
                    let answer = format!(
                        "HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(answer.as_bytes()).await?;
                }
                Ok(())
            });
            Ok(Self { url, calls, task })
        }

        pub fn calls(mut self) -> usize {
            self.task.abort();
            let mut count = 0;
            while self.calls.try_recv().is_ok() {
                count += 1;
            }
            count
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::{Cloud, Duration, Error, ONCE, client};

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
        let cloud = Plain { client: client(Duration::from_millis(300))?, signer: None, sdk: ONCE };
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
