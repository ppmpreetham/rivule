use std::mem::take;
use std::num::NonZeroUsize;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder};
use serde::Deserialize;
use tokio::time::sleep;

use super::Body;
use super::batch::{Batch, Message};
use super::error::Error;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    url: String,
    #[serde(rename = "timeout.ms", default = "default::timeout")]
    timeout: u64,
    #[serde(default = "default::retries")]
    retries: u32,
    #[serde(rename = "retry.interval.ms", default = "default::interval")]
    interval: u64,
    #[serde(rename = "headers.prefix", default = "default::prefix")]
    prefix: String,
    #[serde(rename = "headers.encode.base64", default = "default::enabled")]
    encode: bool,
    #[serde(rename = "batch.enabled", default)]
    batch: bool,
    #[serde(rename = "batch.max-size", default = "default::batch")]
    batch_size: NonZeroUsize,
}

mod default {
    use std::num::NonZeroUsize;

    const BATCH: NonZeroUsize = NonZeroUsize::new(200).expect("not zero");

    pub const fn timeout() -> u64 {
        60_000
    }

    pub const fn retries() -> u32 {
        5
    }

    pub const fn interval() -> u64 {
        1000
    }

    pub fn prefix() -> String {
        "X-DEBEZIUM-".into()
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn batch() -> NonZeroUsize {
        BATCH
    }
}

#[derive(Debug)]
pub struct Http {
    client: Client,
    settings: Settings,
    content_type: &'static str,
    body: Vec<u8>,
}

impl Http {
    pub fn new(settings: Settings, body: Body) -> Result<Self, Error> {
        if settings.batch && body != Body::Json {
            return Err(Error::BinaryArray);
        }
        let client = Client::builder()
            .timeout(Duration::from_millis(settings.timeout))
            .redirect(Policy::none())
            .build()?;
        let content_type = if body == Body::Bytes { "avro/bytes" } else { "application/json" };
        Ok(Self { client, settings, content_type, body: Vec::new() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        if self.settings.batch {
            return self.write_arrays(batch).await;
        }
        for message in batch.messages() {
            let Some(value) = message.value else { continue };
            self.send(|request| {
                Ok(request.headers(self.headers(&message)?).body(message.share(value)))
            })
            .await?;
        }
        Ok(())
    }

    async fn write_arrays(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut values = batch.messages().filter_map(|message| message.value).peekable();
        while values.peek().is_some() {
            self.body.clear();
            for value in values.by_ref().take(self.settings.batch_size.get()) {
                self.body.push(if self.body.is_empty() { b'[' } else { b',' });
                self.body.extend_from_slice(value);
            }
            self.body.push(b']');
            let body = Bytes::from(take(&mut self.body));
            self.send(|request| Ok(request.body(body.slice(..)))).await?;
            self.body = body.into();
        }
        Ok(())
    }

    fn headers(&self, message: &Message<'_>) -> Result<HeaderMap, Error> {
        let header = |(name, value): (&str, &[u8])| {
            let name = format!("{}{name}", self.settings.prefix);
            let name = HeaderName::try_from(name).map_err(|_| Error::Header)?;
            let value = if self.settings.encode {
                HeaderValue::try_from(STANDARD.encode(value))
            } else {
                HeaderValue::from_bytes(value)
            };
            Ok((name, value.map_err(|_| Error::Header)?))
        };
        message.headers().map(header).collect()
    }

    async fn send(
        &self,
        fill: impl Fn(RequestBuilder) -> Result<RequestBuilder, Error>,
    ) -> Result<(), Error> {
        let mut retries = self.settings.retries;
        loop {
            let request =
                self.client.post(&self.settings.url).header(CONTENT_TYPE, self.content_type);
            let failure = match fill(request)?.send().await {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(response) => Error::Status(response.status()),
                Err(error) => error.into(),
            };
            if retries == 0 {
                return Err(failure);
            }
            retries -= 1;
            sleep(Duration::from_millis(self.settings.interval)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use rivule_config::Properties;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Batch, Body, Http};

    async fn serve(listener: TcpListener, statuses: &[&str]) -> std::io::Result<Vec<String>> {
        let mut requests = Vec::new();
        for status in statuses {
            let (mut socket, _) = listener.accept().await?;
            let mut bytes = vec![0; 4096];
            let mut length = 0;
            while !bytes[..length].ends_with(b"}") && !bytes[..length].ends_with(b"]") {
                length += socket.read(&mut bytes[length..]).await?;
            }
            let reply =
                format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            socket.write_all(reply.as_bytes()).await?;
            requests.push(String::from_utf8_lossy(&bytes[..length]).into_owned());
        }
        Ok(requests)
    }

    fn batch() -> Result<Batch, Infallible> {
        let mut batch = Batch::default();
        for value in ["{\"a\":1}", "{\"a\":2}"] {
            let mut draft = batch.draft("t");
            draft.value(|out| {
                out.extend_from_slice(value.as_bytes());
                Ok::<_, Infallible>(())
            })?;
            draft.header("op", |out| {
                out.push(b'c');
                Ok::<_, Infallible>(())
            })?;
            draft.finish();
        }
        batch.draft("t").finish();
        batch.seal();
        Ok(batch)
    }

    fn sink(address: &str, options: &str) -> Result<Http, Box<dyn StdError>> {
        let text = format!("url=http://{address}/\nretry.interval.ms=1\n{options}");
        Ok(Http::new(Properties::parse(&text)?.section("")?, Body::Json)?)
    }

    #[tokio::test]
    async fn each_value_is_posted_and_failures_are_retried() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut sink = sink(&listener.local_addr()?.to_string(), "")?;
        let server =
            tokio::spawn(async { serve(listener, &["302 Found", "200 OK", "200 OK"]).await });
        sink.write(&batch()?).await?;
        let requests = server.await??;
        assert!(requests[0].ends_with("{\"a\":1}") && requests[1].ends_with("{\"a\":1}"));
        assert!(requests[1].contains("x-debezium-op: Yw=="));
        assert!(requests[2].ends_with("{\"a\":2}"));
        Ok(())
    }

    #[tokio::test]
    async fn a_batch_is_one_array() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut sink = sink(&listener.local_addr()?.to_string(), "batch.enabled=true\n")?;
        let server = tokio::spawn(async { serve(listener, &["200 OK"]).await });
        sink.write(&batch()?).await?;
        assert!(server.await??[0].ends_with("[{\"a\":1},{\"a\":2}]"));
        Ok(())
    }
}
