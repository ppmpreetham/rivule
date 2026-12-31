use std::env::var;
use std::mem::take;
use std::num::NonZeroUsize;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use reqwest::Client;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use rivule_config::{JavaUri, Properties};
use serde::Deserialize;
use uuid::Uuid;

use super::Body;
use super::auth::Auth;
use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::Retry;

const PREFIX: &str = "debezium.sink.http.";
const AUTH: &str = "authentication.";

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(default)]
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

pub struct Http {
    client: Client,
    settings: Settings,
    content_type: &'static str,
    body: Vec<u8>,
    auth: Option<Auth>,
}

impl Http {
    pub fn new(properties: &Properties, body: Body) -> Result<Self, Error> {
        let mut settings = properties.lenient::<Settings>(PREFIX, &[AUTH])?;
        if let Ok(url) = var("K_SINK") {
            settings.url = url;
        }
        if settings.url.is_empty() {
            return Err(Error::NoUrl);
        }
        if settings.batch && body == Body::Bytes {
            return Err(Error::BinaryArray);
        }
        let client = Client::builder()
            .timeout(Duration::from_millis(settings.timeout))
            .redirect(Policy::none())
            .build()?;
        let format = properties.get("debezium.format.value").map(str::trim).unwrap_or_default();
        let content_type = match format.to_ascii_lowercase().as_str() {
            "avro" => "avro/bytes",
            "cloudevents" => "application/cloudevents+json",
            _ => "application/json",
        };
        let auth = Auth::new(properties, &format!("{PREFIX}{AUTH}"))?;
        JavaUri::parse(&settings.url)?;
        Ok(Self { client, settings, content_type, body: Vec::new(), auth })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        if self.settings.batch {
            return self.write_arrays(batch).await;
        }
        for message in batch.messages() {
            let Some(value) = message.value else { continue };
            self.send(&message, message.share(value)).await?;
        }
        Ok(())
    }

    async fn write_arrays(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut values =
            batch.messages().filter_map(|message| Some((message, message.value?))).peekable();
        while let Some(&(first, _)) = values.peek() {
            self.body.clear();
            for (_, value) in values.by_ref().take(self.settings.batch_size.get()) {
                self.body.push(if self.body.is_empty() { b'[' } else { b',' });
                self.body.extend_from_slice(value);
            }
            self.body.push(b']');
            let body = Bytes::from(take(&mut self.body));
            self.send(&first, body.slice(..)).await?;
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
        message.unique_headers().map(header).collect()
    }

    async fn send(&mut self, message: &Message<'_>, body: Bytes) -> Result<(), Error> {
        let id = Uuid::new_v4();
        let headers = self.headers(message)?;
        let Self { client, settings, content_type, auth, .. } = self;
        let retry = Retry::constant(settings.retries, Duration::from_millis(settings.interval));
        let post = async || {
            let request = client
                .post(&settings.url)
                .header(CONTENT_TYPE, *content_type)
                .headers(headers.iter().map(|(name, value)| (name.into(), value.into())).collect())
                .body(body.slice(..));
            let request = match auth {
                Some(auth) => auth.sign(client, id, &body, request).await?,
                None => request,
            };
            let status = request.send().await?.status();
            if status.is_success() { Ok(()) } else { Err(Error::Status(status)) }
        };
        retry.run(post, |error| matches!(error, Error::Http(_) | Error::Status(_))).await
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use reqwest::header::HeaderMap;
    use rivule_config::Properties;
    use standardwebhooks::Webhook;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Batch, Body, Http, PREFIX};

    pub(crate) async fn serve(
        listener: TcpListener,
        statuses: &[&str],
    ) -> std::io::Result<Vec<String>> {
        let mut requests = Vec::new();
        for status in statuses {
            let (mut socket, _) = listener.accept().await?;
            let mut bytes = vec![0; 4096];
            let mut length = 0;
            loop {
                length += socket.read(&mut bytes[length..]).await?;
                let text = String::from_utf8_lossy(&bytes[..length]);
                let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                if header(head, "content-length") == Some(&body.len().to_string()) {
                    break;
                }
            }
            let (status, body) = status.split_once('|').unwrap_or((status, ""));
            let reply = format!(
                "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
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
        let text =
            ["url=http://{address}/", "retry.interval.ms=1"].into_iter().chain(options.lines());
        let text = text.map(|line| format!("{PREFIX}{line}\n")).collect::<Vec<_>>().concat();
        let text = text.replace("{address}", address);
        Ok(Http::new(&Properties::parse(&text)?, Body::Json)?)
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
        let request = &server.await??[0];
        assert!(request.contains("x-debezium-op: Yw=="));
        assert!(request.ends_with("[{\"a\":1},{\"a\":2}]"));
        Ok(())
    }

    #[tokio::test]
    async fn retries_counts_all_attempts() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut sink = sink(&listener.local_addr()?.to_string(), "retries=2")?;
        let server = tokio::spawn(async { serve(listener, &["500 No", "500 No"]).await });
        assert!(sink.write(&batch()?).await.is_err());
        assert_eq!(server.await??.len(), 2);
        Ok(())
    }

    pub(crate) fn header<'r>(request: &'r str, name: &str) -> Option<&'r str> {
        let named = |(key, _): &(&str, &str)| key.eq_ignore_ascii_case(name);
        request.lines().find_map(|line| line.split_once(": ").filter(named).map(|(_, value)| value))
    }

    #[tokio::test]
    async fn webhooks_are_signed() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
        let options = format!(
            "batch.enabled=true\nauthentication.type=Standard-Webhooks\n\
             authentication.webhook.secret={secret}"
        );
        let mut sink = sink(&listener.local_addr()?.to_string(), &options)?;
        let server = tokio::spawn(async { serve(listener, &["500 No", "200 OK"]).await });
        sink.write(&batch()?).await?;
        let requests = server.await??;
        let id = header(&requests[0], "webhook-id").ok_or("no id")?;
        assert_eq!(header(&requests[1], "webhook-id"), Some(id));
        let mut headers = HeaderMap::new();
        for name in ["webhook-id", "webhook-signature", "webhook-timestamp"] {
            headers.insert(name, header(&requests[1], name).ok_or(name)?.parse()?);
        }
        Webhook::new(secret)?.verify(b"[{\"a\":1},{\"a\":2}]", &headers)?;
        Ok(())
    }

    #[tokio::test]
    async fn tokens_are_fetched_and_renewed() -> Result<(), Box<dyn StdError>> {
        let jwt = "authentication.type=jwt\nauthentication.jwt.username=u\n\
            authentication.jwt.password=p\nauthentication.jwt.url=http://{address}/";
        let oauth = "authentication.type=oauth2\nauthentication.oauth2.client-id=u\n\
            authentication.oauth2.client_secret=p q\nauthentication.oauth2.scope=a b\n\
            authentication.oauth2.params.audience=x&y\n\
            authentication.oauth2.token_url=http://{address}/token\n\
            authentication.oauth2.client_auth_method=client_secret_post";
        let answers = [
            r#"{"expires_in":0,"jwt":"T","jwt_refresh_token":"R","refresh_token_expires_in":9}"#,
            r#"{"access_token":"T","expires_in":"100","token_type":"x"}"#,
        ];
        for (options, answer) in [jwt, oauth].into_iter().zip(answers) {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let mut sink = sink(&listener.local_addr()?.to_string(), options)?;
            let login = format!("200 OK\r\nx: y|{answer}");
            let server = tokio::spawn(async move {
                let first = [login.as_str(), "200 OK"];
                let again = if options == jwt { &first[..] } else { &first[1..] };
                serve(listener, &[&first[..], again].concat()).await
            });
            sink.write(&batch()?).await?;
            let requests = server.await??;
            if options == jwt {
                let minutes =
                    r#""token_expiry_in_minutes":60,"refresh_token_expiry_in_minutes":1440}"#;
                assert!(requests[0].starts_with("POST /auth/authenticate "));
                let body = format!(r#"{{"username":"u","password":"p",{minutes}"#);
                assert!(requests[0].ends_with(&body));
                assert_eq!(header(&requests[1], "authorization"), Some("Bearer: T"));
                assert!(requests[2].starts_with("POST /auth/refreshToken "));
                assert!(requests[2].ends_with(&format!(r#"{{"jwt_refresh_token":"R",{minutes}"#)));
            } else {
                assert!(requests[0].starts_with("POST /token "));
                let form = "grant_type=client_credentials&scope=a+b&client_id=u&client_secret=p+q\
                    &audience=x%26y";
                assert!(requests[0].ends_with(form), "{}", requests[0]);
                assert_eq!(header(&requests[2], "authorization"), Some("Bearer T"));
            }
        }
        Ok(())
    }
}
