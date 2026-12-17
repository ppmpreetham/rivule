use std::collections::HashMap;
use std::time::Duration;

use diqwest::{DigestAuthSession, WithDigestAuth};
use futures_util::stream::iter;
use futures_util::{StreamExt, TryStreamExt};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Client;
use reqwest::header::CONTENT_TYPE;
use reqwest::redirect::Policy;
use rivule_config::Properties;
use serde::Deserialize;

use super::Body;
use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::Retry;

const PREFIX: &str = "debezium.sink.infinispan.";
const IN_FLIGHT: usize = 64;
const TIMEOUT: Duration = Duration::from_secs(60);
const RETRY: Retry = Retry::constant(3, Duration::from_millis(200));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "server.host")]
    host: String,
    #[serde(rename = "server.port", default = "default_port")]
    port: u16,
    cache: String,
    user: Option<String>,
    password: Option<String>,
}

const fn default_port() -> u16 {
    11222
}

pub struct Infinispan {
    client: Client,
    url: String,
    login: Option<DigestAuthSession>,
    kind: &'static str,
}

impl Infinispan {
    pub fn new(properties: &Properties, value: Body) -> Result<Self, Error> {
        let Settings { host, port, cache, user, password } = properties.section(PREFIX)?;
        let cache = utf8_percent_encode(&cache, NON_ALPHANUMERIC);
        Ok(Self {
            client: Client::builder().redirect(Policy::none()).timeout(TIMEOUT).build()?,
            url: format!("http://{host}:{port}/rest/v2/caches/{cache}/"),
            login: user
                .zip(password)
                .map(|(user, password)| DigestAuthSession::new(user, password)),
            kind: if value == Body::Bytes { "application/octet-stream" } else { "text/plain" },
        })
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        let mut entries = HashMap::with_capacity(batch.len());
        for message in batch.messages().filter(|message| message.value.is_some()) {
            entries.insert(message.key_text()?.ok_or(Error::NoKey)?, message);
        }
        let puts = entries.iter().map(|(key, message)| {
            RETRY.run(async || self.put(key, message).await, Error::is_remote)
        });
        let in_flight = if self.login.is_some() { 1 } else { IN_FLIGHT };
        iter(puts).buffer_unordered(in_flight).try_collect().await
    }

    async fn put(&self, key: &str, message: &Message<'_>) -> Result<(), Error> {
        let url = format!("{}{}", self.url, utf8_percent_encode(key, NON_ALPHANUMERIC));
        let request = self
            .client
            .put(url)
            .header(CONTENT_TYPE, self.kind)
            .header("key-content-type", "text/plain")
            .body(message.value.map(|value| message.share(value)).unwrap_or_default());
        let answer = match &self.login {
            Some(login) => request.send_digest_auth(login).await?,
            None => request.send().await?,
        };
        let status = answer.status();
        if status.is_success() {
            return Ok(());
        }
        Err(Error::Refused(status, answer.text().await?.into()))
    }
}
