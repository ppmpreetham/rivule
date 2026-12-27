use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use diqwest::{DigestAuthSession, WithDigestAuth};
use futures_util::stream::iter;
use futures_util::{StreamExt, TryStreamExt};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Client;
use reqwest::header::CONTENT_TYPE;
use reqwest::redirect::Policy;
use rivule_config::Properties;
use serde::Deserialize;

use super::batch::Batch;
use super::error::Error;
use super::retry::Retry;
use super::{Body, java_string};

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
    key: Body,
    value: Body,
}

impl Infinispan {
    pub fn new(properties: &Properties, key: Body, value: Body) -> Result<Self, Error> {
        let Settings { host, port, cache, user, password } = properties.section(PREFIX)?;
        let cache = utf8_percent_encode(&cache, NON_ALPHANUMERIC);
        Ok(Self {
            client: Client::builder().redirect(Policy::none()).timeout(TIMEOUT).build()?,
            url: format!("http://{host}:{port}/rest/v2/caches/{cache}/"),
            login: user
                .zip(password)
                .map(|(user, password)| DigestAuthSession::new(user, password)),
            key,
            value,
        })
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        let mut entries = HashMap::with_capacity(batch.len());
        for message in batch.messages().filter(|message| message.value.is_some()) {
            let key = java_string(message.key, self.key)?;
            let value = java_string(message.value, self.value)?;
            entries.insert(key, message.share(value.as_bytes()));
        }
        let puts = entries
            .iter()
            .map(|(key, value)| RETRY.run(async || self.put(key, value).await, Error::is_remote));
        let in_flight = if self.login.is_some() { 1 } else { IN_FLIGHT };
        iter(puts).buffer_unordered(in_flight).try_collect().await
    }

    async fn put(&self, key: &str, value: &Bytes) -> Result<(), Error> {
        let url = format!("{}{}", self.url, utf8_percent_encode(key, NON_ALPHANUMERIC));
        let request = self
            .client
            .put(url)
            .header(CONTENT_TYPE, "text/plain")
            .header("key-content-type", "text/plain")
            .body(value.slice(..));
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

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use super::{Batch, Body, Infinispan, Properties};

    #[tokio::test]
    async fn keys_and_values_must_be_java_strings() -> Result<(), Box<dyn StdError>> {
        let properties = Properties::parse(
            "debezium.sink.infinispan.server.host=127.0.0.1\ndebezium.sink.infinispan.cache=c\n",
        )?;
        for (key, body, kind) in [(None, Body::Json, "null"), (Some("k"), Body::Bytes, "[B")] {
            let sink = Infinispan::new(&properties, Body::Json, body)?;
            let mut batch = Batch::default();
            let mut draft = batch.draft("t");
            if let Some(key) = key {
                draft.key(|out| serde_json::to_writer(out, key))?;
            }
            draft.value(|out| serde_json::to_writer(out, "v"))?;
            draft.finish();
            batch.draft("t").finish();
            batch.seal();
            let failed = sink.write(&batch).await.map_err(|error| error.to_string());
            assert_eq!(failed, Err(format!("Unexpected data type '{kind}'")));
        }
        Ok(())
    }
}
