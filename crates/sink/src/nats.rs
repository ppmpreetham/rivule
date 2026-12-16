use std::time::Duration;

use async_nats::jetstream::context::{Context, ContextBuilder, PublishAckFuture};
use async_nats::jetstream::stream::{Config, StorageType};
use async_nats::{ConnectOptions, HeaderMap, Subject};
use futures_util::future::ready;
use futures_util::stream::iter;
use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
use serde::Deserialize;

use super::batch::{Batch, Message};
use super::error::Error;

const IN_FLIGHT: usize = 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    url: String,
    #[serde(rename = "stream-name", default = "default::stream")]
    stream: String,
    #[serde(rename = "create-stream", default)]
    create: bool,
    #[serde(default = "default::subjects")]
    subjects: Vec<String>,
    #[serde(default)]
    storage: Storage,
    #[serde(rename = "auth.jwt")]
    jwt: Option<String>,
    #[serde(rename = "auth.seed")]
    seed: Option<String>,
    #[serde(rename = "auth.user")]
    user: Option<String>,
    #[serde(rename = "auth.password")]
    password: Option<String>,
    #[serde(rename = "async.enabled", default = "default::enabled")]
    concurrent: bool,
    #[serde(rename = "async.timeout.ms", default = "default::timeout")]
    timeout: u64,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Storage {
    #[default]
    Memory,
    File,
}

mod default {
    pub fn stream() -> String {
        "DebeziumStream".into()
    }

    pub fn subjects() -> Vec<String> {
        vec!["*.*.*".into()]
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn timeout() -> u64 {
        5000
    }
}

pub struct Nats {
    context: Context,
    in_flight: usize,
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Nats(error.into())
}

impl Nats {
    pub async fn connect(settings: Settings) -> Result<Self, Error> {
        let options = ConnectOptions::new();
        let options = match (settings.user, settings.password, settings.jwt, settings.seed) {
            (Some(user), Some(password), None, None) => options.user_and_password(user, password),
            (None, None, Some(jwt), Some(seed)) => {
                let credentials = format!(
                    "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\
                     -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
                );
                options.credentials(&credentials).map_err(failed)?
            }
            (None, None, None, None) => options,
            _ => {
                return Err(failed(
                    "set either auth.user and auth.password, or auth.jwt and auth.seed",
                ));
            }
        };
        let servers = settings.url.split(',').map(str::trim).collect::<Vec<_>>();
        let client = options.connect(servers).await.map_err(failed)?;
        let timeout = Duration::from_millis(settings.timeout);
        let context = ContextBuilder::new().timeout(timeout).ack_timeout(timeout).build(client);
        if settings.create {
            let storage = match settings.storage {
                Storage::Memory => StorageType::Memory,
                Storage::File => StorageType::File,
            };
            let (name, subjects) = (settings.stream, settings.subjects);
            let config = Config { name, subjects, storage, ..Config::default() };
            context.get_or_create_stream(config).await.map_err(failed)?;
        }
        Ok(Self { context, in_flight: if settings.concurrent { IN_FLIGHT } else { 1 } })
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        iter(batch.messages())
            .then(|message| self.publish(message))
            .map_ok(|acknowledged| acknowledged.into_future().map_err(failed))
            .try_buffered(self.in_flight)
            .try_for_each(|_| ready(Ok(())))
            .await
    }

    async fn publish(&self, message: Message<'_>) -> Result<PublishAckFuture, Error> {
        let mut headers = HeaderMap::new();
        for (name, value) in message.headers() {
            headers.insert(name, str::from_utf8(value).map_err(failed)?);
        }
        let payload = message.value.map(|value| message.share(value)).unwrap_or_default();
        let subject =
            Subject::from_utf8(message.share(message.topic.as_bytes())).map_err(failed)?;
        self.context.publish_with_headers(subject, headers, payload).await.map_err(failed)
    }
}
