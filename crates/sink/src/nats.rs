use std::time::Duration;

use async_nats::jetstream::context::{Context, ContextBuilder, PublishAckFuture, PublishError};
use async_nats::jetstream::stream::{Config, StorageType};
use async_nats::jetstream::{Error as ApiError, ErrorCode};
use async_nats::{ConnectOptions, Event, HeaderMap};
use futures_util::future::ready;
use futures_util::stream::iter;
use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
use rivule_client::Keystore;
use serde::Deserialize;
use tokio::sync::watch;

use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::Retry;

const IN_FLIGHT: usize = 1024;
const DESCRIPTION: &str = "The debezium stream, contains messages which are coming from debezium";
const FATAL: [ErrorCode; 4] = [
    ErrorCode::STREAM_NOT_FOUND,
    ErrorCode::BAD_REQUEST,
    ErrorCode::JETSTREAM_NOT_ENABLED_FOR_ACCOUNT,
    ErrorCode::JETSTREAM_NOT_ENABLED,
];
const TEMPORARY: [ErrorCode; 5] = [
    ErrorCode::CLUSTER_NOT_AVAILABLE,
    ErrorCode::INSUFFICIENT_RESOURCES,
    ErrorCode::STREAM_STORE_FAILED,
    ErrorCode::STREAM_TOO_MANY_REQUESTS,
    ErrorCode::STREAM_MAX_STREAM_BYTES_EXCEEDED,
];

#[derive(Deserialize)]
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
    #[serde(rename = "sync.retries", default = "default::retries")]
    retries: u32,
    #[serde(rename = "sync.retry.interval.ms", default = "default::interval")]
    interval: u64,
    #[serde(rename = "sync.retry.max.interval.ms", default = "default::max_interval")]
    max_interval: u64,
    #[serde(rename = "sync.retry.backoff.multiplier", default = "default::multiplier")]
    multiplier: f64,
    #[serde(rename = "auth.tls.keystore")]
    keystore: Option<String>,
    #[serde(rename = "auth.tls.keystore.password", default)]
    keystore_password: String,
    #[serde(rename = "auth.tls.password", default)]
    key_password: String,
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

    pub const fn retries() -> u32 {
        5
    }

    pub const fn interval() -> u64 {
        1000
    }

    pub const fn max_interval() -> u64 {
        60_000
    }

    pub const fn multiplier() -> f64 {
        2.0
    }
}

pub struct Nats {
    context: Context,
    watched: Watched,
    sync: Option<Retry>,
    wait: Duration,
}

pub struct Watched(watch::Receiver<bool>);

pub fn watched(options: ConnectOptions) -> (ConnectOptions, Watched) {
    let (lost, watch) = watch::channel(false);
    let options = options.event_callback(move |event| {
        if matches!(event, Event::Disconnected) {
            lost.send_replace(true);
        }
        ready(())
    });
    (options, Watched(watch))
}

impl Watched {
    pub fn check(&self) -> Result<(), Error> {
        if *self.0.borrow() { Err(Error::nats("Connection is Closed")) } else { Ok(()) }
    }
}

fn is_temporary(error: &PublishError) -> bool {
    let api = std::error::Error::source(error).and_then(|of| of.downcast_ref::<ApiError>());
    api.is_none_or(|error| {
        let code = error.error_code();
        TEMPORARY.contains(&code) || error.code() > 500 && !FATAL.contains(&code)
    })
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
                options.credentials(&credentials).map_err(Error::nats)?
            }
            (None, None, None, None) => options,
            _ => {
                return Err(Error::nats(
                    "set either auth.user and auth.password, or auth.jwt and auth.seed",
                ));
            }
        };
        let options = match &settings.keystore {
            Some(path) => {
                let (password, key) = (&settings.keystore_password, &settings.key_password);
                let store = Keystore::read(path, password, key).map_err(Error::nats)?;
                options.tls_client_config(store.tls().map_err(Error::nats)?).require_tls(true)
            }
            None => options,
        };
        let servers = settings.url.split(',').map(str::trim).collect::<Vec<_>>();
        let (options, watched) = watched(options);
        let client = options.connect(servers).await.map_err(Error::nats)?;
        let timeout = Duration::from_millis(settings.timeout);
        let context = ContextBuilder::new().timeout(timeout).ack_timeout(timeout).build(client);
        if settings.create {
            let storage = match settings.storage {
                Storage::Memory => StorageType::Memory,
                Storage::File => StorageType::File,
            };
            let (name, subjects) = (settings.stream, settings.subjects);
            let description = Some(DESCRIPTION.into());
            let config = Config { name, subjects, storage, description, ..Config::default() };
            context.create_stream(config).await.map_err(Error::nats)?;
        }
        Ok(Self {
            context,
            watched,
            wait: timeout,
            sync: (!settings.concurrent).then_some(Retry {
                attempts: settings.retries,
                delay: Duration::from_millis(settings.interval),
                longest: Duration::from_millis(settings.max_interval),
                factor: settings.multiplier,
            }),
        })
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        self.watched.check()?;
        self.send(batch).await?;
        self.watched.check()
    }

    async fn send(&self, batch: &Batch) -> Result<(), Error> {
        let messages = batch.messages().filter(|message| message.value.is_some());
        let Some(retry) = &self.sync else {
            let published = iter(messages)
                .then(|message| self.publish(message).map_err(Error::nats))
                .map_ok(|acknowledged| acknowledged.into_future().map_err(Error::nats))
                .try_buffered(IN_FLIGHT)
                .try_for_each(|_| ready(Ok(())));
            return tokio::time::timeout(self.wait, published).await?;
        };
        for message in messages {
            let publish = async || self.publish(message).await?.await;
            retry.run(publish, is_temporary).await.map_err(Error::nats)?;
        }
        Ok(())
    }

    async fn publish(&self, message: Message<'_>) -> Result<PublishAckFuture, PublishError> {
        let mut headers = HeaderMap::new();
        for (name, value) in message.headers() {
            headers.insert(name, &*String::from_utf8_lossy(value));
        }
        let payload = message.value.map(|value| message.share(value)).unwrap_or_default();
        self.context.publish_with_headers(message.topic.to_owned(), headers, payload).await
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use async_nats::ConnectOptions;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufStream};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, sleep, timeout};

    use super::watched;

    #[tokio::test]
    async fn a_lost_connection_is_not_used_again() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufStream::new(socket);
            socket.write_all(b"INFO {\"server_id\":\"s\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true}\r\n").await?;
            socket.flush().await?;
            let mut line = String::new();
            while socket.read_line(&mut line).await? > 0 && !line.ends_with("PING\r\n") {}
            socket.write_all(b"PONG\r\n").await?;
            socket.flush().await?;
            Ok::<_, std::io::Error>(())
        });
        let (options, watched) = watched(ConnectOptions::new());
        let client = options.connect(address.to_string()).await?;
        assert!(watched.check().is_ok());
        server.await??;
        timeout(Duration::from_secs(5), async {
            while watched.check().is_ok() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert_eq!(
            watched.check().map_err(|error| error.to_string()),
            Err("NATS did not accept the messages".into())
        );
        drop(client);
        Ok(())
    }
}
