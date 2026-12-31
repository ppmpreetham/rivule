use std::pin::pin;
use std::thread;
use std::time::Duration;

use async_nats::jetstream::context::{
    Context, ContextBuilder, PublishAckFuture, PublishError, PublishErrorKind,
};
use async_nats::jetstream::stream::{Config, StorageType};
use async_nats::jetstream::{Error as ApiError, ErrorCode};
use async_nats::{Client, ConnectOptions, Event, HeaderMap, ToServerAddrs};
use futures_util::future::{ready, select};
use futures_util::stream::iter;
use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
use rivule_client::Keystore;
use serde::Deserialize;
use tokio::runtime::Builder;
use tokio::sync::{oneshot, watch};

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
    #[serde(rename = "auth.tls.keystore.password")]
    keystore_password: Option<String>,
    #[serde(rename = "auth.tls.password")]
    key_password: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Login<'a> {
    Credentials { jwt: &'a str, seed: &'a str },
    User { user: &'a str, password: &'a str },
    Keystore { path: &'a str, password: &'a str, key: &'a str },
    Anonymous,
}

impl Login<'_> {
    const fn keys(&self) -> &'static [&'static str] {
        match self {
            Self::Credentials { .. } => &["auth.jwt", "auth.seed"],
            Self::User { .. } => &["auth.user", "auth.password"],
            Self::Keystore { .. } => {
                &["auth.tls.keystore", "auth.tls.keystore.password", "auth.tls.password"]
            }
            Self::Anonymous => &[],
        }
    }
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

const CLOSED: &str = "Connection is Closed";

pub struct Watched {
    lost: watch::Receiver<bool>,
    _running: oneshot::Sender<()>,
}

pub async fn connect<A>(options: ConnectOptions, servers: A) -> Result<(Client, Watched), Error>
where
    A: ToServerAddrs + Send + 'static,
{
    let (lost, watch) = watch::channel(false);
    let mut ended = lost.subscribe();
    let (started, reconnects) = watch::channel(false);
    let options =
        options
            .reconnect_delay_callback(move |_| {
                if *reconnects.borrow() { Duration::MAX } else { Duration::ZERO }
            })
            .event_callback(move |event| {
                if matches!(event, Event::Disconnected | Event::Closed) {
                    lost.send_replace(true);
                }
                ready(())
            });
    let (running, stopped) = oneshot::channel::<()>();
    let (opened, client) = oneshot::channel();
    let runtime = Builder::new_current_thread().enable_all().build()?;
    thread::Builder::new().name("nats".into()).spawn(move || {
        runtime.block_on(async move {
            let client = options.connect(servers).await;
            let open = client.is_ok();
            started.send_replace(open);
            if opened.send(client).is_ok() && open {
                select(stopped, pin!(ended.wait_for(|&lost| lost))).await;
            }
        });
    })?;
    let client = client.await.map_err(Error::nats)?.map_err(Error::nats)?;
    Ok((client, Watched { lost: watch, _running: running }))
}

impl Watched {
    pub fn check(&self) -> Result<(), Error> {
        if *self.lost.borrow() { Err(Error::nats(CLOSED)) } else { Ok(()) }
    }
}

fn is_temporary(error: &PublishError) -> bool {
    let api = std::error::Error::source(error).and_then(|of| of.downcast_ref::<ApiError>());
    api.is_none_or(|error| {
        let code = error.error_code();
        TEMPORARY.contains(&code) || error.code() > 500 && !FATAL.contains(&code)
    })
}

impl Settings {
    fn login(&self) -> Login<'_> {
        let login = match self {
            Self { jwt: Some(jwt), seed: Some(seed), .. } => Login::Credentials { jwt, seed },
            Self { user: Some(user), password: Some(password), .. } => {
                Login::User { user, password }
            }
            Self {
                keystore: Some(path),
                keystore_password: Some(password),
                key_password: Some(key),
                ..
            } => Login::Keystore { path, password, key },
            _ => Login::Anonymous,
        };
        let given = [
            ("auth.jwt", self.jwt.is_some()),
            ("auth.seed", self.seed.is_some()),
            ("auth.user", self.user.is_some()),
            ("auth.password", self.password.is_some()),
            ("auth.tls.keystore", self.keystore.is_some()),
            ("auth.tls.keystore.password", self.keystore_password.is_some()),
            ("auth.tls.password", self.key_password.is_some()),
        ];
        for (key, _) in given.into_iter().filter(|&(key, set)| set && !login.keys().contains(&key))
        {
            tracing::warn!(key, "the NATS JetStream option is ignored");
        }
        login
    }
}

impl Nats {
    pub async fn connect(settings: Settings) -> Result<Self, Error> {
        let options = ConnectOptions::new();
        let options = match settings.login() {
            Login::Credentials { jwt, seed } => {
                let credentials = format!(
                    "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\
                     -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
                );
                options.credentials(&credentials).map_err(Error::nats)?
            }
            Login::User { user, password } => {
                options.user_and_password(user.into(), password.into())
            }
            Login::Keystore { path, password, key } => {
                let store = Keystore::read(path, password, key).map_err(Error::nats)?;
                let tls = store.tls_without_name_check().map_err(Error::nats)?;
                options.tls_client_config(tls).require_tls(true)
            }
            Login::Anonymous => options,
        };
        let servers = settings.url.split(',').map(str::trim).map(Box::<str>::from);
        let (client, watched) = connect(options, servers.collect::<Vec<_>>()).await?;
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
        if self.watched.check().is_err() {
            return Err(PublishError::with_source(PublishErrorKind::Other, CLOSED));
        }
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
    use rivule_config::Properties;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufStream};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, sleep, timeout};

    use super::{Login, Settings, connect};

    fn settings(options: &str) -> Result<Settings, Box<dyn StdError>> {
        Ok(Properties::parse(&format!("url=nats://h\n{options}"))?.section("")?)
    }

    #[test]
    fn the_login_is_chosen_in_debeziums_order() -> Result<(), Box<dyn StdError>> {
        let all = settings(
            "auth.jwt=j\nauth.seed=s\nauth.user=u\nauth.password=p\nauth.tls.keystore=k\n\
             auth.tls.keystore.password=kp\nauth.tls.password=tp",
        )?;
        assert_eq!(all.login(), Login::Credentials { jwt: "j", seed: "s" });
        let user = settings("auth.jwt=j\nauth.user=u\nauth.password=p\nauth.tls.keystore=k")?;
        assert_eq!(user.login(), Login::User { user: "u", password: "p" });
        let keystore = settings(
            "auth.user=u\nauth.tls.keystore=k\nauth.tls.keystore.password=\nauth.tls.password=t",
        )?;
        assert_eq!(keystore.login(), Login::Keystore { path: "k", password: "", key: "t" });
        let partial = settings("auth.tls.keystore=k\nauth.tls.keystore.password=kp")?;
        assert_eq!(partial.login(), Login::Anonymous);
        Ok(())
    }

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
            Ok::<_, std::io::Error>((listener, socket))
        });
        let (client, watched) = connect(ConnectOptions::new(), address.to_string()).await?;
        let (listener, socket) = server.await??;
        assert!(watched.check().is_ok());
        drop(socket);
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
        assert!(timeout(Duration::from_secs(5), client.flush()).await?.is_err());
        assert!(timeout(Duration::from_millis(500), listener.accept()).await.is_err());
        Ok(())
    }
}
