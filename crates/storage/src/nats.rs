use std::time::Duration;

use async_nats::jetstream::context::Context;
use async_nats::jetstream::object_store::{Config, GetErrorKind, ObjectStore};
use async_nats::{ConnectOptions, jetstream};
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use rivule_client::{Keystore, KeystoreError};
use rivule_config::flag;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};

use super::Error;

const LONGEST_NAME: usize = 255;
const READ: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Connection {
    url: String,
    #[serde(rename = "connection.timeout.ms")]
    timeout: u64,
    #[serde(rename = "max.reconnects")]
    reconnects: i64,
    #[serde(rename = "reconnect.wait.ms")]
    reconnect_wait: u64,
    user: String,
    password: String,
    token: String,
    #[serde(rename = "tls.enabled", deserialize_with = "flag")]
    tls: bool,
    #[serde(rename = "tls.truststore.path")]
    truststore: String,
    #[serde(rename = "tls.truststore.password")]
    truststore_password: String,
    #[serde(rename = "tls.truststore.type")]
    _truststore_type: String,
    #[serde(rename = "tls.keystore.path")]
    keystore: String,
    #[serde(rename = "tls.keystore.password")]
    keystore_password: String,
    #[serde(rename = "tls.keystore.type")]
    _keystore_type: String,
}

impl Default for Connection {
    fn default() -> Self {
        Self {
            url: "nats://localhost:4222".into(),
            timeout: 5000,
            reconnects: -1,
            reconnect_wait: 2000,
            user: String::new(),
            password: String::new(),
            token: String::new(),
            tls: false,
            truststore: String::new(),
            truststore_password: String::new(),
            _truststore_type: String::new(),
            keystore: String::new(),
            keystore_password: String::new(),
            _keystore_type: String::new(),
        }
    }
}

impl Connection {
    pub const KEYS: [&'static str; 14] = [
        "url",
        "connection.timeout.ms",
        "max.reconnects",
        "reconnect.wait.ms",
        "user",
        "password",
        "token",
        "tls.enabled",
        "tls.truststore.path",
        "tls.truststore.password",
        "tls.truststore.type",
        "tls.keystore.path",
        "tls.keystore.password",
        "tls.keystore.type",
    ];

    fn secured(&self, options: ConnectOptions) -> Result<ConnectOptions, KeystoreError> {
        if !self.tls {
            return Ok(options);
        }
        let read = |path: &str, password: &str| {
            let path = Some(path.trim()).filter(|path| !path.is_empty());
            path.map(|path| Keystore::read(path, password, password)).transpose()
        };
        let trust = read(&self.truststore, &self.truststore_password)?;
        let keys = read(&self.keystore, &self.keystore_password)?;
        let options = options.require_tls(true);
        if trust.is_none() && keys.is_none() {
            return Ok(options);
        }
        let trusted = trust.map(|trust| trust.trusted).unwrap_or_default();
        let store = Keystore { trusted, ..keys.unwrap_or_default() };
        Ok(options.tls_client_config(store.tls_or_system_roots()?))
    }

    pub async fn connect(self) -> Result<Context, Box<dyn std::error::Error + Send + Sync>> {
        let wait = Duration::from_millis(self.reconnect_wait);
        let servers = self.url.split(',').map(str::trim).collect::<Vec<_>>();
        let most = usize::try_from(self.reconnects).ok();
        let mut options = ConnectOptions::new()
            .connection_timeout(Duration::from_millis(self.timeout))
            .max_reconnects(most.map(|most| most.saturating_add(1).saturating_mul(servers.len())))
            .reconnect_delay_callback(move |tries| if tries > 1 { wait } else { Duration::ZERO });
        options = self.secured(options)?;
        if !self.user.is_empty() {
            options = options.user_and_password(self.user, self.password);
        }
        if !self.token.is_empty() {
            options = options.token(self.token);
        }
        let mut context = jetstream::new(options.connect(servers).await?);
        context.set_timeout(Duration::from_millis(self.timeout));
        Ok(context)
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "bucket.name")]
    bucket: String,
    #[serde(rename = "retry.enabled")]
    retry: bool,
    #[serde(rename = "retry.delay.ms")]
    delay: u64,
    #[serde(rename = "max.retries")]
    retries: i64,
}

impl Default for Settings {
    fn default() -> Self {
        Self { bucket: "debezium-offsets".into(), retry: true, delay: 1000, retries: 3 }
    }
}

impl Settings {
    pub const KEYS: [&'static str; 4] =
        ["bucket.name", "retry.enabled", "retry.delay.ms", "max.retries"];
}

pub struct Nats {
    context: Context,
    bucket: ObjectStore,
    name: Box<str>,
    retries: u32,
    delay: Duration,
}

struct Object {
    name: String,
    prefix: Vec<u8>,
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Nats(error.into())
}

async fn bucket(context: &Context, name: &str) -> Result<ObjectStore, Error> {
    if let Ok(bucket) = context.get_object_store(name).await {
        return Ok(bucket);
    }
    let config = Config { bucket: name.into(), ..Config::default() };
    context.create_object_store(config).await.map_err(failed)
}

impl From<&str> for Object {
    fn from(key: &str) -> Self {
        let name = BASE64_URL_SAFE_NO_PAD.encode(key);
        if name.len() <= LONGEST_NAME {
            return Self { name, prefix: Vec::new() };
        }
        let length = (key.len() as u32).to_be_bytes();
        Self {
            name: format!("long:{}", hex::encode(Sha256::digest(key))),
            prefix: [&length, key.as_bytes()].concat(),
        }
    }
}

impl Nats {
    pub async fn open(connection: Connection, settings: Settings) -> Result<Self, Error> {
        let context = connection.connect().await.map_err(Error::Nats)?;
        Ok(Self {
            bucket: bucket(&context, &settings.bucket).await?,
            context,
            name: settings.bucket.into(),
            retries: if settings.retry {
                settings.retries.try_into().unwrap_or(u32::MAX)
            } else {
                0
            },
            delay: Duration::from_millis(settings.delay),
        })
    }

    pub async fn load(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let Object { name, prefix } = key.into();
        for _ in 0..self.retries {
            if let Ok(loaded) = timeout(READ, self.get(&name, &prefix)).await {
                return loaded;
            }
            tracing::warn!("reading the offset from NATS took too long, trying again");
        }
        timeout(READ, self.get(&name, &prefix)).await.map_err(failed)?
    }

    async fn get(&self, name: &str, prefix: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut object = match self.bucket.get(name).await {
            Ok(object) if object.info().size > prefix.len() => object,
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == GetErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(failed(error)),
        };
        let mut value = Vec::with_capacity(object.info().size);
        object.read_to_end(&mut value).await?;
        Ok(Some(value.split_off(prefix.len())))
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        let Object { name, prefix } = key.into();
        for _ in 0..self.retries {
            let Err(error) = self.put(&name, &prefix, value).await else { return Ok(()) };
            tracing::warn!(%error, "cannot save the offset in NATS, trying again");
            sleep(self.delay).await;
            if let Ok(bucket) = bucket(&self.context, &self.name).await {
                self.bucket = bucket;
            }
        }
        self.put(&name, &prefix, value).await
    }

    async fn put(&self, name: &str, prefix: &[u8], value: &str) -> Result<(), Error> {
        self.bucket.put(name, &mut prefix.chain(value.as_bytes())).await.map_err(failed)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{LONGEST_NAME, Object};

    #[test]
    fn long_keys_are_stored_under_a_hash_with_the_key_in_front() {
        let short = Object::from(r#"["a",{"server":"b"}]"#);
        assert_eq!((&*short.name, &*short.prefix), ("WyJhIix7InNlcnZlciI6ImIifV0", &[][..]));
        let key = "k".repeat(LONGEST_NAME);
        let long = Object::from(&*key);
        assert!(long.name.starts_with("long:") && long.name.len() == 69);
        assert_eq!(long.prefix.split_at(4), (&[0, 0, 0, 255][..], key.as_bytes()));
    }
}
