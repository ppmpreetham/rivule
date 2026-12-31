use std::collections::HashMap;
use std::time::Duration;

use async_nats::jetstream::context::Context;
use async_nats::jetstream::object_store::{Config, ObjectStore};
use async_nats::{ClientError, ConnectOptions, Event, jetstream};
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use base64::{Engine, alphabet};
use futures_util::StreamExt;
use futures_util::future::ready;
use rivule_client::{Keystore, KeystoreError};
use rivule_config::flag;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

use super::Error;

const LONGEST_NAME: usize = 255;
const LONG: &str = "long:";
const WARM_UP: &str = "__dbz_os_warmup__";
const URL_SAFE_LENIENT: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

#[derive(Debug, Deserialize)]
#[serde(default)]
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

    pub async fn connect(
        &self,
    ) -> Result<(Context, watch::Receiver<bool>), Box<dyn std::error::Error + Send + Sync>> {
        let wait = Duration::from_millis(self.reconnect_wait);
        let servers = self.url.split(',').map(str::trim).collect::<Vec<_>>();
        let most = usize::try_from(self.reconnects).ok();
        let mut options = ConnectOptions::new()
            .connection_timeout(Duration::from_millis(self.timeout))
            .max_reconnects(most.map(|most| most.saturating_add(1).saturating_mul(servers.len())))
            .reconnect_delay_callback(move |tries| if tries > 1 { wait } else { Duration::ZERO });
        let (gave_up, closed) = watch::channel(false);
        options = options.event_callback(move |event| {
            if matches!(event, Event::ClientError(ClientError::MaxReconnects)) {
                gave_up.send_replace(true);
            }
            ready(())
        });
        options = self.secured(options)?;
        if !self.user.is_empty() {
            options =
                options.user_and_password(self.user.as_str().into(), self.password.as_str().into());
        }
        if !self.token.is_empty() {
            options = options.token(self.token.as_str().into());
        }
        let mut context = jetstream::new(options.connect(servers).await?);
        context.set_timeout(Duration::from_millis(self.timeout));
        Ok((context, closed))
    }
}

#[derive(Debug, Deserialize)]
#[serde(default)]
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

pub struct Nats {
    connection: Connection,
    context: Context,
    closed: watch::Receiver<bool>,
    bucket: ObjectStore,
    name: Box<str>,
    retries: u32,
    delay: Duration,
    offsets: HashMap<Box<str>, Box<[u8]>>,
}

struct Object {
    name: String,
    prefix: Vec<u8>,
}

async fn read_chunks(
    mut object: impl AsyncRead + Unpin,
    wait: Duration,
    payload: &mut Vec<u8>,
) -> Result<(), Error> {
    while timeout(wait, object.read_buf(payload)).await.map_err(failed)?.map_err(Error::Io)? > 0 {}
    Ok(())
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
            name: format!("{LONG}{}", hex::encode(Sha256::digest(key))),
            prefix: [&length, key.as_bytes()].concat(),
        }
    }
}

fn entry(name: &str, payload: &[u8]) -> Option<(Box<str>, Box<[u8]>)> {
    let (key, value) = match name.strip_prefix(LONG) {
        Some(_) => {
            let (length, rest) = payload.split_first_chunk::<4>()?;
            rest.split_at_checked(usize::try_from(u32::from_be_bytes(*length)).ok()?)?
        }
        None => (&*URL_SAFE_LENIENT.decode(name).ok()?, payload),
    };
    Some((str::from_utf8(key).ok()?.into(), value.into()))
}

impl Nats {
    pub async fn open(connection: Connection, settings: Settings) -> Result<Self, Error> {
        let (context, closed) = connection.connect().await.map_err(Error::Nats)?;
        let mut store = Self {
            bucket: bucket(&context, &settings.bucket).await?,
            connection,
            context,
            closed,
            name: settings.bucket.into(),
            retries: if settings.retry {
                settings.retries.try_into().unwrap_or(u32::MAX)
            } else {
                0
            },
            delay: Duration::from_millis(settings.delay),
            offsets: HashMap::new(),
        };
        store.read_all().await?;
        Ok(store)
    }

    async fn read_all(&mut self) -> Result<(), Error> {
        let listing = |error: Box<dyn std::error::Error + Send + Sync>| {
            let text =
                format!("Failed to list objects in NATS Object Store bucket '{}'", self.name);
            Error::Failed(text.into(), error)
        };
        let mut objects = self.bucket.list().await.map_err(|error| listing(error.into()))?;
        let (mut payload, wait) = (Vec::new(), Duration::from_millis(self.connection.timeout));
        while let Some(info) =
            timeout(wait, objects.next()).await.map_err(|error| listing(error.into()))?
        {
            let info = info.map_err(|error| listing(error.into()))?;
            if info.name == WARM_UP {
                continue;
            }
            let reading = |error: Error| {
                let text = format!(
                    "Failed to read offset object '{}' from NATS Object Store bucket '{}'",
                    info.name, self.name
                );
                Error::Failed(text.into(), error.into())
            };
            payload.clear();
            let read = async {
                let object = timeout(wait, self.bucket.get(&info.name)).await.map_err(failed)?;
                read_chunks(object.map_err(failed)?, wait, &mut payload).await
            };
            read.await.map_err(reading)?;
            let (key, value) = entry(&info.name, &payload)
                .ok_or_else(|| reading(failed("the object is not a stored offset")))?;
            if value.is_empty() {
                self.offsets.remove(&key);
            } else {
                self.offsets.insert(key, value);
            }
        }
        tracing::info!("Loaded {} offsets from NATS Object Store", self.offsets.len());
        Ok(())
    }

    #[must_use]
    pub fn load(&self, key: &str) -> Option<Vec<u8>> {
        self.offsets.get(key).map(|value| value.to_vec())
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        if value.is_empty() {
            self.offsets.remove(key);
        } else {
            self.offsets.insert(key.into(), value.as_bytes().into());
        }
        let Object { name, prefix } = key.into();
        let mut left = self.retries;
        loop {
            let Err(error) = self.put(&name, &prefix, value).await else { return Ok(()) };
            if left == 0 {
                tracing::error!(%error, "Failed to save offsets to NATS Object Store");
                return Err(Error::Failed("Failed to save offsets".into(), error.into()));
            }
            left -= 1;
            tracing::warn!(%error, "cannot save the offset in NATS, trying again");
            if let Err(error) = self.reopen().await {
                tracing::debug!(%error, "the NATS offset bucket was not opened again");
            }
            sleep(self.delay).await;
        }
    }

    async fn reopen(&mut self) -> Result<(), Error> {
        if *self.closed.borrow() {
            (self.context, self.closed) = self.connection.connect().await.map_err(Error::Nats)?;
        }
        self.bucket = bucket(&self.context, &self.name).await?;
        Ok(())
    }

    async fn put(&self, name: &str, prefix: &[u8], value: &str) -> Result<(), Error> {
        self.bucket.put(name, &mut prefix.chain(value.as_bytes())).await.map_err(failed)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncWriteExt, duplex};
    use tokio::time::sleep;

    use rivule_config::Properties;

    use super::{Connection, LONGEST_NAME, Object, Settings, entry, read_chunks};

    #[test]
    fn connection_and_store_options_share_the_prefix_and_unknown_keys_are_ignored_like_java() {
        let text = "x.url=nats://h:1\nx.bucket.name=b\nx.no.such.key=1\nx.max.retries=2";
        let properties = Properties::parse(text).expect("properties");
        let connection: Connection =
            properties.section_within("x.", &Connection::KEYS).expect("connection");
        let settings: Settings = properties.lenient("x.", &Connection::KEYS).expect("settings");
        assert_eq!(connection.url, "nats://h:1");
        assert_eq!((settings.bucket.as_str(), settings.retries), ("b", 2));
        assert!(properties.lenient::<Settings>("x.", &[]).is_ok());
        let bad = Properties::parse("x.max.retries=many").expect("properties");
        assert!(bad.lenient::<Settings>("x.", &Connection::KEYS).is_err());
    }

    #[tokio::test]
    async fn each_chunk_has_its_own_wait() {
        let wait = Duration::from_millis(300);
        let slow = async |pause| {
            let (mut writer, reader) = duplex(16);
            tokio::spawn(async move {
                for chunk in [b"abc", b"def", b"ghi"] {
                    sleep(pause).await;
                    let _ = writer.write_all(chunk).await;
                }
            });
            let mut payload = Vec::new();
            read_chunks(reader, wait, &mut payload).await.map(|()| payload)
        };
        assert_eq!(slow(Duration::from_millis(150)).await.ok().as_deref(), Some(&b"abcdefghi"[..]));
        assert!(slow(Duration::from_millis(600)).await.is_err());
    }

    #[test]
    fn stored_objects_are_read_back_like_java() {
        let short = Object::from(r#"["a"]"#);
        let found = |name: &str, payload: &[u8]| {
            entry(name, payload).map(|(key, value)| (key.into_string(), value.into_vec()))
        };
        assert_eq!(found(&short.name, b"{}"), Some((r#"["a"]"#.into(), b"{}".to_vec())));
        assert_eq!(found("WyJhIl0=", b"1"), Some((r#"["a"]"#.into(), b"1".to_vec())));
        assert_eq!(
            found("long:ab", b"\0\0\0\x03keyvalue"),
            Some(("key".into(), b"value".to_vec()))
        );
        assert_eq!(found("long:ab", b"\0\0\0\x09key"), None);
        assert_eq!(found("long:ab", b"\0\0"), None);
        assert_eq!(found("not base64!", b"1"), None);
    }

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
