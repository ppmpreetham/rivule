use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt::Write;

use base64::Engine;
use base64::prelude::BASE64_STANDARD as BASE64;
use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::ConfigMap as Map;
use kube::api::{ObjectMeta, Patch, PatchParams, PostParams};
use kube::{Api, Client};
use rivule_config::java_split;
use rivule_core::{JavaOrder, java_hash};
use serde::Deserialize;
use serde_json::{Value, json};

use super::Error;

#[derive(Debug, Deserialize)]
pub struct Settings {
    name: String,
}

pub struct ConfigMap {
    api: Api<Map>,
    name: String,
    data: BTreeMap<String, ByteString>,
}

fn failed(error: kube::Error) -> Error {
    Error::ConfigMap(Box::new(error))
}

fn buffer(bytes: usize) -> String {
    format!("java.nio.HeapByteBuffer[pos=0 lim={bytes} cap={bytes}]")
}

fn duplicate(
    key: impl std::fmt::Display,
    first: impl std::fmt::Display,
    second: impl std::fmt::Display,
) -> String {
    format!(
        "java.lang.IllegalStateException: Duplicate key {key} (attempted merging values {first} and {second})"
    )
}

fn index<'a>(parts: impl Iterator<Item = &'a str>, at: usize) -> Result<&'a str, String> {
    let mut count = 0;
    let mut found = None;
    for part in parts {
        if count == at {
            found = Some(part);
        }
        count += 1;
    }
    found.ok_or_else(|| {
        format!(
            "java.lang.ArrayIndexOutOfBoundsException: Index {at} out of bounds for length {count}"
        )
    })
}

fn parsed(stored: &str) -> Result<String, String> {
    let entries = index(java_split(stored, '.'), 1)?;
    let name = index(java_split(stored, '.'), 0)?;
    let mut fields: Vec<(&str, &str)> = Vec::new();
    for entry in java_split(entries, '_') {
        let (key, value) = (index(java_split(entry, '-'), 0)?, index(java_split(entry, '-'), 1)?);
        if let Some((_, first)) = fields.iter().find(|(seen, _)| *seen == key) {
            return Err(duplicate(key, first, value));
        }
        fields.push((key, value));
    }
    let mut order = JavaOrder::default();
    order.sort(16, fields.iter().map(|(key, _)| java_hash(key).unwrap_or_default()));
    let properties: serde_json::Map<String, Value> =
        order.order().map(|at| (fields[at].0.into(), fields[at].1.into())).collect();
    Ok(json!([name, properties]).to_string())
}

fn storable(key: &str) -> Result<String, Error> {
    let parts: Vec<Value> = serde_json::from_str(key)?;
    let mut out = String::new();
    for part in &parts {
        match part {
            Value::String(text) => {
                let _ = write!(out, "{text}.");
            }
            Value::Object(fields) => {
                for (at, (name, value)) in fields.iter().enumerate() {
                    let separator = if at == 0 { "" } else { "_" };
                    let _ = match value {
                        Value::String(text) => write!(out, "{separator}{name}-{text}"),
                        Value::Object(_) | Value::Array(_) => write!(out, "{separator}{name}-"),
                        value => write!(out, "{separator}{name}-{value}"),
                    };
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

fn loaded(
    name: &str,
    stored: BTreeMap<String, ByteString>,
) -> Result<BTreeMap<String, ByteString>, Error> {
    let mut data = BTreeMap::new();
    for (key, value) in stored {
        let key = parsed(&key).map_err(|cause| {
            Error::Failed(
                format!("Unable to load data from config map: {name}").into(),
                cause.into(),
            )
        })?;
        match data.entry(key) {
            Entry::Vacant(slot) => {
                slot.insert(value);
            }
            Entry::Occupied(slot) => {
                let cause = duplicate(
                    buffer(slot.key().len()),
                    buffer(slot.get().0.len()),
                    buffer(value.0.len()),
                );
                return Err(Error::Failed(
                    format!("Unable to load data from config map: {name}").into(),
                    cause.into(),
                ));
            }
        }
    }
    Ok(data)
}

impl ConfigMap {
    pub async fn open(settings: Settings) -> Result<Self, Error> {
        Self::start(Client::try_default().await.map_err(failed)?, settings).await
    }

    async fn start(client: Client, settings: Settings) -> Result<Self, Error> {
        let api = Api::<Map>::default_namespaced(client);
        tracing::info!(name = %settings.name, "Starting ConfigMapOffsetStore with config map");
        let found = if let Some(map) = api.get_opt(&settings.name).await.map_err(failed)? {
            map
        } else {
            let name = Some(settings.name.as_str().into());
            let map =
                Map { metadata: ObjectMeta { name, ..ObjectMeta::default() }, ..Map::default() };
            api.create(&PostParams::default(), &map).await.map_err(failed)?;
            api.get(&settings.name).await.map_err(failed)?
        };
        let data = loaded(&settings.name, found.binary_data.unwrap_or_default())?;
        Ok(Self { api, name: settings.name, data })
    }

    pub fn load(&self, key: &str) -> Option<Vec<u8>> {
        self.data.get(key).map(|value| value.0.as_slice().into())
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        self.data.insert(key.into(), ByteString(value.as_bytes().into()));
        let mut stored = BTreeMap::new();
        let edit = |cause: String| {
            Error::Failed(format!("Unable to edit config map: {}", self.name).into(), cause.into())
        };
        for (key, value) in &self.data {
            let name = storable(key).map_err(|_| {
                edit(format!("io.debezium.DebeziumException: Unable to format key {} to a format compatible with config map key", buffer(key.len())))
            })?;
            if let Some(first) = stored.insert(name, value) {
                let text = |value: &ByteString| BASE64.encode(&value.0);
                let name = storable(key).unwrap_or_default();
                return Err(edit(duplicate(name, text(first), text(value))));
            }
        }
        let patch = json!({ "binaryData": stored });
        let params = PatchParams::default();
        self.api.patch(&self.name, &params, &Patch::Merge(&patch)).await.map_err(failed)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kube::Client;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{ConfigMap, Settings, loaded, parsed, storable};

    #[tokio::test]
    async fn offsets_are_kept_in_a_config_map() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        let served = tokio::spawn(async move {
            let mut seen = Vec::new();
            for answer in [
                (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}"#,
                ),
                (201, r#"{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"offsets"}}"#),
                (
                    200,
                    r#"{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"offsets"},"binaryData":{"rivule.server-old":"MQ=="}}"#,
                ),
                (200, r#"{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"offsets"}}"#),
            ] {
                let (mut socket, _) = listener.accept().await.expect("a request");
                let mut request = vec![0; 8192];
                let read = socket.read(&mut request).await.expect("read");
                seen.push(String::from_utf8_lossy(&request[..read]).into_owned());
                let (status, body) = answer;
                let head = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(head.as_bytes()).await.expect("answered");
                socket.write_all(body.as_bytes()).await.expect("answered");
            }
            seen
        });
        let url = format!("http://{address}").parse().expect("a url");
        let client = Client::try_from(kube::Config::new(url)).expect("a client");
        let settings = Settings { name: "offsets".into() };
        let mut store = ConfigMap::start(client, settings).await.expect("started");
        assert_eq!(store.load(r#"["rivule",{"server":"old"}]"#), Some(b"1".to_vec()));
        store.save(r#"["rivule",{"server":"srv"}]"#, "2").await.expect("saved");
        assert_eq!(store.load(r#"["rivule",{"server":"srv"}]"#), Some(b"2".to_vec()));
        let seen = served.await.expect("served");
        assert!(seen[0].starts_with("GET /api/v1/namespaces/default/configmaps/offsets"));
        assert!(seen[1].starts_with("POST /api/v1/namespaces/default/configmaps"));
        assert!(seen[3].starts_with("PATCH /api/v1/namespaces/default/configmaps/offsets"));
        assert!(
            seen[3].contains(
                r#"{"binaryData":{"rivule.server-old":"MQ==","rivule.server-srv":"Mg=="}}"#
            )
        );
    }

    #[test]
    fn keys_are_written_like_debezium() {
        let key = storable(r#"["rivule",{"server":"srv","n":3}]"#).expect("a key");
        assert_eq!(key, "rivule.server-srv_n-3");
    }

    #[test]
    fn stored_keys_are_read_back_like_debezium() {
        let text = |stored| parsed(stored).unwrap_or_else(|error| error);
        assert_eq!(text("rivule.server-srv"), r#"["rivule",{"server":"srv"}]"#);
        assert_eq!(
            text("rivule.server-srv_database-db"),
            r#"["rivule",{"server":"srv","database":"db"}]"#
        );
        assert_eq!(text("e.b-1_a-2"), r#"["e",{"a":"2","b":"1"}]"#);
        assert_eq!(text("rivule.server-my-db.x"), r#"["rivule",{"server":"my"}]"#);
        assert_eq!(text("rivule.server--a"), r#"["rivule",{"server":""}]"#);
        assert_eq!(
            text("rivule"),
            "java.lang.ArrayIndexOutOfBoundsException: Index 1 out of bounds for length 1"
        );
        assert_eq!(
            text("rivule.server"),
            "java.lang.ArrayIndexOutOfBoundsException: Index 1 out of bounds for length 1"
        );
        assert_eq!(
            text("rivule.-"),
            "java.lang.ArrayIndexOutOfBoundsException: Index 0 out of bounds for length 0"
        );
        assert_eq!(
            text("rivule.a-1_a-2"),
            "java.lang.IllegalStateException: Duplicate key a (attempted merging values 1 and 2)"
        );
    }

    #[test]
    fn stored_keys_that_meet_fail_the_load() {
        let stored = [("e.server-my", "MQ=="), ("e.server-my-db", "Mg==")]
            .map(|(key, value)| (key.into(), k8s_openapi::ByteString(value.as_bytes().into())));
        let error = loaded("offsets", stored.into_iter().collect()).expect_err("refused");
        assert_eq!(error.to_string(), "Unable to load data from config map: offsets");
        let cause = std::error::Error::source(&error).expect("a cause").to_string();
        assert_eq!(
            cause,
            "java.lang.IllegalStateException: Duplicate key java.nio.HeapByteBuffer[pos=0 lim=21 cap=21] (attempted merging values \
             java.nio.HeapByteBuffer[pos=0 lim=4 cap=4] and java.nio.HeapByteBuffer[pos=0 lim=4 cap=4])"
        );
    }
}
