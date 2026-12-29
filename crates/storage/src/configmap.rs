use std::collections::BTreeMap;
use std::fmt::Write;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::ConfigMap as Map;
use kube::api::{ObjectMeta, Patch, PatchParams, PostParams};
use kube::{Api, Client};
use serde::Deserialize;
use serde_json::{Value, json};

use super::Error;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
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
        Ok(Self { api, name: settings.name, data: found.binary_data.unwrap_or_default() })
    }

    pub fn load(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.data.get(&storable(key)?).map(|value| value.0.as_slice().into()))
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        self.data.insert(storable(key)?, ByteString(value.as_bytes().into()));
        let patch = json!({ "binaryData": &self.data });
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

    use super::{ConfigMap, Settings, storable};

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
        assert_eq!(
            store.load(r#"["rivule",{"server":"old"}]"#).expect("loaded"),
            Some(b"1".to_vec())
        );
        store.save(r#"["rivule",{"server":"srv"}]"#, "2").await.expect("saved");
        assert_eq!(
            store.load(r#"["rivule",{"server":"srv"}]"#).expect("loaded"),
            Some(b"2".to_vec())
        );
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
}
