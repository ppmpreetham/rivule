use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Mutex;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};

use super::Error;

const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Key,
    Value,
}

impl Role {
    #[must_use]
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Value => "value",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IfExists {
    Fail,
    CreateVersion,
    #[default]
    FindOrCreateVersion,
}

impl IfExists {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "FAIL",
            Self::CreateVersion => "CREATE_VERSION",
            Self::FindOrCreateVersion => "FIND_OR_CREATE_VERSION",
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(transparent)]
pub struct Secret(Box<str>);

impl Secret {
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<&str> for Secret {
    fn from(text: &str) -> Self {
        Self(text.into())
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("********")
    }
}

#[derive(Debug, Default)]
pub struct Apicurio {
    pub group: Option<Box<str>>,
    pub artifact: Option<Box<str>>,
    pub auto_register: bool,
    pub if_exists: IfExists,
    pub find_latest: bool,
    pub canonical: bool,
    pub global_id: bool,
    pub auth: Option<(Box<str>, Option<Secret>)>,
    pub headers: Option<[Box<str>; 2]>,
    pub known: Mutex<HashMap<Box<str>, u32>>,
}

#[derive(Debug)]
pub struct Registry {
    client: Client,
    url: Box<str>,
    apicurio: Option<Apicurio>,
}

#[derive(Debug, Deserialize)]
struct Registered {
    id: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Version {
    global_id: u32,
    content_id: u32,
    #[serde(default)]
    artifact_id: Option<String>,
    #[serde(default, rename = "version")]
    number: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Field,
    Member,
    Item,
}

const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

struct Reference {
    name: String,
    artifact: String,
    version: String,
}

fn merge(list: &mut Vec<usize>, found: Vec<usize>) {
    for at in found {
        if !list.contains(&at) {
            list.push(at);
        }
    }
}

#[derive(Debug, Deserialize)]
struct Created {
    version: Version,
}

#[derive(Debug, Deserialize)]
struct Found {
    #[serde(default)]
    versions: Vec<Version>,
}

impl Registry {
    pub fn new(url: &str) -> Self {
        Self { client: Client::new(), url: url.trim_end_matches('/').into(), apicurio: None }
    }

    pub fn apicurio(url: &str, apicurio: Apicurio) -> Self {
        Self { apicurio: Some(apicurio), ..Self::new(url) }
    }

    #[must_use]
    pub fn id_header(&self, role: Role) -> Option<&str> {
        let [key, value] = self.apicurio.as_ref()?.headers.as_ref()?;
        Some(match role {
            Role::Key => key,
            Role::Value => value,
        })
    }

    fn send(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match self.apicurio.as_ref().and_then(|apicurio| apicurio.auth.as_ref()) {
            Some((user, password)) => {
                request.basic_auth(user, password.as_ref().map(Secret::expose))
            }
            None => request,
        }
    }

    pub async fn register(
        &self,
        topic: &str,
        role: Role,
        kind: &str,
        schema: &str,
    ) -> Result<u32, Error> {
        if let Some(apicurio) = &self.apicurio {
            let known = apicurio.known.lock().ok().and_then(|known| known.get(schema).copied());
            if let Some(id) = known {
                return Ok(id);
            }
            let artifact = match &apicurio.artifact {
                Some(artifact) => Cow::Borrowed(&**artifact),
                None => Cow::Owned(format!("{topic}-{}", role.suffix())),
            };
            let id = self.artifacts(apicurio, &artifact, kind, schema).await?;
            if let Ok(mut known) = apicurio.known.lock() {
                known.insert(schema.into(), id);
            }
            return Ok(id);
        }
        let Registered { id } = self
            .client
            .post(format!("{}/subjects/{topic}-{}/versions", self.url, role.suffix()))
            .header("content-type", CONTENT_TYPE)
            .body(json!({ "schemaType": kind, "schema": schema }).to_string())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(id)
    }

    async fn artifacts(
        &self,
        apicurio: &Apicurio,
        artifact: &str,
        kind: &str,
        schema: &str,
    ) -> Result<u32, Error> {
        if kind != "AVRO" {
            let version = self.artifact(apicurio, artifact, kind, schema, (&[], &[])).await?;
            return Ok(version.content_id);
        }
        if apicurio.find_latest && !apicurio.auto_register {
            return Ok(self
                .artifact(apicurio, artifact, kind, schema, (&[], &[]))
                .await?
                .id(apicurio));
        }
        let mut root: Value = serde_json::from_str(schema)?;
        let namespace =
            root.get("namespace").and_then(Value::as_str).unwrap_or_default().to_owned();
        let (mut references, mut known) = (Vec::new(), Vec::new());
        if let Value::Object(object) = &mut root {
            for kind in object.get_mut("fields").and_then(Value::as_array_mut).into_iter().flatten()
            {
                if let Some(kind) = kind.get_mut("type") {
                    let found = self.split(apicurio, kind, &namespace, Place::Field, &mut known);
                    merge(&mut references, Box::pin(found).await?);
                }
            }
        }
        let text = root.to_string();
        let version = self.artifact(apicurio, artifact, kind, &text, (&known, &references));
        Ok(version.await?.id(apicurio))
    }

    async fn split(
        &self,
        apicurio: &Apicurio,
        node: &mut Value,
        namespace: &str,
        place: Place,
        known: &mut Vec<Reference>,
    ) -> Result<Vec<usize>, Error> {
        let mut references = Vec::new();
        match node {
            Value::String(name) => {
                let full = if name.contains('.') || namespace.is_empty() {
                    Cow::Borrowed(name.as_str())
                } else {
                    Cow::Owned(format!("{namespace}.{name}"))
                };
                references.extend(known.iter().position(|reference| reference.name == *full));
            }
            Value::Array(members) if place == Place::Field => {
                for member in members {
                    let found = self.split(apicurio, member, namespace, Place::Member, known);
                    merge(&mut references, Box::pin(found).await?);
                }
            }
            Value::Object(object)
                if object.get("type").and_then(Value::as_str) == Some("record") =>
            {
                let own =
                    object.get("namespace").and_then(Value::as_str).unwrap_or(namespace).to_owned();
                let name =
                    object.get("name").and_then(Value::as_str).unwrap_or_default().to_owned();
                let mut nested = Vec::new();
                for field in
                    object.get_mut("fields").and_then(Value::as_array_mut).into_iter().flatten()
                {
                    if let Some(kind) = field.get_mut("type") {
                        let found = self.split(apicurio, kind, &own, Place::Field, known);
                        merge(&mut nested, Box::pin(found).await?);
                    }
                }
                let full = if own.is_empty() {
                    String::from(name.as_str())
                } else {
                    format!("{own}.{name}")
                };
                if apicurio.auto_register {
                    let text = node.to_string();
                    let version = self.artifact(apicurio, &full, "AVRO", &text, (known, &nested));
                    let version = version.await?;
                    let artifact = version.artifact_id.ok_or(Error::Apicurio("artifactId"))?;
                    let version = version.number.ok_or(Error::Apicurio("version"))?;
                    references.push(known.len());
                    known.push(Reference { name: full.as_str().into(), artifact, version });
                }
                *node = Value::String(if own == namespace { name } else { full });
            }
            Value::Object(object) if place != Place::Item => {
                for key in ["items", "values"] {
                    if let Some(inner) = object.get_mut(key) {
                        let found = self.split(apicurio, inner, namespace, Place::Item, known);
                        merge(&mut references, Box::pin(found).await?);
                    }
                }
            }
            _ => {}
        }
        Ok(references)
    }

    async fn artifact(
        &self,
        apicurio: &Apicurio,
        artifact: &str,
        kind: &str,
        schema: &str,
        (known, references): (&[Reference], &[usize]),
    ) -> Result<Version, Error> {
        let group = apicurio.group.as_deref().unwrap_or("default");
        let url = &self.url;
        let version = if apicurio.auto_register {
            let listed = !references.is_empty();
            let references = references.iter().filter_map(|&at| known.get(at)).map(|reference| {
                json!({
                    "artifactId": reference.artifact,
                    "groupId": group,
                    "name": reference.name,
                    "version": reference.version,
                })
            });
            let mut content = json!({ "content": schema, "contentType": "application/json" });
            if listed {
                content["references"] = Value::Array(references.collect());
            }
            let body = json!({ "artifactId": artifact, "artifactType": kind, "firstVersion": { "content": content } });
            let created = self
                .send(self.client.post(format!(
                    "{url}/groups/{}/artifacts?canonical={}&ifExists={}",
                    utf8_percent_encode(group, SEGMENT),
                    apicurio.canonical,
                    apicurio.if_exists.as_str()
                )))
                .header("content-type", "application/json")
                .body(body.to_string());
            created.send().await?.error_for_status()?.json::<Created>().await?.version
        } else if apicurio.find_latest {
            let latest = self.send(self.client.get(format!(
                "{url}/groups/{}/artifacts/{}/versions/branch=latest",
                utf8_percent_encode(group, SEGMENT),
                utf8_percent_encode(artifact, SEGMENT)
            )));
            latest.send().await?.error_for_status()?.json::<Version>().await?
        } else {
            let canonical = if apicurio.canonical { "true" } else { "false" };
            let query = [
                ("artifactId", artifact),
                ("artifactType", kind),
                ("canonical", canonical),
                ("groupId", group),
                ("limit", "100"),
                ("order", "desc"),
                ("orderby", "globalId"),
            ];
            let query =
                form_urlencoded::Serializer::new(String::new()).extend_pairs(query).finish();
            let search = self.send(self.client.post(format!("{url}/search/versions?{query}")));
            let search = search.header("content-type", "application/json").body(schema.to_owned());
            let found = search.send().await?.error_for_status()?.json::<Found>().await?;
            found.versions.into_iter().next().ok_or_else(|| Error::NoArtifact(artifact.into()))?
        };
        Ok(version)
    }
}

impl Version {
    const fn id(&self, apicurio: &Apicurio) -> u32 {
        if apicurio.global_id { self.global_id } else { self.content_id }
    }
}
