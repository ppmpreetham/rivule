use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use regex::Regex;
use reqwest::Client;
use rivule_core::{JavaOrder, java_hash};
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

#[derive(Debug)]
pub struct Token {
    endpoint: Box<str>,
    form: Secret,
    cached: tokio::sync::Mutex<Option<(Secret, Instant)>>,
}

static ACCESS_TOKEN: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(r#""access_token"[ \t\n\x0B\f\r]*:[ \t\n\x0B\f\r]*"([^"]+)""#).ok()
});
static EXPIRES_IN: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r#""expires_in"[ \t\n\x0B\f\r]*:[ \t\n\x0B\f\r]*([0-9]+)"#).ok());

const CHECK_PERIOD: Duration = Duration::from_secs(30);
const MARGIN: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(30);
const LIFETIME: Duration = Duration::from_secs(3600);

impl Token {
    #[must_use]
    pub fn new(endpoint: &str, id: &str, secret: &str, scope: Option<&str>) -> Self {
        let mut form = String::from("grant_type=client_credentials&client_id=");
        form.extend(form_urlencoded::byte_serialize(id.as_bytes()));
        form.push_str("&client_secret=");
        form.extend(form_urlencoded::byte_serialize(secret.as_bytes()));
        if let Some(scope) = scope.filter(|scope| !scope.is_empty()) {
            form.push_str("&scope=");
            form.extend(form_urlencoded::byte_serialize(scope.as_bytes()));
        }
        Self {
            endpoint: endpoint.into(),
            form: Secret(form.into()),
            cached: tokio::sync::Mutex::const_new(None),
        }
    }

    async fn bearer(&self, client: &Client) -> Result<Secret, Error> {
        let mut cached = self.cached.lock().await;
        if let Some((token, until)) = cached.as_ref()
            && Instant::now() + MARGIN < *until
        {
            return Ok(Secret::from(token.expose()));
        }
        let response = client
            .post(&*self.endpoint)
            .header("content-type", "application/x-www-form-urlencoded")
            .timeout(TIMEOUT)
            .body(self.form.expose().to_owned())
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        if status != reqwest::StatusCode::OK {
            return Err(Error::Token(
                format!("Token request failed with status {}: {body}", status.as_u16()).into(),
            ));
        }
        let found = |pattern: &Option<Regex>| {
            pattern
                .as_ref()
                .and_then(|pattern| pattern.captures(&body))
                .and_then(|found| found.get(1))
        };
        let token = found(&ACCESS_TOKEN).ok_or_else(|| {
            Error::Token(format!("No access_token found in token response: {body}").into())
        })?;
        let lifetime = if let Some(seconds) = found(&EXPIRES_IN) {
            Duration::from_secs(seconds.as_str().parse().map_err(|_| {
                Error::Token(format!("For input string: \"{}\"", seconds.as_str()).into())
            })?)
        } else {
            tracing::warn!("No expires_in in token response, defaulting to 1 hour expiry");
            LIFETIME
        };
        let until = Instant::now()
            .checked_add(lifetime)
            .ok_or_else(|| Error::Token("the token expiry is out of range".into()))?;
        *cached = Some((Secret::from(token.as_str()), until));
        drop(cached);
        Ok(Secret::from(token.as_str()))
    }
}

#[derive(Debug)]
pub enum Auth {
    Basic(Box<str>, Secret),
    Token(Box<Token>),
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
    pub auth: Option<Auth>,
    pub headers: Option<[Box<str>; 2]>,
    pub header_bytes: bool,
    pub known: Mutex<HashMap<Box<str>, Known>>,
}

#[derive(Debug)]
pub struct Known {
    id: u32,
    at: Instant,
    written: Option<Box<str>>,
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
    group_id: Option<String>,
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
    group: Option<String>,
    artifact: String,
    version: String,
}

const NULL_HASH: i32 = 43;

impl Reference {
    fn java_hash(&self) -> i32 {
        let parts =
            [Some(&*self.name), self.group.as_deref(), Some(&self.artifact), Some(&self.version)];
        parts.into_iter().fold(1, |hash, part| {
            let own = part.map_or(NULL_HASH, |part| java_hash(part).unwrap_or_default());
            hash.wrapping_mul(59).wrapping_add(own)
        })
    }
}

fn hashed<'k>(known: &'k [Reference], references: &[usize]) -> Vec<&'k Reference> {
    let listed: Vec<_> = references.iter().filter_map(|&at| known.get(at)).collect();
    let mut order = JavaOrder::default();
    order.sort(16, listed.iter().map(|reference| reference.java_hash()));
    order.order().map(|at| listed[at]).collect()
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
    pub fn keeps_header_bytes(&self) -> bool {
        self.apicurio.as_ref().is_some_and(|apicurio| apicurio.header_bytes)
    }

    pub const fn keep_header_bytes(&mut self) {
        if let Some(apicurio) = &mut self.apicurio {
            apicurio.header_bytes = true;
        }
    }

    pub fn drop_id_headers(&mut self) {
        if let Some(apicurio) = &mut self.apicurio {
            apicurio.headers = None;
        }
    }

    #[must_use]
    pub fn id_header(&self, role: Role) -> Option<&str> {
        let [key, value] = self.apicurio.as_ref()?.headers.as_ref()?;
        Some(match role {
            Role::Key => key,
            Role::Value => value,
        })
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, Error> {
        Ok(match self.apicurio.as_ref().and_then(|apicurio| apicurio.auth.as_ref()) {
            Some(Auth::Basic(user, password)) => request.basic_auth(user, Some(password.expose())),
            Some(Auth::Token(token)) => {
                request.bearer_auth(Box::pin(token.bearer(&self.client)).await?.expose())
            }
            None => request,
        })
    }

    pub async fn register(
        &self,
        topic: &str,
        role: Role,
        kind: &str,
        schema: &str,
    ) -> Result<u32, Error> {
        Ok(self.lookup(topic, role, kind, schema).await?.0)
    }

    pub async fn lookup(
        &self,
        topic: &str,
        role: Role,
        kind: &str,
        schema: &str,
    ) -> Result<(u32, Option<Box<str>>), Error> {
        if let Some(apicurio) = &self.apicurio {
            let artifact = match &apicurio.artifact {
                Some(artifact) => Cow::Borrowed(&**artifact),
                None => Cow::Owned(format!("{topic}-{}", role.suffix())),
            };
            let cached = if apicurio.latest() { &*artifact } else { schema };
            let fresh = |known: &Known| {
                (!apicurio.latest() || known.at.elapsed() <= CHECK_PERIOD)
                    .then(|| (known.id, known.written.as_deref().map(Box::from)))
            };
            let known =
                apicurio.known.lock().ok().and_then(|known| known.get(cached).and_then(fresh));
            if let Some(found) = known {
                return Ok(found);
            }
            let (id, written) = self.artifacts(apicurio, &artifact, kind, schema).await?;
            if let Ok(mut known) = apicurio.known.lock() {
                let copy = written.as_deref().map(Box::from);
                known.insert(cached.into(), Known { id, at: Instant::now(), written: copy });
            }
            return Ok((id, written));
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
        Ok((id, None))
    }

    async fn artifacts(
        &self,
        apicurio: &Apicurio,
        artifact: &str,
        kind: &str,
        schema: &str,
    ) -> Result<(u32, Option<Box<str>>), Error> {
        if kind != "AVRO" {
            let version = self.artifact(apicurio, artifact, kind, schema, (&[], &[])).await?;
            return Ok((version.content_id, None));
        }
        if apicurio.latest() {
            let version = self.artifact(apicurio, artifact, kind, schema, (&[], &[])).await?;
            let url = format!("{}/ids/globalIds/{}", self.url, version.global_id);
            let content = self.send(self.client.get(url)).await?.send().await?;
            let text = content.error_for_status()?.text().await?;
            return Ok((version.id(apicurio), Some(text.into())));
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
        Ok((version.await?.id(apicurio), None))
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
                    let group = version.group_id;
                    let version = version.number.ok_or(Error::Apicurio("version"))?;
                    references.push(known.len());
                    known.push(Reference { name: full.as_str().into(), group, artifact, version });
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
            let references = hashed(known, references).into_iter().map(|reference| {
                let group = reference.group.as_deref().map(|group| ("groupId", group));
                let entries = [("artifactId", &*reference.artifact)]
                    .into_iter()
                    .chain(group)
                    .chain([("name", &*reference.name), ("version", &*reference.version)]);
                Value::Object(entries.map(|(key, value)| (key.into(), value.into())).collect())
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
                .await?
                .header("content-type", "application/json")
                .body(body.to_string());
            created.send().await?.error_for_status()?.json::<Created>().await?.version
        } else if apicurio.find_latest {
            let latest = self.send(self.client.get(format!(
                "{url}/groups/{}/artifacts/{}/versions/branch=latest",
                utf8_percent_encode(group, SEGMENT),
                utf8_percent_encode(artifact, SEGMENT)
            )));
            latest.await?.send().await?.error_for_status()?.json::<Version>().await?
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
            let search =
                search.await?.header("content-type", "application/json").body(schema.to_owned());
            let found = search.send().await?.error_for_status()?.json::<Found>().await?;
            found.versions.into_iter().next().ok_or_else(|| Error::NoArtifact(artifact.into()))?
        };
        Ok(version)
    }
}

impl Apicurio {
    const fn latest(&self) -> bool {
        self.find_latest && !self.auto_register
    }
}

impl Version {
    const fn id(&self, apicurio: &Apicurio) -> u32 {
        if apicurio.global_id { self.global_id } else { self.content_id }
    }
}

#[cfg(test)]
pub mod tests {
    use std::error::Error as StdError;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::thread;

    use super::{Apicurio, Auth, Reference, Registry, Role, Token, hashed};

    pub fn serve(listener: &TcpListener, replies: &[&str]) -> Result<Vec<String>, std::io::Error> {
        let mut seen = Vec::new();
        for reply in replies {
            let (stream, _) = listener.accept()?;
            let mut reader = BufReader::new(stream);
            let mut head = String::new();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line)?;
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap_or_default();
                }
                if line == "\r\n" {
                    break;
                }
                head.push_str(&line);
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body)?;
            head.push_str(&String::from_utf8_lossy(&body));
            seen.push(head);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            );
            reader.get_mut().write_all(response.as_bytes())?;
        }
        Ok(seen)
    }

    #[test]
    fn references_follow_the_order_of_a_java_hash_set() {
        let known: Vec<_> = (0..14)
            .map(|at| Reference {
                name: format!("io.x.Type{at}"),
                group: Some("default".into()),
                artifact: format!("io.x.Type{at}"),
                version: "1".into(),
            })
            .collect();
        let listed: Vec<_> = (0..14).collect();
        let names = hashed(&known, &listed).into_iter().map(|of| &of.name[9..]);
        let expected = "9,3,2,4,5,8,7,6,12,1,0,10,13,11".split(',');
        assert!(names.eq(expected));
    }

    #[tokio::test]
    async fn client_credentials_fetch_one_token_for_many_requests() -> Result<(), Box<dyn StdError>>
    {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}", listener.local_addr()?);
        let version = r#"{"globalId":7,"contentId":3}"#;
        let text = r#""string""#;
        let replies =
            [r#"{"access_token" : "t1","expires_in":"300"}"#, version, text, version, text];
        let server = thread::spawn(move || serve(&listener, &replies));
        let token = Token::new(&format!("{url}/token"), "my id", "s&p", Some("a b"));
        let apicurio = Apicurio {
            find_latest: true,
            auth: Some(Auth::Token(Box::new(token))),
            ..Apicurio::default()
        };
        let registry = Registry::apicurio(&url, apicurio);
        let (id, written) = registry.lookup("t", Role::Value, "AVRO", r#""long""#).await?;
        assert_eq!((id, written.as_deref()), (3, Some(text)));
        let (id, written) = registry.lookup("t", Role::Value, "AVRO", r#""int""#).await?;
        assert_eq!((id, written.as_deref()), (3, Some(text)));
        assert_eq!(registry.register("u", Role::Value, "AVRO", r#""string""#).await?, 3);
        let seen = server.join().map_err(|_| "server panicked")??;
        assert!(seen[0].starts_with("POST /token "), "{}", seen[0]);
        assert!(
            seen[0].ends_with(
                "grant_type=client_credentials&client_id=my+id&client_secret=s%26p&scope=a+b"
            ),
            "{}",
            seen[0]
        );
        assert!(seen[1].starts_with("GET /groups/default/artifacts/t-value/versions/"));
        assert!(seen[2].starts_with("GET /ids/globalIds/7 "), "{}", seen[2]);
        for request in &seen[1..] {
            assert!(request.contains("authorization: Bearer t1"), "{request}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn token_responses_are_read_like_java() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}", listener.local_addr()?);
        let replies = [r#"{"access_token":""}"#];
        let server = thread::spawn(move || serve(&listener, &replies));
        let token = Token::new(&format!("{url}/token"), "i", "s", Some(""));
        let apicurio = Apicurio {
            find_latest: true,
            auth: Some(Auth::Token(Box::new(token))),
            ..Apicurio::default()
        };
        let registry = Registry::apicurio(&url, apicurio);
        let failed = registry.register("t", Role::Value, "AVRO", r#""string""#).await;
        let message = failed.err().map(|error| error.to_string());
        let expected = r#"No access_token found in token response: {"access_token":""}"#;
        assert_eq!(message.as_deref(), Some(expected));
        let seen = server.join().map_err(|_| "server panicked")??;
        assert!(seen[0].ends_with("client_id=i&client_secret=s"), "{}", seen[0]);
        Ok(())
    }
}
