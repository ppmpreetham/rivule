use std::env::var;
use std::fmt::Write;
use std::time::Duration;

use encoding_rs::{Encoding, WINDOWS_1252};
use reqsign::google::default_signer;
use reqsign::{default_context, google::Credential};
use rivule_config::{Properties, flag};
use serde::{Deserialize, Serialize, Serializer};
use tokio::time::timeout;

use super::{Cloud, Encoded, ONCE, client};
use crate::batch::{Batch, Message};
use crate::error::Error;
use crate::retry::Retry;

const PREFIX: &str = "debezium.sink.pubsub.";
const MOST: usize = 1000;
const OVERHEAD: usize = 64;
const METADATA: &str = "http://metadata.google.internal";
const PROJECT_PATH: &str = "/computeMetadata/v1/project/project-id";
const FLAVOR: &str = "Metadata-Flavor";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "project.id")]
    project: Option<String>,
    #[serde(rename = "ordering.enabled", default = "default::enabled", deserialize_with = "flag")]
    ordered: bool,
    #[serde(rename = "ordering.key")]
    key: Option<String>,
    #[serde(rename = "null.key", default = "default::null")]
    null_key: String,
    #[serde(rename = "batch.element.count.threshold", default = "default::count")]
    count: usize,
    #[serde(rename = "batch.request.byte.threshold", default = "default::bytes")]
    bytes: usize,
    #[serde(rename = "retry.total.timeout.ms", default = "default::total")]
    total: u64,
    #[serde(rename = "retry.max.rpc.timeout.ms", default = "default::request")]
    request: u64,
    #[serde(rename = "retry.initial.delay.ms", default = "default::delay")]
    delay: u64,
    #[serde(rename = "retry.delay.multiplier", default = "default::multiplier")]
    multiplier: f64,
    #[serde(rename = "retry.max.delay.ms", default = "default::forever")]
    max_delay: u64,
    #[serde(rename = "wait.message.delivery.timeout.ms", default = "default::wait")]
    wait: u64,
    address: Option<String>,
    region: Option<String>,
    #[serde(rename = "batch.delay.threshold.ms")]
    _batch_delay: Option<String>,
    #[serde(rename = "flowcontrol.enabled")]
    _flow: Option<String>,
    #[serde(rename = "flowcontrol.max.outstanding.messages")]
    _flow_messages: Option<String>,
    #[serde(rename = "flowcontrol.max.outstanding.bytes")]
    _flow_bytes: Option<String>,
    #[serde(rename = "retry.initial.rpc.timeout.ms")]
    _first_request: Option<String>,
    #[serde(rename = "retry.rpc.timeout.multiplier")]
    _request_multiplier: Option<String>,
    #[serde(rename = "concurrency.threads")]
    _threads: Option<String>,
    #[serde(rename = "compression.threshold.bytes")]
    _compression: Option<String>,
    #[serde(rename = "channel.shutdown.timeout.ms")]
    _shutdown: Option<String>,
}

mod default {
    pub const fn enabled() -> bool {
        true
    }

    pub fn null() -> String {
        "default".into()
    }

    pub const fn count() -> usize {
        100
    }

    pub const fn bytes() -> usize {
        9_500_000
    }

    pub const fn total() -> u64 {
        60_000
    }

    pub const fn request() -> u64 {
        10_000
    }

    pub const fn delay() -> u64 {
        5
    }

    pub const fn multiplier() -> f64 {
        2.0
    }

    pub const fn forever() -> u64 {
        u32::MAX as u64
    }

    pub const fn wait() -> u64 {
        30_000
    }
}

#[derive(Serialize)]
struct Request<'a, M> {
    messages: &'a [M],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry<'a> {
    data: Encoded<'a>,
    attributes: Attributes<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ordering_key: Option<&'a str>,
}

struct Attributes<'a>(Message<'a>);

impl Serialize for Attributes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let text = |(name, value)| (name, str::from_utf8(value).unwrap_or_default());
        serializer.collect_map(self.0.unique_headers().map(text))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    AppEngine,
    Compute,
}

async fn default_project(metadata: &str) -> Option<String> {
    let from_env = |name| var(name).ok();
    if let Some(project) = from_env("GOOGLE_CLOUD_PROJECT").or_else(|| from_env("GCLOUD_PROJECT")) {
        return Some(project);
    }
    if let Some(project) = metadata_project(metadata, Asked::AppEngine).await {
        return Some(project);
    }
    let local = service_account_project().or_else(gcloud_project);
    if local.is_some() {
        return local;
    }
    let host = var("GCE_METADATA_HOST").ok().map(|host| format!("http://{host}"));
    metadata_project(host.as_deref().unwrap_or(metadata), Asked::Compute).await
}

async fn metadata_project(metadata: &str, asked: Asked) -> Option<String> {
    let wait = Duration::from_millis(if asked == Asked::AppEngine { 500 } else { 5000 });
    let client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(wait)
        .read_timeout(wait)
        .build()
        .ok()?;
    let answer = client
        .get(format!("{metadata}{PROJECT_PATH}"))
        .header(FLAVOR, "Google")
        .send()
        .await
        .ok()?;
    let flavored = answer.headers().get(FLAVOR).is_some_and(|flavor| flavor == "Google");
    let accepted = match asked {
        Asked::AppEngine => answer.status().is_success() && flavored,
        Asked::Compute => answer.status() == reqwest::StatusCode::OK,
    };
    if !accepted {
        return None;
    }
    if asked == Asked::AppEngine {
        let kind = answer.headers().get(reqwest::header::CONTENT_TYPE);
        let kind = kind.and_then(|kind| kind.to_str().ok()).map(str::to_owned);
        return decoded(kind.as_deref(), &answer.bytes().await.ok()?);
    }
    let text = answer.text().await.ok()?;
    match asked {
        Asked::AppEngine => Some(text),
        Asked::Compute => {
            let line = text.split(['\r', '\n']).next().unwrap_or_default();
            (!text.is_empty()).then(|| line.to_owned())
        }
    }
}

fn charset(part: &str) -> Option<&str> {
    let (name, value) = part.split_once('=')?;
    name.trim().eq_ignore_ascii_case("charset").then(|| value.trim().trim_matches('"'))
}

fn decoded(kind: Option<&str>, body: &[u8]) -> Option<String> {
    let mut parts = kind.unwrap_or_default().split(';');
    let essence = parts.next().unwrap_or_default().trim();
    let named = |name: &str| essence.eq_ignore_ascii_case(name);
    let charset = match parts.find_map(charset) {
        Some(charset) => charset,
        None if named("application/json") || named("text/csv") => "UTF-8",
        None => "ISO-8859-1",
    };
    let label = charset.to_ascii_lowercase();
    let one_byte = |high: fn(u8) -> char| body.iter().map(|&byte| high(byte)).collect();
    match &*label {
        "us-ascii" | "ascii" | "iso646-us" | "default" | "646" => {
            Some(one_byte(|byte| if byte.is_ascii() { char::from(byte) } else { '\u{fffd}' }))
        }
        "windows-1252" | "cp1252" => {
            Some(WINDOWS_1252.decode_without_bom_handling(body).0.into_owned())
        }
        _ => match Encoding::for_label(label.as_bytes())? {
            encoding if encoding == WINDOWS_1252 => Some(one_byte(char::from)),
            encoding => Some(encoding.decode_without_bom_handling(body).0.into_owned()),
        },
    }
}

fn service_account_project() -> Option<String> {
    let file = std::fs::read(var("GOOGLE_APPLICATION_CREDENTIALS").ok()?).ok()?;
    let key: serde_json::Value = serde_json::from_slice(&file).ok()?;
    key.get("project_id")?.as_str().map(ToOwned::to_owned)
}

fn gcloud_project() -> Option<String> {
    let home = var("CLOUDSDK_CONFIG").ok().map(std::path::PathBuf::from).or_else(|| {
        if cfg!(windows) {
            var("APPDATA").ok().map(|data| std::path::Path::new(&data).join("gcloud"))
        } else {
            var("HOME").ok().map(|home| std::path::Path::new(&home).join(".config/gcloud"))
        }
    })?;
    let active = std::fs::read_to_string(home.join("active_config"));
    let active = active.as_deref().map_or("default", |text| text.lines().next().unwrap_or(""));
    let config = std::fs::read_to_string(home.join(format!("configurations/config_{active}")))
        .or_else(|_| std::fs::read_to_string(home.join("properties")))
        .ok()?;
    let mut core = true;
    config.lines().map(str::trim).find_map(|line| {
        if line.starts_with('[') {
            core = line == "[core]";
            return None;
        }
        let (key, value) = line.split_once('=')?;
        (core && key.trim() == "project").then(|| value.trim().to_owned())
    })
}

pub struct PubSub {
    cloud: Cloud<Credential>,
    base: String,
    settings: Settings,
    url: String,
    body: Vec<u8>,
}

impl PubSub {
    pub async fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        let project = match &settings.project {
            Some(project) => project.as_str().into(),
            None => default_project(METADATA).await.ok_or(Error::NoProject)?,
        };
        let server = match (&settings.address, &settings.region) {
            (Some(address), _) => format!("http://{address}"),
            (None, Some(region)) => format!("https://{region}-pubsub.googleapis.com"),
            (None, None) => "https://pubsub.googleapis.com".into(),
        };
        let signer =
            settings.address.is_none().then(|| default_signer(default_context(), "pubsub"));
        let client = client(Duration::from_millis(settings.request))?;
        Ok(Self {
            cloud: Cloud { client, signer, sdk: ONCE },
            base: format!("{server}/v1/projects/{project}/topics/"),
            settings,
            url: String::new(),
            body: Vec::new(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let wait = Duration::from_millis(self.settings.wait);
        timeout(wait, self.publish(batch)).await.map_err(|_| Error::Timeout)?
    }

    async fn publish(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { cloud, base, settings, url, body } = self;
        let retry = Retry {
            attempts: u32::MAX,
            delay: Duration::from_millis(settings.delay),
            longest: Duration::from_millis(settings.max_delay),
            factor: settings.multiplier,
        };
        let total = Duration::from_millis(settings.total);
        let messages = batch.sorted(|topic| topic);
        let mut entries = Vec::with_capacity(settings.count.min(messages.len()));
        for messages in messages.chunk_by(|left, right| left.topic == right.topic) {
            url.clear();
            let _ = write!(url, "{base}{}:publish", messages[0].topic);
            let mut messages = messages.iter().peekable();
            while messages.peek().is_some() {
                let mut size = 0;
                entries.clear();
                while entries.len() < settings.count.clamp(1, MOST)
                    && let Some(message) = messages.next_if(|message| {
                        size += encoded_size(message);
                        entries.is_empty() || size <= settings.bytes
                    })
                {
                    entries.push(settings.entry(*message)?);
                }
                let send = async || {
                    body.clear();
                    serde_json::to_writer(&mut *body, &Request { messages: &entries })?;
                    cloud.post(url, &[("content-type", "application/json")], body).await
                };
                let sent = timeout(total, retry.run(send, is_temporary)).await;
                sent.map_err(|_| Error::Timeout)??;
            }
        }
        Ok(())
    }
}

impl Settings {
    fn entry<'a>(&'a self, message: Message<'a>) -> Result<Entry<'a>, Error> {
        let key = match &self.key {
            _ if !self.ordered => None,
            Some(key) => Some(key.as_str()),
            None => Some(message.key_text()?.unwrap_or(&self.null_key)),
        };
        let data = Encoded(message.value.unwrap_or_default());
        Ok(Entry { data, attributes: Attributes(message), ordering_key: key })
    }
}

fn encoded_size(message: &Message<'_>) -> usize {
    let headers = message.headers().map(|(name, value)| name.len() + 2 * value.len() + OVERHEAD);
    let key = message.key.map_or(0, |key| 2 * key.len());
    message.value.map_or(0, |value| value.len().div_ceil(3) * 4)
        + key
        + headers.sum::<usize>()
        + OVERHEAD
}

fn is_temporary(error: &Error) -> bool {
    match error {
        Error::Refused(status, _) => {
            status.is_server_error() || [408, 409, 429, 499].contains(&status.as_u16())
        }
        Error::Http(_) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Asked, PROJECT_PATH, decoded, metadata_project};

    #[test]
    fn the_first_metadata_answer_is_decoded_like_google_http_client() {
        let body = b"pr\xe9j\x80";
        assert_eq!(decoded(None, body).as_deref(), Some("pr\u{e9}j\u{80}"));
        assert_eq!(decoded(Some("application/text"), body).as_deref(), Some("pr\u{e9}j\u{80}"));
        let replaced = Some("pr\u{fffd}j\u{fffd}");
        assert_eq!(decoded(Some("application/json"), body).as_deref(), replaced);
        assert_eq!(decoded(Some("text/plain; charset=\"utf-8\""), body).as_deref(), replaced);
        assert_eq!(decoded(Some("text/plain;charset=US-ASCII"), body).as_deref(), replaced);
        let windows = Some("pr\u{e9}j\u{20ac}");
        assert_eq!(decoded(Some("text/plain; charset=windows-1252"), body).as_deref(), windows);
        assert_eq!(
            decoded(Some("application/json; charset=latin1"), body).as_deref(),
            Some("pr\u{e9}j\u{80}")
        );
        assert_eq!(decoded(Some("text/plain; charset=nonsense"), body), None);
    }

    async fn answer(reply: &'static str) -> Result<String, Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else { return };
            let mut request = [0; 1024];
            let read = stream.read(&mut request).await.unwrap_or_default();
            let request = String::from_utf8_lossy(&request[..read]).to_lowercase();
            let asked = request.starts_with(&format!("get {} ", PROJECT_PATH.to_lowercase()))
                && request.contains("metadata-flavor: google");
            let reply = if asked { reply } else { "HTTP/1.1 400 Bad\r\ncontent-length: 0\r\n\r\n" };
            let _ = stream.write_all(reply.as_bytes()).await;
        });
        Ok(format!("http://{address}"))
    }

    #[tokio::test]
    async fn metadata_answers_are_read_like_the_google_client() -> Result<(), Box<dyn StdError>> {
        let flavored =
            "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\ncontent-length: 8\r\n\r\nproj\nend";
        let plain = "HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\nproj\nend";
        let created = "HTTP/1.1 201 Created\r\ncontent-length: 4\r\n\r\nproj";
        let empty = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        let blank = "HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n\n";
        let cases = [
            (flavored, Asked::AppEngine, Some("proj\nend")),
            (plain, Asked::AppEngine, None),
            (flavored, Asked::Compute, Some("proj")),
            (plain, Asked::Compute, Some("proj")),
            (created, Asked::Compute, None),
            (empty, Asked::Compute, None),
            (blank, Asked::Compute, Some("")),
        ];
        for (reply, asked, expected) in cases {
            let found = metadata_project(&answer(reply).await?, asked).await;
            assert_eq!(found.as_deref(), expected, "{reply:?} {asked:?}");
        }
        assert_eq!(metadata_project("http://127.0.0.1:1", Asked::Compute).await, None);
        Ok(())
    }
}
