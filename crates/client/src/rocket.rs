use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::{Display, Formatter, Result as Formatted, Write};
use std::time::Duration;

use std::io::Write as _;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use flate2::Compression;
use flate2::write::ZlibEncoder;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;
use sha1::Sha1;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
use tokio::net::TcpStream;
use tokio::time::timeout;

const VERSION: i32 = 455;
const COMPRESS_OVER: usize = 4096;
const ZLIB: i64 = 1 | 3 << 8;
const SIGNATURE: usize = 28;

#[derive(Debug, thiserror::Error)]
pub enum RocketError {
    #[error("cannot talk to RocketMQ")]
    Io(#[from] std::io::Error),
    #[error("RocketMQ sent a frame that is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error("the RocketMQ secret key cannot sign requests")]
    Secret,
    #[error("RocketMQ answered {0}: {1}")]
    Refused(i32, Box<str>),
    #[error("no RocketMQ name server is set")]
    NoServer,
    #[error("RocketMQ did not answer in time")]
    TimedOut,
}

pub const ROUTE: i32 = 105;
const NO_TOPIC: i32 = 17;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    pub broker_datas: Vec<Broker>,
    pub queue_datas: Vec<Queues>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Broker {
    pub broker_name: String,
    pub broker_addrs: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Queues {
    pub broker_name: String,
    #[serde(default)]
    pub read_queue_nums: usize,
    pub write_queue_nums: usize,
    pub perm: u32,
}

impl Route {
    #[must_use]
    pub fn master(&self, broker: &str) -> Option<&str> {
        let found = self.broker_datas.iter().find(|data| data.broker_name == broker)?;
        found.broker_addrs.get("0").map(String::as_str)
    }
}

pub async fn route(
    servers: &str,
    login: Option<Login<'_>>,
    topic: &str,
    limit: Duration,
) -> Result<Option<Route>, RocketError> {
    let find = async |server: &str| {
        let mut link = Link::open(server).await?;
        let fields =
            [("acceptStandardJsonOnly", Value::Text("true")), ("topic", Value::Text(topic))];
        match link.call(login, ROUTE, &fields, &[]).await? {
            (Answer { code: 0, .. }, body) => Ok(Some(serde_json::from_slice(body)?)),
            (Answer { code: NO_TOPIC, .. }, _) => Ok(None),
            (answer, _) => Err(answer.refused()),
        }
    };
    let mut failure = RocketError::NoServer;
    for server in servers.split(';').map(str::trim) {
        match timeout(limit, find(server)).await.unwrap_or(Err(RocketError::TimedOut)) {
            Err(error) => failure = error,
            route => return route,
        }
    }
    Err(failure)
}

#[derive(Clone, Copy)]
pub enum Value<'a> {
    Text(&'a str),
    Number(i64),
}

impl Display for Value<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        match self {
            Self::Text(text) => f.write_str(text),
            Self::Number(number) => write!(f, "{number}"),
        }
    }
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

pub type Field<'a> = (&'static str, Value<'a>);

#[derive(Clone, Copy)]
pub struct Login<'a> {
    pub access_key: &'a str,
    pub secret_key: &'a str,
}

struct Fields<'a> {
    login: Option<[Field<'a>; 2]>,
    own: &'a [Field<'a>],
}

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.login.iter().flatten().chain(self.own).copied())
    }
}

struct Signer(Hmac<Sha1>);

impl Write for Signer {
    fn write_str(&mut self, text: &str) -> Formatted {
        self.0.update(text.as_bytes());
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a> {
    code: i32,
    language: &'static str,
    version: i32,
    opaque: i32,
    flag: i32,
    ext_fields: Fields<'a>,
}

#[derive(Deserialize)]
pub struct Answer<'a> {
    pub code: i32,
    pub opaque: i32,
    #[serde(borrow, default)]
    pub remark: Option<Cow<'a, str>>,
    #[serde(rename = "extFields", borrow, default)]
    pub fields: Option<&'a RawValue>,
}

impl Answer<'_> {
    #[must_use]
    pub fn refused(&self) -> RocketError {
        RocketError::Refused(self.code, self.remark.as_deref().unwrap_or_default().into())
    }

    pub fn field<'a, T: Deserialize<'a>>(&'a self) -> Result<T, RocketError> {
        Ok(serde_json::from_str(self.fields.map_or("{}", RawValue::get))?)
    }
}

pub struct Link {
    stream: BufStream<TcpStream>,
    opaque: i32,
    frame: Vec<u8>,
    header: usize,
}

impl Link {
    pub async fn open(address: &str) -> Result<Self, RocketError> {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        Ok(Self { stream: BufStream::new(stream), opaque: 0, frame: Vec::new(), header: 0 })
    }

    pub async fn send(
        &mut self,
        login: Option<Login<'_>>,
        code: i32,
        own: &[Field<'_>],
        body: &[u8],
    ) -> Result<i32, RocketError> {
        debug_assert!(own.is_sorted_by_key(|(name, _)| *name), "signed fields must be sorted");
        let mut signature = [0; SIGNATURE];
        let login = match login {
            Some(Login { access_key, secret_key }) => {
                let key =
                    Hmac::new_from_slice(secret_key.as_bytes()).map_err(|_| RocketError::Secret)?;
                let mut signer = Signer(key);
                let _ = write!(signer, "{access_key}");
                own.iter().for_each(|(_, value)| {
                    let _ = write!(signer, "{value}");
                });
                signer.0.update(body);
                let digest = signer.0.finalize().into_bytes();
                STANDARD.encode_slice(digest, &mut signature).map_err(|_| RocketError::Secret)?;
                let signature = str::from_utf8(&signature).map_err(|_| RocketError::Secret)?;
                Some([
                    ("AccessKey", Value::Text(access_key)),
                    ("Signature", Value::Text(signature)),
                ])
            }
            None => None,
        };
        self.opaque += 1;
        let request = Request {
            code,
            language: "JAVA",
            version: VERSION,
            opaque: self.opaque,
            flag: 0,
            ext_fields: Fields { login, own },
        };
        self.frame.clear();
        serde_json::to_writer(&mut self.frame, &request)?;
        let header = self.frame.len() as u32;
        self.stream.write_u32(4 + header + body.len() as u32).await?;
        self.stream.write_u32(header).await?;
        self.stream.write_all(&self.frame).await?;
        self.stream.write_all(body).await?;
        Ok(self.opaque)
    }

    pub async fn flush(&mut self) -> Result<(), RocketError> {
        Ok(self.stream.flush().await?)
    }

    pub async fn receive(&mut self) -> Result<(Answer<'_>, &[u8]), RocketError> {
        let size = self.stream.read_u32().await? as usize;
        let header = (self.stream.read_u32().await? & 0x00FF_FFFF) as usize;
        self.frame.clear();
        self.frame.resize(size.saturating_sub(4), 0);
        self.stream.read_exact(&mut self.frame).await?;
        self.header = header.min(self.frame.len());
        self.answer()
    }

    fn answer(&self) -> Result<(Answer<'_>, &[u8]), RocketError> {
        let (header, body) = self.frame.split_at(self.header);
        Ok((serde_json::from_slice(header)?, body))
    }

    pub async fn call(
        &mut self,
        login: Option<Login<'_>>,
        code: i32,
        own: &[Field<'_>],
        body: &[u8],
    ) -> Result<(Answer<'_>, &[u8]), RocketError> {
        let opaque = self.send(login, code, own, body).await?;
        self.flush().await?;
        while self.receive().await?.0.opaque != opaque {}
        self.answer()
    }
}

pub fn packed<'a>(body: &'a [u8], buffer: &'a mut Vec<u8>) -> (&'a [u8], i64) {
    if body.len() < COMPRESS_OVER {
        return (body, 0);
    }
    buffer.clear();
    let mut encoder = ZlibEncoder::new(&mut *buffer, Compression::new(5));
    match encoder.write_all(body).and_then(|()| encoder.finish().map(drop)) {
        Ok(()) => (buffer, ZLIB),
        Err(error) => {
            tracing::warn!(%error, "the message body was not compressed");
            (body, 0)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::{ZLIB, packed};

    #[test]
    fn large_bodies_are_zlib_compressed_like_the_java_producer() {
        let mut buffer = Vec::new();
        assert_eq!(packed(b"small", &mut buffer), (&b"small"[..], 0));
        let body = vec![b'x'; 5000];
        let (sent, flag) = packed(&body, &mut buffer);
        assert_eq!(flag, ZLIB);
        let mut inflated = Vec::new();
        flate2::read::ZlibDecoder::new(sent).read_to_end(&mut inflated).expect("zlib");
        assert_eq!(inflated, body);
    }
}
