use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use tokio::io::{AsyncWriteExt, Stdout as Out, stdout};

use super::Body;
use super::batch::{Batch, Message};
use super::error::Error;

#[derive(Debug)]
pub struct Stdout {
    out: Out,
    lines: Vec<u8>,
    key: Body,
    value: Body,
    header: Body,
}

struct Line<'b> {
    message: Message<'b>,
    key: Body,
    value: Body,
    header: Body,
}

struct Part<'b>(Body, &'b [u8]);

impl Serialize for Part<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(body, bytes) = *self;
        if body == Body::Bytes {
            return hex::serialize(bytes, serializer);
        }
        let text = str::from_utf8(bytes).map_err(S::Error::custom)?;
        if body == Body::Text {
            return serializer.serialize_str(text);
        }
        serde_json::from_str::<&RawValue>(text).map_err(S::Error::custom)?.serialize(serializer)
    }
}

struct Headers<'b>(Message<'b>, Body);

impl Serialize for Headers<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.headers().map(|(name, bytes)| (name, Part(self.1, bytes))))
    }
}

impl Serialize for Line<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { message, key, value, header } = *self;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("topic", message.topic)?;
        map.serialize_entry("key", &message.key.map(|bytes| Part(key, bytes)))?;
        map.serialize_entry("value", &message.value.map(|bytes| Part(value, bytes)))?;
        map.serialize_entry("headers", &Headers(message, header))?;
        if let Some(partition) = message.partition {
            map.serialize_entry("partition", &partition)?;
        }
        map.end()
    }
}

impl Stdout {
    pub fn new(key: Body, value: Body, header: Body) -> Self {
        Self { out: stdout(), lines: Vec::new(), key, value, header }
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        self.lines.clear();
        let Self { key, value, header, .. } = *self;
        for message in batch.messages() {
            serde_json::to_writer(&mut self.lines, &Line { message, key, value, header })?;
            self.lines.push(b'\n');
        }
        self.out.write_all(&self.lines).await?;
        Ok(self.out.flush().await?)
    }
}
