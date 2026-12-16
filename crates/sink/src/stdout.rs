use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use tokio::io::{AsyncWriteExt, Stdout as Out, stdout};

use super::batch::{Batch, Message};
use super::error::Error;

#[derive(Debug)]
pub struct Stdout {
    out: Out,
    lines: Vec<u8>,
    text: bool,
}

struct Line<'b> {
    message: Message<'b>,
    text: bool,
}

struct Body<'b> {
    bytes: &'b [u8],
    text: bool,
}

impl Serialize for Body<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.text {
            let json = str::from_utf8(self.bytes).map_err(S::Error::custom)?;
            serde_json::from_str::<&RawValue>(json).map_err(S::Error::custom)?.serialize(serializer)
        } else {
            hex::serialize(self.bytes, serializer)
        }
    }
}

struct Headers<'b>(Message<'b>);

impl Serialize for Headers<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer
            .collect_map(self.0.headers().map(|(name, bytes)| (name, Body { bytes, text: true })))
    }
}

impl Serialize for Line<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { message, text } = *self;
        let body = |bytes| Body { bytes, text };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("topic", message.topic)?;
        map.serialize_entry("key", &message.key.map(body))?;
        map.serialize_entry("value", &message.value.map(body))?;
        map.serialize_entry("headers", &Headers(message))?;
        map.end()
    }
}

impl Stdout {
    pub fn new(text: bool) -> Self {
        Self { out: stdout(), lines: Vec::new(), text }
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        self.lines.clear();
        for message in batch.messages() {
            serde_json::to_writer(&mut self.lines, &Line { message, text: self.text })?;
            self.lines.push(b'\n');
        }
        self.out.write_all(&self.lines).await?;
        Ok(self.out.flush().await?)
    }
}
