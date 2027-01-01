use std::time::{Duration, Instant};

use chrono::Utc;
use rivule_config::Properties;
use rivule_core::{Description, Fields, Form, Schema, Type};
use serde::Deserialize;
use serde::ser::SerializeMap;

use super::Error;
use super::channel::{Channel, Layout};
use super::naming::Naming;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    server: String,
    #[serde(rename = "heartbeat.interval.ms", default)]
    interval: u64,
}

pub struct Heartbeat {
    channel: Channel,
    server: Box<str>,
    interval: Duration,
    last: Instant,
}

pub struct Server<'a>(&'a str);

pub struct Beat(i64);

impl Fields for Server<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("serverName", self.0)
    }
}

impl Fields for Beat {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("ts_ms", &self.0)
    }
}

impl Heartbeat {
    pub async fn open(
        properties: &Properties,
        naming: &Naming,
        layout: &Layout,
        slot: usize,
    ) -> Result<Option<Self>, Error> {
        let settings = properties.section::<Settings>("debezium.source.")?;
        if settings.interval == 0 {
            return Ok(None);
        }
        let topic = naming.heartbeat();
        let key = Schema::logical(Type::Struct, "io.debezium.connector.common.ServerNameKey")
            .field("serverName", Schema::from(Type::String));
        let row = Schema::logical(Type::Struct, "io.debezium.connector.common.Heartbeat")
            .field("ts_ms", Schema::from(Type::Int64));
        let table =
            Description { topic, database: None, table: None, key: Some(key), row, chunk: None };
        Ok(Some(Self {
            channel: layout.define(slot, table).await?,
            server: settings.server.into(),
            interval: Duration::from_millis(settings.interval),
            last: Instant::now(),
        }))
    }

    pub fn rest(&mut self) {
        self.last = Instant::now();
    }

    pub fn until_due(&self) -> Duration {
        self.interval.saturating_sub(self.last.elapsed())
    }

    pub fn beat(&mut self) -> (&Channel, Server<'_>, Beat) {
        self.rest();
        (&self.channel, Server(&self.server), Beat(Utc::now().timestamp_millis()))
    }
}
