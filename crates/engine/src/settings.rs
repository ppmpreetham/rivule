use std::num::NonZeroUsize;

use rivule_config::{any_case, flag};
use rivule_core::Adjustment;
use serde::Deserialize;

const BATCH: NonZeroUsize = NonZeroUsize::new(2048).expect("not zero");

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(rename = "topic.prefix")]
    pub prefix: String,
    #[serde(default = "default_name")]
    pub name: String,
    #[serde(rename = "tombstones.on.delete", default = "enabled", deserialize_with = "flag")]
    pub tombstones: bool,
    #[serde(rename = "extended.headers.enabled", default = "enabled", deserialize_with = "flag")]
    pub context: bool,
    #[serde(rename = "max.batch.size", default = "default_batch")]
    pub batch: NonZeroUsize,
    #[serde(rename = "schema.name.adjustment.mode", default, deserialize_with = "any_case")]
    pub schema_names: Adjustment,
    #[serde(rename = "key.converter", default)]
    pub key_converter: Option<Box<str>>,
    #[serde(rename = "value.converter", default)]
    pub value_converter: Option<Box<str>>,
    #[serde(rename = "field.name.adjustment.mode", default, deserialize_with = "any_case")]
    pub field_names: Adjustment,
    #[serde(rename = "max.queue.size", default)]
    pub queue: Option<String>,
    #[serde(rename = "max.queue.size.in.bytes", default)]
    pub bytes: Option<String>,
    #[serde(rename = "custom.metric.tags", default)]
    pub tags: Option<String>,
    #[serde(rename = "statistics.metrics.enabled", default = "enabled", deserialize_with = "flag")]
    pub statistics: bool,
    #[serde(rename = "advanced.metrics.enable", default, deserialize_with = "flag")]
    pub advanced: bool,
    #[serde(rename = "skip.messages.without.change", default, deserialize_with = "flag")]
    pub unchanged: bool,
}

fn default_name() -> String {
    "kafka".into()
}

const fn enabled() -> bool {
    true
}

const fn default_batch() -> NonZeroUsize {
    BATCH
}
