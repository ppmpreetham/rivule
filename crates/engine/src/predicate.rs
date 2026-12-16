use regex::Regex;
use rivule_config::Properties;
use serde::Deserialize;

use super::Error;

#[derive(Debug)]
enum Predicate {
    Topic(Regex),
    Tombstone,
}

#[derive(Debug)]
pub struct Condition {
    predicate: Predicate,
    negate: bool,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum Settings {
    #[serde(rename = "org.apache.kafka.connect.transforms.predicates.TopicNameMatches")]
    Topic { pattern: String },
    #[serde(rename = "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone")]
    Tombstone {},
}

impl Condition {
    pub const KEYS: [&'static str; 2] = ["predicate", "negate"];

    pub fn new(properties: &Properties, section: &str) -> Result<Option<Self>, Error> {
        let Some(name) = properties.get(&format!("{section}predicate")).map(str::trim) else {
            return Ok(None);
        };
        let mut known = properties.get("debezium.predicates").unwrap_or_default().split(',');
        if !known.any(|known| known.trim() == name) {
            return Err(Error::UnknownPredicate(name.into()));
        }
        let predicate = match properties.section(&format!("debezium.predicates.{name}."))? {
            Settings::Topic { pattern } => {
                Predicate::Topic(Regex::new(&format!("^(?:{pattern})$"))?)
            }
            Settings::Tombstone {} => Predicate::Tombstone,
        };
        let negate = match properties.get(&format!("{section}negate")).map(str::trim) {
            Some(text) if text.eq_ignore_ascii_case("true") => true,
            Some(text) if !text.eq_ignore_ascii_case("false") => {
                return Err(Error::Negate(text.into()));
            }
            _ => false,
        };
        Ok(Some(Self { predicate, negate }))
    }

    pub fn holds(&self, topic: &str, tombstone: bool) -> bool {
        self.negate
            != match &self.predicate {
                Predicate::Topic(pattern) => pattern.is_match(topic),
                Predicate::Tombstone => tombstone,
            }
    }
}
