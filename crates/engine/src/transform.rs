use std::borrow::Cow;

use regex::Regex;
use rivule_config::Properties;
use rivule_core::Operation;
use serde::Deserialize;

use super::Error;
use super::outbox::Settings as OutboxSettings;

const ENVELOPE: [&str; 4] = ["op", "ts_ms", "ts_us", "ts_ns"];
const TRANSACTION: [&str; 3] = ["id", "total_order", "data_collection_order"];
const PHYSICAL_TABLE: &str = "__dbz__physicalTableIdentifier";
const SOURCE_IDENTIFIER: &str = "__dbz__sourceIdentifier";

#[derive(Debug, Default)]
pub struct Transforms {
    routes: Vec<Route>,
    pub unwrap: Option<Unwrap>,
    pub changed: Option<Changed>,
    pub outbox: Option<OutboxSettings>,
}

#[derive(Debug)]
struct Route {
    topic: Pattern,
    identity: Option<Identity>,
    renames: bool,
    logical: bool,
}

#[derive(Debug)]
struct Identity {
    name: Box<str>,
    pattern: Option<Pattern>,
}

#[derive(Debug)]
struct Pattern {
    regex: Regex,
    replacement: Box<str>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "topic.regex")]
    regex: String,
    #[serde(rename = "topic.replacement")]
    replacement: String,
    #[serde(rename = "key.enforce.uniqueness", default = "enabled")]
    unique: bool,
    #[serde(rename = "key.field.name")]
    field: Option<String>,
    #[serde(rename = "key.field.regex")]
    field_regex: Option<String>,
    #[serde(rename = "key.field.replacement", default)]
    field_replacement: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegexSettings {
    #[serde(rename = "type")]
    _type: String,
    regex: String,
    replacement: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Deletes {
    Drop,
    #[default]
    Tombstone,
    Rewrite,
    RewriteWithTombstone,
    DeleteToTombstone,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UnwrapSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "delete.tombstone.handling.mode", default)]
    deletes: Deletes,
    #[serde(rename = "add.fields.prefix", default = "prefix")]
    field_prefix: String,
    #[serde(rename = "add.fields", default)]
    fields: String,
    #[serde(rename = "add.headers.prefix", default = "prefix")]
    header_prefix: String,
    #[serde(rename = "add.headers", default)]
    headers: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Changed {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "header.changed.name")]
    pub different: Option<String>,
    #[serde(rename = "header.unchanged.name")]
    pub same: Option<String>,
}

#[derive(Debug)]
pub struct Unwrap {
    pub deletes: Deletes,
    pub fields: Box<[Reference]>,
    pub headers: Box<[Reference]>,
}

#[derive(Debug)]
pub struct Reference {
    pub place: Place,
    pub field: Box<str>,
    pub name: Box<str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Envelope,
    Source,
    Transaction,
}

#[derive(Debug)]
pub struct Destination<'a> {
    pub topic: Cow<'a, str>,
    pub key_name: String,
    pub value_name: String,
    pub envelope_name: String,
    pub identity: Option<(Box<str>, Box<str>)>,
}

const fn enabled() -> bool {
    true
}

fn prefix() -> String {
    "__".into()
}

impl Pattern {
    fn new(regex: &str, replacement: &str) -> Result<Self, Error> {
        let groups = Regex::new(r"\$(\d+)")?;
        Ok(Self {
            regex: Regex::new(&format!("^(?:{})$", regex.trim()))?,
            replacement: groups.replace_all(replacement.trim(), "$${$1}").into(),
        })
    }

    fn apply(&self, text: &str) -> Option<String> {
        self.regex
            .is_match(text)
            .then(|| self.regex.replace(text, &*self.replacement).into_owned())
            .filter(|renamed| !renamed.is_empty())
    }
}

impl Reference {
    fn list(prefix: &str, list: &str) -> Box<[Self]> {
        list.split(',')
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(|text| Self::new(prefix, text))
            .collect()
    }

    fn new(prefix: &str, text: &str) -> Self {
        let (path, alias) =
            text.split_once(':').map_or((text, None), |(path, name)| (path, Some(name)));
        let (parent, field) =
            path.split_once('.').map_or((None, path), |(parent, field)| (Some(parent), field));
        let place = match parent {
            Some("transaction") => Place::Transaction,
            None if ENVELOPE.contains(&field) => Place::Envelope,
            None if TRANSACTION.contains(&field) => Place::Transaction,
            _ => Place::Source,
        };
        let name = match (alias, parent) {
            (Some(alias), _) => format!("{prefix}{alias}"),
            (None, Some(parent)) => format!("{prefix}{parent}_{field}"),
            (None, None) => format!("{prefix}{field}"),
        };
        Self { place, field: field.into(), name: name.into() }
    }
}

impl Unwrap {
    pub const fn rewrites(&self) -> bool {
        matches!(self.deletes, Deletes::Rewrite | Deletes::RewriteWithTombstone)
    }

    pub fn drops(&self, op: Operation) -> bool {
        op == Operation::Truncate || op == Operation::Delete && self.deletes == Deletes::Drop
    }
}

impl Transforms {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let names = properties.get("debezium.transforms").unwrap_or_default();
        let transforms = names
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .try_fold(Self::default(), |transforms, name| {
                transforms.add(properties, &format!("debezium.transforms.{name}."))
            })?;
        let logical = transforms.routes.iter().any(|route| route.logical);
        if transforms.outbox.is_some()
            && (logical || transforms.unwrap.is_some() || transforms.changed.is_some())
        {
            return Err(Error::OutboxCombined);
        }
        Ok(transforms)
    }

    fn add(mut self, properties: &Properties, section: &str) -> Result<Self, Error> {
        let class = properties
            .get(&format!("{section}type"))
            .ok_or_else(|| Error::NoTransformType(section.into()))?;
        match class {
            "io.debezium.transforms.outbox.EventRouter" => {
                let settings = properties.section::<OutboxSettings>(section)?;
                let topic = Pattern::new(&settings.regex, &settings.replacement)?;
                self.routes.retain(|route| route.logical);
                self.routes.push(Route { topic, identity: None, renames: false, logical: false });
                self.outbox = Some(settings);
            }
            "io.debezium.transforms.ByLogicalTableRouter" => {
                self.routes.push(Route::new(
                    &properties.section(section)?,
                    PHYSICAL_TABLE,
                    self.unwrap.is_none(),
                )?);
            }
            "io.debezium.transforms.ToLogicalTopicRouter" => {
                self.routes.push(Route::new(
                    &properties.section(section)?,
                    SOURCE_IDENTIFIER,
                    self.unwrap.is_none(),
                )?);
            }
            "org.apache.kafka.connect.transforms.RegexRouter" => {
                let settings = properties.section::<RegexSettings>(section)?;
                let topic = Pattern::new(&settings.regex, &settings.replacement)?;
                self.routes.push(Route { topic, identity: None, renames: false, logical: false });
            }
            "io.debezium.transforms.ExtractNewRecordState" => {
                let settings = properties.section::<UnwrapSettings>(section)?;
                self.unwrap = Some(Unwrap {
                    deletes: settings.deletes,
                    fields: Reference::list(&settings.field_prefix, &settings.fields),
                    headers: Reference::list(&settings.header_prefix, &settings.headers),
                });
            }
            "io.debezium.transforms.ExtractChangedRecordState" if self.unwrap.is_none() => {
                self.changed = Some(properties.section(section)?);
            }
            other => return Err(Error::UnknownTransform(other.into())),
        }
        Ok(self)
    }

    pub fn destination<'a>(&self, topic: &'a str) -> Destination<'a> {
        let start = Destination {
            topic: topic.into(),
            key_name: format!("{topic}.Key"),
            value_name: format!("{topic}.Value"),
            envelope_name: format!("{topic}.Envelope"),
            identity: None,
        };
        self.routes.iter().fold(start, |place, route| route.apply(place))
    }
}

impl Route {
    fn new(settings: &RouteSettings, default_field: &str, renames: bool) -> Result<Self, Error> {
        let identity = |pattern| Identity {
            name: settings.field.as_deref().unwrap_or(default_field).into(),
            pattern,
        };
        let pattern = settings
            .field_regex
            .as_deref()
            .map(|regex| Pattern::new(regex, &settings.field_replacement))
            .transpose()?;
        Ok(Self {
            topic: Pattern::new(&settings.regex, &settings.replacement)?,
            identity: settings.unique.then(|| identity(pattern)),
            renames,
            logical: true,
        })
    }

    fn apply<'a>(&self, from: Destination<'a>) -> Destination<'a> {
        let Some(topic) = self.topic.apply(&from.topic) else { return from };
        let identity = self.identity.as_ref().map(|Identity { name, pattern }| {
            let value = pattern.as_ref().and_then(|pattern| pattern.apply(&from.topic));
            (name.as_ref().into(), value.as_deref().unwrap_or(&from.topic).into())
        });
        Destination {
            key_name: if self.logical { format!("{topic}.Key") } else { from.key_name },
            value_name: if self.renames { format!("{topic}.Value") } else { from.value_name },
            envelope_name: if self.renames {
                format!("{topic}.Envelope")
            } else {
                from.envelope_name
            },
            identity: identity.or(from.identity),
            topic: topic.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Place, Properties, Reference, Transforms};

    #[test]
    fn references_follow_debezium_names() {
        let references = Reference::list("__", "op, source.ts_ms,db:database,transaction.id");
        let named = references.iter().map(|of| (of.place, &*of.field, &*of.name));
        assert!(named.eq([
            (Place::Envelope, "op", "__op"),
            (Place::Source, "ts_ms", "__source_ts_ms"),
            (Place::Source, "db", "__database"),
            (Place::Transaction, "id", "__transaction_id"),
        ]));
    }

    #[test]
    fn routes_rename_the_topic_and_mark_the_key() {
        let text = "debezium.transforms=r\n\
            debezium.transforms.r.type=io.debezium.transforms.ByLogicalTableRouter\n\
            debezium.transforms.r.topic.regex=(.*)shard_\\\\d\n\
            debezium.transforms.r.topic.replacement=$1all_shards\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let place = transforms.destination("s.a.shard_1");
        assert_eq!((&*place.topic, &*place.key_name), ("s.a.all_shards", "s.a.all_shards.Key"));
        assert_eq!(place.identity.as_ref().map(|(_, value)| &**value), Some("s.a.shard_1"));
        assert_eq!(&*transforms.destination("s.a.other").topic, "s.a.other");
    }
}
