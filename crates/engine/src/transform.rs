use std::borrow::Cow;

use rivule_config::{Properties, any_case};
use rivule_core::Operation;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::Error;
use super::outbox::Settings as OutboxSettings;
use super::predicate::Condition;
use super::route::{Destination, Pattern, RegexSettings, Route};

const ENVELOPE: [&str; 4] = ["op", "ts_ms", "ts_us", "ts_ns"];
const TRANSACTION: [&str; 3] = ["id", "total_order", "data_collection_order"];
const PHYSICAL_TABLE: &str = "__dbz__physicalTableIdentifier";
const SOURCE_IDENTIFIER: &str = "__dbz__sourceIdentifier";

#[derive(Debug, Default)]
pub struct Transforms(Box<[Step]>);

#[derive(Debug)]
struct Step {
    when: Option<Condition>,
    action: Action,
}

#[derive(Debug)]
enum Action {
    Route(Route),
    Unwrap(Unwrap),
    Changed(Changed),
    Outbox(Box<OutboxSettings>, Pattern),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Plan<'a> {
    pub place: Destination<'a>,
    pub unwrap: Option<usize>,
    pub changed: Vec<usize>,
    pub outbox: Option<usize>,
    pub echoes: Vec<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    Change,
    Delete,
    Tombstone,
    Notice,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Value {
    Envelope,
    Flat,
    Null,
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
    #[serde(rename = "delete.tombstone.handling.mode", default, deserialize_with = "any_case")]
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

fn prefix() -> String {
    "__".into()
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

    const fn nulls(&self) -> bool {
        matches!(self.deletes, Deletes::Tombstone | Deletes::DeleteToTombstone)
    }

    const fn keeps_tombstones(&self) -> bool {
        matches!(self.deletes, Deletes::RewriteWithTombstone)
    }

    pub fn drops(&self, op: Operation) -> bool {
        op == Operation::Truncate || op == Operation::Delete && self.deletes == Deletes::Drop
    }
}

impl Step {
    fn new(properties: &Properties, name: &str) -> Result<Self, Error> {
        let section = &format!("debezium.transforms.{name}.");
        let class = properties
            .get(&format!("{section}type"))
            .ok_or_else(|| Error::NoType(section.as_str().into()))?;
        Ok(Self {
            when: Condition::new(properties, section)?,
            action: Action::new(properties, section, class)?,
        })
    }

    fn applies(&self, topic: &str, tombstone: bool) -> bool {
        self.when.as_ref().is_none_or(|when| when.holds(topic, tombstone))
    }
}

impl Action {
    fn new(properties: &Properties, section: &str, class: &str) -> Result<Self, Error> {
        fn read<T: DeserializeOwned>(of: &Properties, section: &str) -> Result<T, Error> {
            Ok(of.section_without(section, &Condition::KEYS)?)
        }
        Ok(match class {
            "io.debezium.transforms.outbox.EventRouter" => {
                let settings = read::<OutboxSettings>(properties, section)?;
                let topic = Pattern::new(&settings.regex, &settings.replacement)?;
                Self::Outbox(Box::new(settings), topic)
            }
            "io.debezium.transforms.ByLogicalTableRouter" => {
                Self::Route(Route::new(&read(properties, section)?, PHYSICAL_TABLE)?)
            }
            "io.debezium.transforms.ToLogicalTopicRouter" => {
                Self::Route(Route::new(&read(properties, section)?, SOURCE_IDENTIFIER)?)
            }
            "org.apache.kafka.connect.transforms.RegexRouter" => {
                Self::Route(read::<RegexSettings>(properties, section)?.try_into()?)
            }
            "io.debezium.transforms.ExtractNewRecordState" => {
                let settings = read::<UnwrapSettings>(properties, section)?;
                Self::Unwrap(Unwrap {
                    deletes: settings.deletes,
                    fields: Reference::list(&settings.field_prefix, &settings.fields),
                    headers: Reference::list(&settings.header_prefix, &settings.headers),
                })
            }
            "io.debezium.transforms.ExtractChangedRecordState" => {
                Self::Changed(read(properties, section)?)
            }
            other => return Err(Error::UnknownTransform(other.into())),
        })
    }
}

impl Transforms {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let names = properties.get("debezium.transforms").unwrap_or_default().split(',');
        let names = names.map(str::trim).filter(|name| !name.is_empty());
        names.map(|name| Step::new(properties, name)).collect::<Result<_, _>>().map(Self)
    }

    pub fn plan<'a>(&self, topic: &'a str, input: Input) -> Result<Option<Plan<'a>>, Error> {
        let value = match input {
            Input::Change | Input::Delete => Value::Envelope,
            Input::Tombstone => Value::Null,
            Input::Notice => Value::Flat,
        };
        self.follow(0, topic.into(), value, input == Input::Delete)
    }

    pub fn outlet<'a>(
        &self,
        outbox: usize,
        route: &'a str,
        dead: bool,
    ) -> Result<Option<Plan<'a>>, Error> {
        let topic = match self.0.get(outbox).map(|step| &step.action) {
            Some(Action::Outbox(_, pattern)) => pattern.apply(route),
            _ => None,
        };
        let value = if dead { Value::Null } else { Value::Flat };
        self.follow(outbox + 1, topic.map_or_else(|| route.into(), Into::into), value, false)
    }

    fn follow<'a>(
        &self,
        from: usize,
        topic: Cow<'a, str>,
        mut value: Value,
        delete: bool,
    ) -> Result<Option<Plan<'a>>, Error> {
        let mut plan = Plan {
            place: Destination::new(topic),
            unwrap: None,
            changed: Vec::new(),
            outbox: None,
            echoes: Vec::new(),
        };
        for (at, step) in self.0.iter().enumerate().skip(from) {
            if !step.applies(&plan.place.topic, value == Value::Null) {
                continue;
            }
            match (&step.action, value) {
                (Action::Route(route), _) if from > 0 && route.logical => {
                    return Err(Error::OutboxCombined);
                }
                (Action::Route(route), _) => {
                    plan.place = route.apply(plan.place, value == Value::Envelope);
                }
                (Action::Unwrap(unwrap), Value::Envelope) => {
                    plan.unwrap = Some(at);
                    value = if delete && unwrap.nulls() { Value::Null } else { Value::Flat };
                }
                (Action::Unwrap(unwrap), Value::Null) if unwrap.keeps_tombstones() => {
                    plan.echoes.push(at);
                }
                (Action::Unwrap(_) | Action::Outbox(..), Value::Null) => return Ok(None),
                (Action::Outbox(..), Value::Envelope) if delete => return Ok(None),
                (Action::Outbox(..), Value::Envelope) if plan.changed.is_empty() => {
                    plan.outbox = Some(at);
                    break;
                }
                (Action::Outbox(..), Value::Envelope) => return Err(Error::OutboxCombined),
                (Action::Changed(_), Value::Envelope) => plan.changed.push(at),
                (Action::Changed(_), _) | (_, Value::Flat) => {}
            }
        }
        Ok(Some(plan))
    }

    pub fn unwrap(&self, at: Option<usize>) -> Option<&Unwrap> {
        match &self.0.get(at?)?.action {
            Action::Unwrap(unwrap) => Some(unwrap),
            _ => None,
        }
    }

    pub fn changed(&self, at: usize) -> Option<&Changed> {
        match &self.0.get(at)?.action {
            Action::Changed(changed) => Some(changed),
            _ => None,
        }
    }

    pub fn outbox(&self, at: Option<usize>) -> Option<&OutboxSettings> {
        match &self.0.get(at?)?.action {
            Action::Outbox(settings, _) => Some(settings),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Input, Place, Properties, Reference, Transforms};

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
        let place =
            transforms.plan("s.a.shard_1", Input::Change).expect("plan").expect("kept").place;
        assert_eq!((&*place.topic, &*place.key_name), ("s.a.all_shards", "s.a.all_shards.Key"));
        assert_eq!(place.identity.as_ref().map(|(_, value)| &**value), Some("s.a.shard_1"));
        let other = transforms.plan("s.a.other", Input::Change).expect("plan").expect("kept").place;
        assert_eq!(other.topic, "s.a.other");
    }

    #[test]
    fn predicates_pick_the_transforms_of_each_topic() {
        let text = "debezium.transforms=outbox,unwrap,route\n\
            debezium.transforms.outbox.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.outbox.predicate=events\n\
            debezium.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.route.regex=(.*)\n\
            debezium.transforms.route.replacement=x.$1\n\
            debezium.transforms.route.predicate=dead\n\
            debezium.transforms.route.negate=true\n\
            debezium.predicates=events, dead\n\
            debezium.predicates.events.type=\
            org.apache.kafka.connect.transforms.predicates.TopicNameMatches\n\
            debezium.predicates.events.pattern=s\\\\.outbox\n\
            debezium.predicates.dead.type=\
            org.apache.kafka.connect.transforms.predicates.RecordIsTombstone\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let plan = |topic, input| transforms.plan(topic, input).expect("plan");
        let outbox = plan("s.outbox", Input::Change).expect("kept");
        assert_eq!((outbox.outbox, outbox.unwrap), (Some(0), None));
        assert!(plan("s.outbox", Input::Delete).is_none());
        let table = plan("s.outbox2", Input::Change).expect("kept");
        assert_eq!((table.outbox, table.unwrap), (None, Some(1)));
        assert_eq!(table.place.topic, "x.s.outbox2");
        let delete = plan("s.outbox2", Input::Delete).expect("kept");
        assert_eq!((&*delete.place.topic, delete.unwrap), ("s.outbox2", Some(1)));
        assert!(plan("s.outbox2", Input::Tombstone).is_none());
        let outlet = |dead| transforms.outlet(0, "Order", dead).expect("outlet");
        assert_eq!(outlet(false).expect("kept").place.topic, "x.outbox.event.Order");
        assert!(outlet(true).is_none());
    }

    #[test]
    fn a_predicate_must_be_declared() {
        let text = "debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.predicate=p\n";
        let properties = Properties::parse(text).expect("properties");
        assert!(Transforms::new(&properties).is_err());
    }
}
