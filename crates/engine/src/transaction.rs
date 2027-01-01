use std::cmp::Ordering;
use std::fmt::{self, Display, Formatter, Write as _};
use std::hash::{Hash, Hasher};
use std::mem::take;

use arrayvec::ArrayString;
use indexmap::{Equivalent, IndexMap};
use rivule_config::{Properties, flag};
use rivule_core::{Description, Fields, Form, JavaOrder, Schema, Type, java_compare, java_hash};
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::Error;
use super::channel::{Channel, Layout};
use super::heartbeat::checked_topic;
use super::naming::Naming;

pub const FIELDS: [&str; 3] = ["id", "total_order", "data_collection_order"];
const ID: &str = "transaction_id";
const ORDER: &str = "transaction_data_collection_order_";
const BUCKETS: u32 = 16;
const FACTORY: &str = "io.debezium.pipeline.txmetadata.DefaultTransactionMetadataFactory";

type Id = ArrayString<64>;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "provide.transaction.metadata", default, deserialize_with = "flag")]
    provide: bool,
    #[serde(rename = "topic.transaction", default = "default_topic")]
    topic: String,
    #[serde(rename = "transaction.metadata.factory", default)]
    factory: Option<String>,
}

fn default_topic() -> String {
    "transaction".into()
}

pub async fn open(
    properties: &Properties,
    naming: &Naming,
    layout: &Layout,
    slot: usize,
) -> Result<Option<Channel>, Error> {
    let settings = properties.section::<Settings>("debezium.source.")?;
    if let Some(factory) = settings.factory.filter(|factory| factory != FACTORY) {
        return Err(Error::TransactionFactory(factory.into()));
    }
    let topic = checked_topic(settings.topic)?;
    if !settings.provide {
        return Ok(None);
    }
    let topic = naming.prefixed(&topic);
    let text = || Schema::from(Type::String);
    let count = || Schema::from(Type::Int64);
    let key = Schema::logical(Type::Struct, "io.debezium.connector.common.TransactionMetadataKey")
        .field("id", text());
    let collection = Schema::logical(Type::Struct, "event.collection")
        .optional()
        .field("data_collection", text())
        .field("event_count", count());
    let row =
        Schema::logical(Type::Struct, "io.debezium.connector.common.TransactionMetadataValue")
            .field("status", text())
            .field("id", text())
            .field("event_count", count().optional())
            .field("data_collections", Schema::array(collection).optional())
            .field("ts_ms", count());
    let table = Description {
        topic: &topic,
        database: None,
        table: None,
        key: Some(key),
        row,
        chunk: None,
    };
    Ok(Some(layout.define(slot, table).await?))
}

#[derive(Debug, Clone, Copy)]
pub struct Block {
    pub(crate) id: Id,
    pub(crate) total_order: i64,
    pub(crate) data_collection_order: i64,
}

impl Block {
    pub fn write<M: SerializeMap>(
        block: Option<&Self>,
        field: &str,
        name: &str,
        map: &mut M,
    ) -> Result<(), M::Error> {
        match (block, field) {
            (Some(block), "id") => map.serialize_entry(name, block.id.as_str()),
            (Some(block), "total_order") => map.serialize_entry(name, &block.total_order),
            (Some(block), "data_collection_order") => {
                map.serialize_entry(name, &block.data_collection_order)
            }
            _ => map.serialize_entry(name, &None::<()>),
        }
    }
}

impl Serialize for Block {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(FIELDS.len()))?;
        FIELDS.iter().try_for_each(|field| Self::write(Some(self), field, field, &mut map))?;
        map.end()
    }
}

#[derive(Clone, Copy)]
pub enum Collection<'a> {
    Named(&'a str),
    Unnamed(&'static str),
}

#[derive(Debug, PartialEq, Eq)]
enum Name {
    Named(Box<str>),
    Unnamed(&'static str, i64),
}

impl Hash for Name {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Named(name) => name.hash(state),
            Self::Unnamed(class, tag) => (class, tag).hash(state),
        }
    }
}

impl Display for Name {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(name) => f.write_str(name),
            Self::Unnamed(class, tag) => write!(f, "{class}@{tag:x}"),
        }
    }
}

impl Serialize for Name {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Named(name) => serializer.serialize_str(name),
            Self::Unnamed(..) => serializer.collect_str(self),
        }
    }
}

impl Name {
    fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Named(left), Self::Named(right)) => java_compare(left, right),
            _ => java_compare(&self.to_string(), &other.to_string()),
        }
    }

    const fn lookup(&self) -> Lookup<'_> {
        match self {
            Self::Named(name) => Lookup::Named(name),
            &Self::Unnamed(class, tag) => Lookup::Unnamed(class, tag),
        }
    }
}

#[derive(Clone, Copy)]
enum Lookup<'a> {
    Named(&'a str),
    Unnamed(&'static str, i64),
}

struct Query<'a>(&'a str);

impl Hash for Query<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl Equivalent<Name> for Query<'_> {
    fn equivalent(&self, key: &Name) -> bool {
        matches!(key, Name::Named(name) if **name == *self.0)
    }
}

#[derive(Debug)]
pub struct Transaction {
    id: String,
    open: bool,
    total: i64,
    counts: IndexMap<Name, i64>,
    active: usize,
    unnamed: bool,
    buckets: u32,
    order: JavaOrder,
}

impl Default for Transaction {
    fn default() -> Self {
        Self {
            id: String::new(),
            open: false,
            total: 0,
            counts: IndexMap::new(),
            active: 0,
            unnamed: false,
            buckets: BUCKETS,
            order: JavaOrder::default(),
        }
    }
}

impl Transaction {
    #[must_use]
    pub const fn is_open(&self) -> bool {
        self.open
    }

    #[must_use]
    pub fn stored(&self) -> usize {
        usize::from(self.open) + self.counts.len().min(self.active)
    }

    fn entries(&self) -> impl Iterator<Item = (&Name, i64)> {
        self.counts.iter().take(self.active).map(|(name, &count)| (name, count))
    }

    fn arrange(&self, order: &mut JavaOrder, buckets: u32) -> u32 {
        let Self { counts, active, .. } = self;
        let names = counts.keys().take(*active).map(|name| java_hash(name).unwrap_or_default());
        let name = |at| counts.get_index(at).map(|(name, _)| name);
        order.sort_by(buckets, names, |left, right| match (name(left), name(right)) {
            (Some(left), Some(right)) => left.compare(right),
            _ => Ordering::Equal,
        })
    }

    fn sort(&mut self) -> u32 {
        let mut order = take(&mut self.order);
        let buckets = self.arrange(&mut order, self.buckets);
        self.order = order;
        buckets
    }

    #[must_use]
    pub fn java_context(&self) -> TransactionContext<'_> {
        let mut order = JavaOrder::default();
        self.arrange(&mut order, BUCKETS);
        TransactionContext { transaction: self, order }
    }

    fn ordered(&self) -> impl Iterator<Item = (&Name, i64)> {
        let entry = |at| self.counts.get_index(at).map(|(name, &count)| (name, count));
        self.order.order().filter_map(entry)
    }

    fn clear(&mut self) {
        self.id.clear();
        (self.open, self.total, self.active) = (false, 0, 0);
        if self.unnamed {
            self.counts.retain(|name, _| matches!(name, Name::Named(_)));
            self.unnamed = false;
        }
    }

    pub fn end(&mut self) {
        self.buckets = self.sort();
        self.clear();
    }

    fn begin(&mut self, id: &str) {
        self.end();
        self.id.push_str(id);
        self.open = true;
    }

    fn continues(&self, id: &str) -> bool {
        self.open && self.id == id
    }

    #[must_use]
    pub fn ends(&self, id: Option<&str>) -> bool {
        self.open && id != Some(self.id.as_str())
    }

    fn enlist(&mut self, lookup: Lookup<'_>) -> usize {
        let found = match lookup {
            Lookup::Named(name) => self.counts.get_index_of(&Query(name)),
            Lookup::Unnamed(..) => None,
        };
        let at = found.unwrap_or_else(|| {
            let name = match lookup {
                Lookup::Named(name) => Name::Named(name.into()),
                Lookup::Unnamed(class, tag) => Name::Unnamed(class, tag),
            };
            self.unnamed |= matches!(name, Name::Unnamed(..));
            self.counts.insert_full(name, 0).0
        });
        if at < self.active {
            return at;
        }
        self.counts.swap_indices(at, self.active);
        self.counts[self.active] = 0;
        self.active += 1;
        self.active - 1
    }

    fn shown(&self, suffix: &dyn Display) -> Result<Id, Error> {
        let mut id = Id::new();
        write!(id, "{}{suffix}", self.id)
            .map_err(|_| Error::TransactionId(format!("{}{suffix}", self.id).into()))?;
        Ok(id)
    }

    pub fn assign(&mut self, from: &Self) {
        self.clear();
        self.id.push_str(&from.id);
        (self.open, self.total, self.buckets) = (from.open, from.total, BUCKETS);
        for (name, count) in from.entries() {
            let at = self.enlist(name.lookup());
            self.counts[at] = count;
        }
    }
}

pub struct TransactionContext<'a> {
    transaction: &'a Transaction,
    order: JavaOrder,
}

impl Display for TransactionContext<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Transaction { id, open, total, counts, .. } = self.transaction;
        let id = if *open { id.as_str() } else { "null" };
        write!(f, "TransactionContext [currentTransactionId={id}, perTableEventCount={{")?;
        let entries = self.order.order().filter_map(|at| counts.get_index(at));
        for (at, (name, count)) in entries.enumerate() {
            let separator = if at == 0 { "" } else { ", " };
            write!(f, "{separator}{name}={count}")?;
        }
        write!(f, "}}, totalEventCount={total}]")
    }
}

struct Prefixed<'a>(&'a Name);

impl Serialize for Prefixed<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{ORDER}{}", self.0))
    }
}

impl Serialize for Transaction {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if self.open {
            map.serialize_entry(ID, &self.id)?;
        }
        self.entries()
            .try_for_each(|(name, count)| map.serialize_entry(&Prefixed(name), &count))?;
        map.end()
    }
}

struct Loader;

impl<'de> Visitor<'de> for Loader {
    type Value = Transaction;

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("an offset map")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Transaction, A::Error> {
        let mut loaded = Transaction::default();
        while let Some(key) = map.next_key::<String>()? {
            if key == ID {
                loaded.id = map.next_value()?;
                loaded.open = true;
            } else if let Some(name) = key.strip_prefix(ORDER) {
                let count = map.next_value::<i64>()?;
                let at = loaded.enlist(Lookup::Named(name));
                loaded.counts[at] = count;
                loaded.total += count;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(loaded)
    }
}

impl<'de> Deserialize<'de> for Transaction {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(Loader)
    }
}

#[derive(PartialEq, Eq)]
pub enum Status {
    Begin,
    End,
}

pub struct Position<'t> {
    pub context: &'t mut Transaction,
    pub suffix: &'t dyn Display,
    pub ts_ms: i64,
    pub entries: usize,
}

pub struct Part<'t> {
    pub position: Position<'t>,
    pub id: Option<&'t str>,
    pub collection: Collection<'t>,
}

impl Position<'_> {
    pub fn starts(&mut self, id: &str) -> bool {
        let starts = !self.context.continues(id);
        if starts {
            self.context.begin(id);
        }
        starts
    }

    pub fn record(&mut self, status: Status) -> Result<Record<'_>, Error> {
        self.context.sort();
        let id = self.context.shown(self.suffix)?;
        Ok(Record { status, id, context: self.context, ts_ms: self.ts_ms })
    }

    pub fn event(&mut self, collection: Collection<'_>) -> Result<Block, Error> {
        let context = &mut *self.context;
        context.total += 1;
        let at = context.enlist(match collection {
            Collection::Named(name) => Lookup::Named(name),
            Collection::Unnamed(class) => Lookup::Unnamed(class, context.total),
        });
        context.counts[at] += 1;
        let data_collection_order = context.counts[at];
        let id = context.shown(self.suffix)?;
        Ok(Block { id, total_order: context.total, data_collection_order })
    }
}

pub struct Record<'a> {
    status: Status,
    id: Id,
    context: &'a Transaction,
    ts_ms: i64,
}

pub struct Key<'a>(&'a str);

impl Record<'_> {
    pub fn key(&self) -> Key<'_> {
        Key(&self.id)
    }
}

impl Fields for Key<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("id", self.0)
    }
}

struct Collections<'a>(&'a Transaction);

impl Serialize for Collections<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.active))?;
        for (name, count) in self.0.ordered() {
            seq.serialize_element(&Counted { data_collection: name, event_count: count })?;
        }
        seq.end()
    }
}

#[derive(Serialize)]
struct Counted<'a> {
    data_collection: &'a Name,
    event_count: i64,
}

impl Fields for Record<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        let end = self.status == Status::End;
        map.serialize_entry("status", if end { "END" } else { "BEGIN" })?;
        map.serialize_entry("id", self.id.as_str())?;
        map.serialize_entry("event_count", &end.then_some(self.context.total))?;
        map.serialize_entry("data_collections", &end.then_some(Collections(self.context)))?;
        map.serialize_entry("ts_ms", &self.ts_ms)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_config::Properties;
    use rivule_core::Form;
    use serde::Serialize;
    use serde_json::{Value, json};

    use super::super::Error;
    use super::super::engine::Engine;
    use super::super::header::Plain;
    use super::super::metrics::leaked;
    use super::{Block, Collection, Position, Status, Transaction};

    const MESSAGE: &str = "pkg.Message";

    #[tokio::test(flavor = "multi_thread")]
    async fn the_topic_option_is_checked_on_every_start() -> Result<(), Box<dyn StdError>> {
        let opened = async |options: &str| -> Result<Option<Error>, Box<dyn StdError>> {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n{options}"
            );
            Ok(Engine::open(&Properties::parse(&text)?, "test", leaked()).await.err())
        };
        for topic in ["", "a b"] {
            let error = opened(&format!("debezium.source.topic.transaction={topic}\n")).await?;
            assert!(matches!(error, Some(Error::Topic(name)) if *name == *topic));
        }
        assert!(opened("debezium.source.topic.transaction=tx-1\n").await?.is_none());
        Ok(())
    }

    fn event(context: &mut Transaction, lsn: u64, collection: Collection<'_>) -> Block {
        let mut position =
            Position { context, suffix: &format_args!(":{lsn}"), ts_ms: 9, entries: 0 };
        position.starts("7");
        position.event(collection).unwrap_or_else(|error| panic!("{error}"))
    }

    fn json(value: &impl Serialize) -> Value {
        serde_json::to_value(value).unwrap_or_default()
    }

    fn record(context: &mut Transaction, status: Status) -> Value {
        let mut position =
            Position { context, suffix: &":90", ts_ms: 1_700_000_000_123, entries: 0 };
        let record = position.record(status).unwrap_or_else(|error| panic!("{error}"));
        json!({"key": json(&Plain(record.key(), Form::Java)), "value": json(&Plain(record, Form::Java))})
    }

    #[test]
    fn events_are_counted_per_table_and_in_total() {
        let mut context = Transaction::default();
        let blocks = [("s2.a", 10), ("s1.a", 11), ("s2.a", 12)]
            .map(|(table, lsn)| json(&event(&mut context, lsn, Collection::Named(table))));
        assert_eq!(
            blocks,
            [
                json!({"id": "7:10", "total_order": 1, "data_collection_order": 1}),
                json!({"id": "7:11", "total_order": 2, "data_collection_order": 1}),
                json!({"id": "7:12", "total_order": 3, "data_collection_order": 2}),
            ]
        );
        assert_eq!(
            record(&mut context, Status::End),
            json!({
                "key": {"id": "7:90"},
                "value": {
                    "status": "END",
                    "id": "7:90",
                    "event_count": 3,
                    "data_collections": [
                        {"data_collection": "s1.a", "event_count": 1},
                        {"data_collection": "s2.a", "event_count": 2},
                    ],
                    "ts_ms": 1_700_000_000_123_i64,
                },
            })
        );
    }

    #[test]
    fn a_begin_has_no_counts() {
        let mut context = Transaction::default();
        Position { context: &mut context, suffix: &":1", ts_ms: 5, entries: 0 }.starts("8");
        let begin = record(&mut context, Status::Begin);
        let value = json!({"status": "BEGIN", "id": "8:90", "event_count": null, "data_collections": null, "ts_ms": 1_700_000_000_123_i64});
        assert_eq!(begin, json!({"key": {"id": "8:90"}, "value": value}));
    }

    #[test]
    fn a_new_transaction_starts_counting_again() {
        let mut context = Transaction::default();
        event(&mut context, 1, Collection::Named("s1.a"));
        event(&mut context, 2, Collection::Unnamed(MESSAGE));
        assert!(!Position { context: &mut context, suffix: &"", ts_ms: 0, entries: 0 }.starts("7"));
        context.end();
        let block = json(&event(&mut context, 3, Collection::Named("s1.a")));
        assert_eq!(block, json!({"id": "7:3", "total_order": 1, "data_collection_order": 1}));
        assert_eq!(context.counts.len(), 1);
    }

    #[test]
    fn messages_count_as_their_own_collection() {
        let mut context = Transaction::default();
        event(&mut context, 1, Collection::Unnamed(MESSAGE));
        let block = json(&event(&mut context, 2, Collection::Unnamed(MESSAGE)));
        assert_eq!(block["data_collection_order"], 1);
        let offset = json(&context);
        assert_eq!(
            offset,
            json!({
                "transaction_id": "7",
                "transaction_data_collection_order_pkg.Message@1": 1,
                "transaction_data_collection_order_pkg.Message@2": 1,
            })
        );
    }

    #[derive(Serialize, serde::Deserialize)]
    struct Saved {
        lsn: u64,
        #[serde(flatten)]
        transaction: Transaction,
    }

    #[test]
    fn the_state_is_saved_with_the_offset_and_continues() -> Result<(), serde_json::Error> {
        let mut context = Transaction::default();
        for (table, lsn) in [("s1.a", 1), ("s2.a", 2), ("s1.a", 3)] {
            event(&mut context, lsn, Collection::Named(table));
        }
        let saved = serde_json::to_string(&Saved { lsn: 3, transaction: context })?;
        assert_eq!(
            saved,
            r#"{"lsn":3,"transaction_id":"7","transaction_data_collection_order_s1.a":2,"transaction_data_collection_order_s2.a":1}"#
        );
        let loaded = serde_json::from_str::<Saved>(&saved)?;
        let mut context = Transaction::default();
        context.assign(&loaded.transaction);
        let mut position = Position { context: &mut context, suffix: &":4", ts_ms: 0, entries: 0 };
        assert!(!position.starts("7"));
        let block = position.event(Collection::Named("s2.a")).map(|block| json(&block)).ok();
        assert_eq!(block, Some(json!({"id": "7:4", "total_order": 4, "data_collection_order": 2})));
        let empty = serde_json::from_str::<Saved>(r#"{"lsn":1}"#)?;
        assert!(!empty.transaction.is_open());
        assert_eq!(serde_json::to_string(&empty)?, r#"{"lsn":1}"#);
        Ok(())
    }

    #[test]
    fn a_cleared_map_keeps_its_size() {
        let mut context = Transaction::default();
        for at in 0..13 {
            event(&mut context, at, Collection::Named(&format!("t{at}")));
        }
        context.end();
        for table in ["public.t3", "public.u"] {
            event(&mut context, 1, Collection::Named(table));
        }
        assert_eq!(collections(&mut context), ["public.u", "public.t3"]);
    }

    fn collections(context: &mut Transaction) -> Vec<String> {
        let end = record(context, Status::End);
        let list = end["value"]["data_collections"].as_array().map(Vec::as_slice);
        let names = list.unwrap_or_default().iter();
        names.filter_map(|item| item["data_collection"].as_str().map(str::to_owned)).collect()
    }

    #[test]
    fn a_reconnect_starts_from_a_new_map() {
        let mut context = Transaction::default();
        for at in 0..13 {
            event(&mut context, at, Collection::Named(&format!("t{at}")));
        }
        context.end();
        for table in ["public.t3", "public.u"] {
            event(&mut context, 1, Collection::Named(table));
        }
        let mut restarted = Transaction::default();
        restarted.assign(&context);
        assert_eq!(collections(&mut restarted), ["public.t3", "public.u"]);
    }

    #[test]
    fn colliding_names_follow_java_tree_bins() {
        let names: Vec<String> = (0..16_u32)
            .map(|at| {
                let parts = (0..4).rev().map(|bit| if at >> bit & 1 == 0 { "BB" } else { "Aa" });
                format!("s.{}", parts.collect::<String>())
            })
            .collect();
        let mut context = Transaction::default();
        for name in &names {
            event(&mut context, 1, Collection::Named(name));
        }
        let expected = [3, 0, 1, 2].into_iter().chain(4..16).map(|at| names[at].as_str());
        assert_eq!(collections(&mut context), expected.collect::<Vec<_>>());
    }
}
