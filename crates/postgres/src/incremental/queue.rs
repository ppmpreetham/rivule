use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt::{self, Display, Formatter};

use rivule_core::TableId;
use rivule_signal::Signal;
use serde::de::{Error as _, IgnoredAny, MapAccess, Visitor};
use serde::ser::{Error as _, SerializeMap};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::key::{Class, Keys, deserialize, serialize};
use super::serial::Malformed;

pub type Edge = Box<[Option<Box<str>>]>;

const PRIMARY_KEY: &str = "incremental_snapshot_primary_key";
const MAXIMUM_KEY: &str = "incremental_snapshot_maximum_key";
const TOTAL_ROWS: &str = "incremental_snapshot_total_rows";
const COLLECTIONS: &str = "incremental_snapshot_collections";
const CORRELATION: &str = "incremental_snapshot_correlation_id";
const SIGNALS: &str = "incremental_snapshot_signals";
const LEGACY: &str = "incremental_snapshot";

#[derive(Debug, Default)]
pub struct Queue {
    pub(super) signals: VecDeque<Signal>,
    pub(super) tables: VecDeque<Request>,
    pub(super) position: Option<Position>,
    pub(super) resumed: Option<(Keys, Option<u64>)>,
    pub(super) correlation: Option<Box<str>>,
    pub changed: bool,
}

#[derive(Debug)]
pub struct Position {
    pub last: Option<Edge>,
    pub end: Edge,
    pub rows: Option<u64>,
    pub classes: Box<[Class]>,
}

#[derive(Debug)]
pub struct Request {
    pub schema: Option<Box<str>>,
    pub table: Box<str>,
    pub condition: Option<Box<str>>,
    pub surrogate: Option<Box<str>>,
    pub signal: Box<str>,
}

#[derive(Serialize, Deserialize)]
struct Collection<'a> {
    #[serde(rename = "incremental_snapshot_collections_id", borrow)]
    id: Cow<'a, str>,
    #[serde(rename = "incremental_snapshot_collections_additional_condition", borrow, default)]
    condition: Option<Cow<'a, str>>,
    #[serde(rename = "incremental_snapshot_collections_surrogate_key", borrow, default)]
    surrogate: Option<Cow<'a, str>>,
    #[serde(rename = "incremental_snapshot_collections_correlation_id", borrow, default)]
    correlation: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct Pending {
    #[serde(default)]
    id: Option<serde_json::Value>,
    #[serde(rename = "type", default)]
    kind: serde_json::Value,
    #[serde(default)]
    data: serde_json::Value,
}

#[derive(Default)]
struct Stored {
    primary: Option<String>,
    maximum: Option<String>,
    rows: Option<serde_json::Value>,
    collections: Option<String>,
    correlation: Option<String>,
    signals: Vec<Pending>,
    legacy: bool,
}

impl Request {
    fn stored(&self) -> Collection<'_> {
        let condition = self.condition.as_deref().map(|condition| format!("({condition})").into());
        let signal = Some(&*self.signal).filter(|signal| !signal.is_empty());
        let id = match &self.schema {
            Some(schema) => format!("{}.{}", quoted(schema), quoted(&self.table)).into(),
            None => Cow::Borrowed(&*self.table),
        };
        Collection {
            id,
            condition,
            surrogate: self.surrogate.as_deref().map(Into::into),
            correlation: signal.map(Into::into),
        }
    }

    pub fn name(&self) -> String {
        self.to_string()
    }

    pub fn names(&self) -> Option<(&str, &str)> {
        self.schema.as_deref().map(|schema| (schema, &*self.table))
    }

    pub fn is(&self, name: &str) -> bool {
        let Some(schema) = self.schema.as_deref() else { return name == &*self.table };
        let table = name.strip_prefix(schema).and_then(|rest| rest.strip_prefix('.'));
        table == Some(&*self.table)
    }
}

impl Display for Request {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.schema {
            Some(schema) => write!(f, "{schema}.{}", self.table),
            None => f.write_str(&self.table),
        }
    }
}

struct JavaKeys<'a>(Option<&'a Edge>);

impl Display for JavaKeys<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Some(keys) = self.0 else { return f.write_str("null") };
        f.write_str("[")?;
        for (at, key) in keys.iter().enumerate() {
            let separator = if at == 0 { "" } else { ", " };
            write!(f, "{separator}{}", key.as_deref().unwrap_or("null"))?;
        }
        f.write_str("]")
    }
}

struct JavaContext<'a>(&'a Queue);

impl Display for JavaContext<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Queue { tables, position, resumed, .. } = self.0;
        let (last, end) = match (position, resumed) {
            (Some(position), _) => (position.last.as_ref(), Some(&position.end)),
            (None, Some(((last, _), _))) => (Some(last), None),
            (None, None) => (None, None),
        };
        let last = JavaKeys(last);
        write!(
            f,
            "IncrementalSnapshotContext [windowOpened=false, chunkEndPosition={last}, dataCollectionsToSnapshot=["
        )?;
        for (at, request) in tables.iter().enumerate() {
            let separator = if at == 0 { "" } else { ", " };
            let Request { condition, surrogate, signal, .. } = request;
            let correlation = Some(&**signal).filter(|signal| !signal.is_empty());
            write!(
                f,
                "{separator}CollectionId{{id={request}, additionalCondition={}, surrogateKey={}, correlationId={}}}",
                condition.as_deref().unwrap_or_default(),
                surrogate.as_deref().unwrap_or_default(),
                correlation.unwrap_or("null"),
            )?;
        }
        write!(f, "], lastEventKeySent={last}, maximumKey={}]", JavaKeys(end))
    }
}

impl Queue {
    pub fn java_context(&self) -> impl Display + '_ {
        JavaContext(self)
    }

    pub fn first(&self) -> Option<&Request> {
        self.tables.front()
    }

    pub fn skip(&mut self) {
        self.tables.pop_front();
        (self.position, self.resumed, self.changed) = (None, None, true);
    }

    pub fn stop<'a>(&mut self, expanded: &[&'a str]) -> (Vec<&'a str>, bool) {
        let mut current = false;
        let mut stopped = Vec::with_capacity(expanded.len());
        for &id in expanded {
            if self.first().is_some_and(|request| request.is(id)) {
                current = true;
                continue;
            }
            let before = self.tables.len();
            self.tables.retain(|request| !request.is(id));
            if self.tables.len() < before {
                tracing::info!("Removed '{id}' from incremental snapshot collection list.");
                stopped.push(id);
            } else {
                tracing::warn!(
                    "Could not remove '{id}', collection is not part of the incremental snapshot."
                );
            }
        }
        if current {
            self.skip();
        }
        self.changed = true;
        (stopped, current)
    }
}

impl Queue {
    const fn rows(&self) -> Option<u64> {
        match (&self.position, &self.resumed) {
            (Some(position), _) => position.rows,
            (None, Some((_, rows))) => *rows,
            (None, None) => None,
        }
    }

    pub fn stored(&self) -> usize {
        if self.tables.is_empty() { 0 } else { 4 + usize::from(self.rows().is_some()) }
    }
}

impl Serialize for Queue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if !self.tables.is_empty() {
            let position = self.position.as_ref();
            let (last, classes) = match (position, &self.resumed) {
                (Some(position), _) => (position.last.as_ref(), &*position.classes),
                (None, Some(((last, classes), _))) => (Some(last), &**classes),
                (None, None) => (None, &[][..]),
            };
            map.serialize_entry(PRIMARY_KEY, &serialize(last, classes))?;
            let end = position.map(|position| &position.end);
            map.serialize_entry(MAXIMUM_KEY, &serialize(end, classes))?;
            if let Some(rows) = self.rows() {
                map.serialize_entry(TOTAL_ROWS, &rows.to_string())?;
            }
            let collections = self.tables.iter().map(Request::stored).collect::<Vec<_>>();
            let collections = serde_json::to_string(&collections).map_err(S::Error::custom)?;
            map.serialize_entry(COLLECTIONS, &collections)?;
            map.serialize_entry(CORRELATION, &self.correlation)?;
        }
        if !self.signals.is_empty() {
            map.serialize_entry(SIGNALS, &self.signals)?;
        }
        map.end()
    }
}

struct Loader;

impl<'de> Visitor<'de> for Loader {
    type Value = Queue;

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("an offset map")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Queue, A::Error> {
        let mut stored = Stored::default();
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                PRIMARY_KEY => stored.primary = map.next_value()?,
                MAXIMUM_KEY => stored.maximum = map.next_value()?,
                TOTAL_ROWS => stored.rows = map.next_value()?,
                COLLECTIONS => stored.collections = map.next_value()?,
                CORRELATION => stored.correlation = map.next_value()?,
                SIGNALS => stored.signals = map.next_value()?,
                LEGACY => {
                    map.next_value::<IgnoredAny>()?;
                    stored.legacy = true;
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        stored.queue().map_err(A::Error::custom)
    }
}

impl<'de> Deserialize<'de> for Queue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(Loader)
    }
}

impl Stored {
    fn queue(self) -> Result<Queue, String> {
        if self.legacy {
            tracing::warn!(
                "the incremental snapshot saved by an earlier Rivule version is not continued"
            );
        }
        let (tables, current) = match &self.collections {
            Some(text) => requests(text)?,
            None => (VecDeque::new(), true),
        };
        let signals = self.signals.into_iter().filter_map(|Pending { id, kind, data }| {
            let (id, kind) = (id.map(text), text(kind));
            let data = if data.is_null() { String::new() } else { data.to_string() };
            let signal = Signal::new(id.as_deref(), &kind, &data);
            signal
                .inspect_err(|error| {
                    let cause: &dyn std::error::Error = error;
                    let id = id.as_deref().unwrap_or("null");
                    tracing::warn!(error = cause, id, kind, "a saved signal was dropped");
                })
                .ok()
        });
        let primary = edge(PRIMARY_KEY, self.primary.as_deref())?;
        let maximum = edge(MAXIMUM_KEY, self.maximum.as_deref())?;
        let rows = match self.rows {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(text)) => u64::try_from(
                text.parse::<i64>()
                    .map_err(|_| format!("For input string: \"{text}\" in {TOTAL_ROWS}"))?,
            )
            .ok(),
            Some(value) => value.as_u64(),
        };
        let (position, resumed) = match (maximum, primary) {
            _ if tables.is_empty() => (None, None),
            _ if !current => {
                tracing::warn!(
                    "the saved incremental snapshot position belongs to a table that is not read; the next table is read from its start"
                );
                (None, None)
            }
            (Some((end, classes)), last) => {
                (Some(Position { last: last.map(|(last, _)| last), end, rows, classes }), None)
            }
            (None, primary) => (None, primary.map(|primary| (primary, rows))),
        };
        let correlation = self.correlation.map(Into::into);
        let signals = signals.collect();
        Ok(Queue { signals, tables, position, resumed, correlation, changed: false })
    }
}

fn text(value: serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text,
        serde_json::Value::Null => String::new(),
        value => value.to_string(),
    }
}

fn edge(name: &str, text: Option<&str>) -> Result<Option<Keys>, String> {
    let Some(text) = text else { return Ok(None) };
    match deserialize(text) {
        Ok(keys) => Ok(keys),
        Err(Malformed::Unsupported(class)) => {
            tracing::warn!(
                "'{name}' holds a {class} key value, which is not supported; the table is read again from its start"
            );
            Ok(None)
        }
        Err(error) => Err(format!("Failed to deserialize '{name}' with value '{text}': {error}")),
    }
}

fn quoted(part: &str) -> Cow<'_, str> {
    if part.contains(['.', '"']) {
        format!("\"{}\"", part.replace('"', "\"\"")).into()
    } else {
        part.into()
    }
}

fn requests(text: &str) -> Result<(VecDeque<Request>, bool), String> {
    let collections = serde_json::from_str::<Vec<Collection<'_>>>(text).map_err(|_| {
        format!("Cannot de-serialize dataCollectionsToSnapshot information: {text}")
    })?;
    let mut requests = VecDeque::with_capacity(collections.len());
    let mut current = true;
    for (at, Collection { id, condition, surrogate, correlation }) in
        collections.into_iter().enumerate()
    {
        let Ok(parsed) = TableId::parse(&id) else {
            tracing::warn!(
                id = &*id,
                "a table of the saved incremental snapshot is not a valid table name and is not read"
            );
            current &= at > 0;
            continue;
        };
        let (schema, table) = match parsed.names() {
            Some((schema, table)) => (Some(schema.into()), table.into()),
            None => (None, parsed.to_string().into()),
        };
        requests.push_back(Request {
            schema,
            table,
            condition: condition.filter(|text| !text.is_empty()).map(Into::into),
            surrogate: surrogate.filter(|text| !text.is_empty()).map(Into::into),
            signal: correlation.as_deref().unwrap_or_default().into(),
        });
    }
    Ok((requests, current))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{Position, Queue, Request};

    const FIVE: &str = "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000001737200116a6176612e6c616e672e496e746567657212e2a0a4f781873802000149000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000005";

    fn queue(tables: &[&str]) -> Queue {
        let position = Position { last: None, end: [None].into(), rows: None, classes: [].into() };
        let mut queue = Queue { position: Some(position), ..Queue::default() };
        for &table in tables {
            let (schema, signal) = (Some("s".into()), "1".into());
            let table = table.into();
            queue.tables.push_back(Request {
                schema,
                table,
                condition: None,
                surrogate: None,
                signal,
            });
        }
        queue
    }

    fn names(queue: &Queue) -> Vec<&str> {
        queue.tables.iter().map(|request| &*request.table).collect()
    }

    #[test]
    fn stopping_a_waiting_table_keeps_the_current_position() {
        let mut queue = queue(&["a", "b", "c", "b"]);
        assert_eq!(queue.stop(&["s.b", "s.x"]), (vec!["s.b"], false));
        assert!(queue.position.is_some());
        assert_eq!(names(&queue), ["a", "c"]);
    }

    #[test]
    fn stopping_the_current_table_removes_only_its_head_copy_like_java() {
        let mut queue = queue(&["a", "b", "a", "c"]);
        assert_eq!(queue.stop(&["s.a", "s.c"]), (vec!["s.c"], true));
        assert!(queue.position.is_none());
        assert_eq!(names(&queue), ["b", "a"]);
    }

    fn java_offset() -> Value {
        let collections = concat!(
            r#"[{"incremental_snapshot_collections_id":"public.a","#,
            r#""incremental_snapshot_collections_additional_condition":"(id > 1)","#,
            r#""incremental_snapshot_collections_surrogate_key":null,"#,
            r#""incremental_snapshot_collections_correlation_id":"sig-1"},"#,
            r#"{"incremental_snapshot_collections_id":"public.b","#,
            r#""incremental_snapshot_collections_additional_condition":null,"#,
            r#""incremental_snapshot_collections_surrogate_key":"k","#,
            r#""incremental_snapshot_collections_correlation_id":null}]"#
        );
        json!({
            "lsn": 1,
            "incremental_snapshot_collections": collections,
            "incremental_snapshot_primary_key": "aced000570",
            "incremental_snapshot_maximum_key": FIVE,
            "incremental_snapshot_total_rows": "7",
            "incremental_snapshot_correlation_id": "sig-1"
        })
    }

    #[test]
    fn the_context_is_shown_as_java_to_string() -> Result<(), serde_json::Error> {
        let queue = serde_json::from_value::<Queue>(java_offset())?;
        assert_eq!(
            queue.java_context().to_string(),
            "IncrementalSnapshotContext [windowOpened=false, chunkEndPosition=null, dataCollectionsToSnapshot=[CollectionId{id=public.a, additionalCondition=(id > 1), surrogateKey=, correlationId=sig-1}, CollectionId{id=public.b, additionalCondition=, surrogateKey=k, correlationId=null}], lastEventKeySent=null, maximumKey=[5]]"
        );
        let mut offset = java_offset();
        offset["incremental_snapshot_primary_key"] = FIVE.into();
        offset.as_object_mut().map(|map| map.remove("incremental_snapshot_maximum_key"));
        let queue = serde_json::from_value::<Queue>(offset)?;
        let text = queue.java_context().to_string();
        assert!(text.contains("chunkEndPosition=[5], dataCollectionsToSnapshot=[CollectionId{"));
        assert!(text.ends_with("lastEventKeySent=[5], maximumKey=null]"));
        Ok(())
    }

    #[test]
    fn a_snapshot_left_by_debezium_is_continued() -> Result<(), serde_json::Error> {
        let queue = serde_json::from_value::<Queue>(java_offset())?;
        let first = queue.first().expect("a table");
        assert_eq!(first.names(), Some(("public", "a")));
        assert_eq!(&*first.signal, "sig-1");
        assert_eq!(first.condition.as_deref(), Some("(id > 1)"));
        let second = &queue.tables[1];
        assert_eq!((second.surrogate.as_deref(), &*second.signal), (Some("k"), ""));
        let position = queue.position.as_ref().expect("a position");
        assert!(position.last.is_none());
        assert_eq!(&*position.end, [Some("5".into())]);
        assert_eq!((position.rows, queue.correlation.as_deref()), (Some(7), Some("sig-1")));
        Ok(())
    }

    #[test]
    fn a_chunk_position_without_a_maximum_key_is_kept_like_java() -> Result<(), serde_json::Error> {
        let mut offset = java_offset();
        offset["incremental_snapshot_primary_key"] = FIVE.into();
        offset["incremental_snapshot_maximum_key"] = "aced000570".into();
        let mut queue = serde_json::from_value::<Queue>(offset)?;
        assert!(queue.position.is_none());
        let ((last, _), rows) = queue.resumed.as_ref().expect("a chunk position");
        assert_eq!((&**last, *rows), (&[Some("5".into())][..], Some(7)));
        let saved = serde_json::to_value(&queue)?;
        assert_eq!(saved["incremental_snapshot_total_rows"], "7");
        assert_eq!(saved["incremental_snapshot_primary_key"], FIVE);
        assert_eq!(saved["incremental_snapshot_maximum_key"], "aced000570");
        queue.skip();
        assert!(queue.resumed.is_none());
        Ok(())
    }

    #[test]
    fn the_snapshot_is_saved_with_java_keys() -> Result<(), serde_json::Error> {
        let queue = serde_json::from_value::<Queue>(java_offset())?;
        let saved = serde_json::to_value(&queue)?;
        let mut expected = java_offset();
        let collections = expected["incremental_snapshot_collections"].as_str().unwrap_or_default();
        let collections = collections.replace(r#""(id > 1)""#, r#""((id > 1))""#);
        expected["incremental_snapshot_collections"] = collections.into();
        expected.as_object_mut().map(|map| map.remove("lsn"));
        assert_eq!(saved, expected);
        Ok(())
    }

    #[test]
    fn a_signal_without_an_id_is_saved_without_one() -> Result<(), serde_json::Error> {
        let mut queue = queue(&["a"]);
        queue.tables[0].signal = "".into();
        let signal = rivule_signal::Signal::new(None, "pause-snapshot", "");
        queue.signals.push_back(signal.map_err(serde::ser::Error::custom)?);
        let saved = serde_json::to_value(&queue)?;
        assert_eq!(saved["incremental_snapshot_correlation_id"], Value::Null);
        assert_eq!(
            saved["incremental_snapshot_signals"],
            json!([{"type":"pause-snapshot","data":{}}])
        );
        let read = serde_json::from_value::<Queue>(saved)?;
        let signal = read.signals.front().expect("a saved signal");
        assert_eq!((signal.correlation(), signal.id(), read.correlation), (None, "null", None));
        Ok(())
    }

    #[test]
    fn nothing_is_saved_without_tables() -> Result<(), serde_json::Error> {
        assert_eq!(serde_json::to_string(&Queue::default())?, "{}");
        let mut offset = java_offset();
        offset["incremental_snapshot_collections"] = "[]".into();
        let queue = serde_json::from_value::<Queue>(offset)?;
        assert!(queue.tables.is_empty() && queue.position.is_none());
        Ok(())
    }

    #[test]
    fn broken_positions_fail_like_java() {
        let mut offset = java_offset();
        offset["incremental_snapshot_maximum_key"] = "aced00".into();
        let error = serde_json::from_value::<Queue>(offset).expect_err("broken data");
        assert!(error.to_string().starts_with(
            "Failed to deserialize 'incremental_snapshot_maximum_key' with value 'aced00'"
        ));
    }

    #[test]
    fn a_dropped_current_table_drops_its_position() -> Result<(), serde_json::Error> {
        let mut offset = java_offset();
        let collections = offset["incremental_snapshot_collections"].as_str().unwrap_or_default();
        offset["incremental_snapshot_collections"] =
            collections.replace("public.a", "x.\\\"y").into();
        let queue = serde_json::from_value::<Queue>(offset)?;
        assert_eq!(queue.first().map(|request| &*request.table), Some("b"));
        assert!(queue.position.is_none());
        Ok(())
    }

    #[test]
    fn names_that_are_not_schema_and_table_are_kept_like_java() -> Result<(), serde_json::Error> {
        let mut offset = java_offset();
        let collections = offset["incremental_snapshot_collections"].as_str().unwrap_or_default();
        offset["incremental_snapshot_collections"] =
            collections.replace("public.a", "x.y.z").replace("public.b", "t").into();
        let queue = serde_json::from_value::<Queue>(offset)?;
        let names = queue.tables.iter().map(|request| (request.names(), request.name()));
        assert!(names.eq([(None, "x.y.z".into()), (None, "t".into())]));
        assert!(queue.position.is_some() && queue.tables[1].is("t") && !queue.tables[1].is("s.t"));
        let saved = serde_json::to_value(&queue)?;
        let collections = saved["incremental_snapshot_collections"].as_str().unwrap_or_default();
        assert!(collections.contains(r#""incremental_snapshot_collections_id":"x.y.z""#));
        assert!(collections.contains(r#""incremental_snapshot_collections_id":"t""#));
        Ok(())
    }

    #[test]
    fn dotted_names_are_saved_quoted_and_read_back() -> Result<(), serde_json::Error> {
        let mut queue = queue(&["a.b"]);
        queue.tables[0].schema = Some("s\"q".into());
        let saved = serde_json::to_value(&queue)?;
        let collections = saved["incremental_snapshot_collections"].as_str().unwrap_or_default();
        assert!(
            collections.contains(r#""incremental_snapshot_collections_id":"\"s\"\"q\".\"a.b\"""#)
        );
        let read = serde_json::from_value::<Queue>(saved)?;
        assert_eq!(read.tables[0].names(), Some(("s\"q", "a.b")));
        Ok(())
    }
}
