use rivule_config::java_trim;
use rivule_core::{Fields, Form, Row, Source};
use rivule_format::write_json;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use smallvec::SmallVec;

use super::Error;
use super::context::Stamp;
use super::enforce::{Claimable, Cut, Cuts};
use super::route::KeyField;
use super::view::{Event, Extra, Keyed, View};

pub struct Request {
    pub step: usize,
    pub key: String,
    pub payload: Vec<u8>,
    pub sha: String,
    pub columns: SmallVec<[usize; 4]>,
}

pub struct Claimed {
    pub step: usize,
    markers: SmallVec<[(usize, usize, bool, String); 4]>,
}

impl Claimed {
    pub fn new(
        request: &Request,
        size: usize,
        claimable: &[Claimable],
        uri: &str,
    ) -> Result<Self, Error> {
        let markers = request.columns.iter().filter_map(|&at| claimable.get(at)).map(|column| {
            let marker = json!({
                "__debezium_claim_check": true,
                "version": 1,
                "storage": "s3",
                "uri": uri,
                "column": &*column.name,
                "size_bytes": size,
                "sha256": request.sha,
            });
            let mut text = Vec::new();
            write_json(&marker, &mut text)?;
            let text =
                String::from_utf8(text).map_err(|error| Error::Claim(error.to_string().into()))?;
            Ok::<_, Error>((column.side, column.at, column.bytes, text))
        });
        Ok(Self { step: request.step, markers: markers.collect::<Result<_, _>>()? })
    }

    pub fn cuts(&self) -> Cuts<'_> {
        self.markers
            .iter()
            .map(|(side, at, bytes, text)| Cut::marker(*side, *at, *bytes, text))
            .collect()
    }
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn sanitize(topic: &str) -> String {
    let topic = if java_trim(topic).is_empty() { "unknown-topic" } else { topic };
    let keep = |char: char| char.is_ascii_alphanumeric() || matches!(char, '_' | '.' | '=' | '-');
    topic.chars().map(|char| if keep(char) { char } else { '_' }).collect()
}

fn position<S: Source>(source: &S, blocking: bool) -> Result<(Value, Value), Error> {
    let mut source = serde_json::to_value(source)?;
    let number = |value: Option<&str>| value.and_then(|text| text.parse::<i64>().ok());
    let sequence = source.get("sequence").and_then(Value::as_str);
    let sequence: Vec<Option<String>> = sequence.map_or(Ok(Vec::new()), serde_json::from_str)?;
    let commit = number(sequence.first().and_then(Option::as_deref));
    let processed = number(sequence.get(1).and_then(Option::as_deref));
    let kind = source.get("snapshot").and_then(Value::as_str);
    let snapshot = !matches!(kind, None | Some("false" | "incremental"));
    let streamed = !snapshot || blocking;
    let last = kind == Some("last");
    let mut field = |name| source.get_mut(name).map(Value::take).filter(|value| !value.is_null());
    let (lsn, ts, tx) = (field("lsn"), field("ts_us"), field("txId"));
    let entries = [
        ("last_snapshot_record", snapshot.then(|| last.into())),
        ("lsn", lsn),
        ("lsn_commit", commit.filter(|_| streamed).map(Into::into)),
        ("lsn_proc", processed.filter(|_| streamed).map(Into::into)),
        ("snapshot", snapshot.then(|| if blocking { "BLOCKING" } else { "INITIAL" }.into())),
        ("snapshot_completed", snapshot.then(|| false.into())),
        ("ts_usec", ts),
        ("txId", tx),
    ];
    let offset = entries.into_iter().filter_map(|(key, value)| Some((key.into(), value?)));
    let server = field("name").unwrap_or(Value::Null);
    Ok((json!({ "server": server }), Value::Object(offset.collect::<Map<_, _>>())))
}

struct Document<'a, K, V> {
    topic: &'a str,
    partition: &'a Value,
    offset: &'a Value,
    headers: &'a [(&'a str, &'a str)],
    key: Option<K>,
    value: V,
}

struct Headers<'a>(&'a [(&'a str, &'a str)]);

impl Serialize for Headers<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer
            .collect_seq(self.0.iter().map(|(key, value)| json!({ "key": key, "value": value })))
    }
}

impl<K: Serialize, V: Serialize> Serialize for Document<'_, K, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(7))?;
        map.serialize_entry("version", &1)?;
        map.serialize_entry("topic", self.topic)?;
        map.serialize_entry("sourcePartition", self.partition)?;
        map.serialize_entry("sourceOffset", self.offset)?;
        map.serialize_entry("headers", &Headers(self.headers))?;
        map.serialize_entry("key", &self.key)?;
        map.serialize_entry("value", &self.value)?;
        map.end()
    }
}

pub struct Oversized<'a, R: Row, S> {
    pub topic: &'a str,
    pub step: usize,
    pub claimable: &'a [Claimable],
    pub identity: Option<&'a KeyField>,
    pub event: &'a Event<R>,
    pub stamp: &'a Stamp<S>,
    pub blocking: bool,
    pub extra: Extra<'a>,
    pub headers: &'a [(&'a str, &'a str)],
}

impl<R: Row, S: Source> Oversized<'_, R, S>
where
    R::Key: Fields,
{
    pub fn request(&self) -> Result<Option<Request>, Error> {
        if self.claimable.is_empty() {
            return Ok(None);
        }
        let rows = [self.event.before.as_ref(), self.event.after.as_ref()];
        let present = |column: &&Claimable| {
            rows[column.side].is_some_and(|row| row.stored(column.at, Form::Java).is_some())
        };
        let columns = self.claimable.iter().enumerate().filter(|(_, column)| present(column));
        let columns: SmallVec<[usize; 4]> = columns.map(|(at, _)| at).collect();
        if columns.is_empty() {
            let message = format!(
                "Claim-check columns are present but null in record for topic {}",
                self.topic
            );
            return Err(Error::Claim(message.into()));
        }
        if let Some(column) = self.claimable.iter().find(|column| !column.supported) {
            let message = format!(
                "Claim-check column '{}' has schema type {}; only STRING and unnamed BYTES columns are supported",
                column.name, column.kind
            );
            return Err(Error::Claim(message.into()));
        }
        let (partition, offset) = position(&self.stamp.source, self.blocking)?;
        let identity = self.identity;
        let key = self.event.key.map(|key| Keyed { key, identity, form: Form::TEXT, skip: &[] });
        let value = View::new(self.event, None, self.stamp, Form::TEXT, self.extra);
        let document = Document {
            topic: self.topic,
            partition: &partition,
            offset: &offset,
            headers: self.headers,
            key,
            value,
        };
        let mut payload = Vec::new();
        write_json(&document, &mut payload)?;
        let mut place = Vec::new();
        write_json(&json!({ "sourcePartition": partition, "sourceOffset": offset }), &mut place)?;
        let sha = sha256(&payload);
        let key =
            format!("{}/offset-{}-sha256-{sha}.json", sanitize(self.topic), &sha256(&place)[..16]);
        Ok(Some(Request { step: self.step, key, payload, sha, columns }))
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Schema, Type, source};
    use serde_json::json;
    use smallvec::smallvec;

    use super::{Claimable, Claimed, Request, position, sanitize};

    #[test]
    fn markers_are_written_like_java() {
        let request = Request {
            step: 0,
            key: "t/k.json".into(),
            payload: vec![0; 5],
            sha: "ab".into(),
            columns: smallvec![1],
        };
        let column = |side| Claimable {
            side,
            at: 2,
            name: "doc".into(),
            kind: "STRING",
            bytes: false,
            supported: true,
        };
        let claimed =
            Claimed::new(&request, 5, &[column(0), column(1)], "s3://b/t/k.json").expect("marked");
        let marker = r#"{"__debezium_claim_check":true,"version":1,"storage":"s3","uri":"s3://b/t/k.json","column":"doc","size_bytes":5,"sha256":"ab"}"#;
        assert_eq!(claimed.markers.len(), 1);
        assert_eq!((claimed.markers[0].0, claimed.markers[0].3.as_str()), (1, marker));
    }

    source! {
        #[derive(Clone, Copy)]
        pub struct Origin<'a>("test.Source") {
            name: &'a str => Schema::from(Type::String),
            snapshot: &'a str => Schema::from(Type::String),
            sequence: &'a str => Schema::from(Type::String),
            lsn: i64 => Schema::from(Type::Int64),
        }
    }

    #[test]
    fn blocking_snapshot_offsets_keep_the_streaming_entries() {
        let origin = Origin { name: "n", snapshot: "true", sequence: r#"["10","20"]"#, lsn: 20 };
        let (_, initial) = position(&origin, false).expect("offset");
        let expected = json!({"last_snapshot_record": false, "lsn": 20, "snapshot": "INITIAL", "snapshot_completed": false});
        assert_eq!(initial, expected);
        let (partition, blocking) = position(&origin, true).expect("offset");
        let expected = json!({"last_snapshot_record": false, "lsn": 20, "lsn_commit": 10, "lsn_proc": 20, "snapshot": "BLOCKING", "snapshot_completed": false});
        assert_eq!((partition, blocking), (json!({"server": "n"}), expected));
    }

    #[test]
    fn topics_are_sanitized_like_java() {
        assert_eq!(sanitize("srv.public.t"), "srv.public.t");
        assert_eq!(sanitize("a b/c"), "a_b_c");
        assert_eq!(sanitize(" "), "unknown-topic");
    }
}
