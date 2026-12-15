use std::io::Write;

use chrono::Utc;
use pg_walstream::Lsn;
use rivule_core::{Envelope, Operation, Record, SnapshotRecord};
use serde::{Serialize, Serializer};

use super::config::Config;
use super::error::Error;
use super::offset::Offset;
use super::table::{Key, Row, Table};

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Source<'a> {
    version: &'static str,
    connector: &'static str,
    name: &'a str,
    ts_ms: i64,
    snapshot: SnapshotRecord,
    db: &'a str,
    sequence: Sequence,
    ts_us: i64,
    ts_ns: i64,
    schema: &'a str,
    table: &'a str,
    #[serde(rename = "txId")]
    xid: u32,
    lsn: Lsn,
    xmin: Option<()>,
    origin: Option<&'a str>,
    origin_lsn: Option<Lsn>,
}

#[derive(Debug, Clone, Copy)]
struct Sequence {
    commit: Option<Lsn>,
    lsn: Lsn,
}

impl Serialize for Sequence {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.commit {
            Some(commit) => {
                serializer.collect_str(&format_args!(r#"["{}","{}"]"#, commit.0, self.lsn.0))
            }
            None => serializer.collect_str(&format_args!(r#"[null,"{}"]"#, self.lsn.0)),
        }
    }
}

impl<'a> Source<'a> {
    pub fn new(config: &'a Config, table: &'a Table, offset: &Offset) -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION"),
            connector: "postgresql",
            name: &config.topic_prefix,
            ts_ms: offset.micros.div_euclid(1000),
            snapshot: SnapshotRecord::False,
            db: &config.database,
            sequence: Sequence { commit: offset.commit, lsn: offset.lsn },
            ts_us: offset.micros,
            ts_ns: offset.micros * 1000,
            schema: &table.schema,
            table: &table.name,
            xid: offset.xid,
            lsn: offset.lsn,
            xmin: None,
            origin: None,
            origin_lsn: None,
        }
    }

    pub const fn with_snapshot(self, snapshot: SnapshotRecord) -> Self {
        Self { snapshot, ..self }
    }

    pub const fn with_origin(self, name: &'a str, lsn: Lsn) -> Self {
        if name.is_empty() {
            self
        } else {
            Self { origin: Some(name), origin_lsn: Some(lsn), ..self }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Change<'a> {
    Read(Row<'a>),
    Create(Row<'a>),
    Update(Option<Row<'a>>, Row<'a>),
    Delete(Row<'a>),
    Truncate,
}

pub struct Emitter<'a, W> {
    pub out: &'a mut W,
    pub table: &'a Table,
    pub source: Source<'a>,
    pub tombstones: bool,
}

impl<W: Write> Emitter<'_, W> {
    pub fn emit(&mut self, change: Change<'_>) -> Result<(), Error> {
        match change {
            Change::Read(row) => self.event(Operation::Read, row.key(), None, Some(row)),
            Change::Create(row) => self.event(Operation::Create, row.key(), None, Some(row)),
            Change::Update(Some(old), new) if old.key() != new.key() => {
                self.emit(Change::Delete(old))?;
                self.emit(Change::Create(new))
            }
            Change::Update(old, new) => self.event(Operation::Update, new.key(), old, Some(new)),
            Change::Delete(row) => {
                self.event(Operation::Delete, row.key(), Some(row), None)?;
                match row.key() {
                    Some(key) if self.tombstones => self.record(Some(key), None::<()>),
                    _ => Ok(()),
                }
            }
            Change::Truncate => self.event(Operation::Truncate, None, None, None),
        }
    }

    fn event(
        &mut self,
        op: Operation,
        key: Option<Key<'_>>,
        before: Option<Row<'_>>,
        after: Option<Row<'_>>,
    ) -> Result<(), Error> {
        let now = Utc::now();
        let value = Envelope {
            before,
            after,
            source: self.source,
            transaction: None,
            op,
            ts_ms: now.timestamp_millis(),
            ts_us: now.timestamp_micros(),
            ts_ns: now.timestamp_nanos_opt(),
        };
        self.record(key, Some(value))
    }

    fn record(&mut self, key: Option<Key<'_>>, value: Option<impl Serialize>) -> Result<(), Error> {
        serde_json::to_writer(&mut *self.out, &Record { topic: &self.table.topic, key, value })?;
        Ok(self.out.write_all(b"\n")?)
    }
}

#[cfg(test)]
mod tests {
    use allocation_counter::measure;

    use super::{Change, Emitter, Lsn, Offset, Row, Source, Table};
    use crate::config::Config;
    use crate::kind::Kind;
    use crate::pgoutput::{Frame, Message};
    use crate::table::{Column, Field};

    const CONFIG: &str =
        "topic.prefix=t\ndatabase.hostname=h\ndatabase.user=u\ndatabase.dbname=d\n";
    const OFFSET: Offset = Offset::starting(Lsn(9), 7, 5);

    fn table(config: &Config, kinds: &[(Kind, bool)]) -> Table {
        let column = |(at, kind): (usize, &(Kind, bool))| Column {
            name: format!("c{at}").into(),
            visible: true,
            field: Some(Field::new(*kind, true, None, config).expect("field")),
        };
        Table {
            schema: "public".into(),
            name: "a".into(),
            topic: "t.public.a".into(),
            columns: kinds.iter().enumerate().map(column).collect(),
            keys: [0].into(),
        }
    }

    fn insert(values: &[&str]) -> Vec<u8> {
        let count = u16::try_from(values.len()).expect("count").to_be_bytes();
        let mut bytes = [&b"w"[..], &[0; 24], b"I\0\0\0\x01N", &count].concat();
        for value in values {
            bytes.push(b't');
            bytes.extend(u32::try_from(value.len()).expect("length").to_be_bytes());
            bytes.extend(value.as_bytes());
        }
        bytes
    }

    #[test]
    fn an_event_uses_no_heap() {
        let config = Config::parse(CONFIG).expect("config");
        let (kinds, values): (Vec<_>, Vec<_>) = [
            ((Kind::Int, false), "42"),
            ((Kind::Text, false), "quote \" and \n"),
            ((Kind::Double, false), "1.5"),
            ((Kind::Numeric { scale: Some(2) }, false), "-12345.67"),
            ((Kind::Numeric { scale: None }, false), "1.50"),
            ((Kind::Bytes, false), "\\x00ff10"),
            ((Kind::TimestampTz { width: Some(6) }, false), "2024-01-02 03:04:05.6+00"),
            ((Kind::Timestamp { millis: false }, false), "2024-01-02 03:04:05.6"),
            ((Kind::TimeTz, false), "03:04:05+02"),
            ((Kind::Interval, false), "1 day 02:03:04"),
            ((Kind::Point, false), "(1,2)"),
            ((Kind::Box, false), "(3,4),(1,2)"),
            ((Kind::Money, false), "$1,234.50"),
            ((Kind::Hstore, false), "\"a\"=>\"1\""),
            ((Kind::Text, true), "{a,\"b\\\"c\",NULL}"),
        ]
        .into_iter()
        .unzip();
        let table = table(&config, &kinds);
        let bytes = insert(&values);
        let mut out = Vec::with_capacity(8192);
        let heap = measure(|| {
            let Ok(Frame::Wal { message: Message::Insert { new, .. }, .. }) =
                Frame::try_from(bytes.as_slice())
            else {
                return;
            };
            let source = Source::new(&config, &table, &OFFSET);
            let row = Row { table: &table, config: &config, tuple: new, old: None };
            let mut emitter = Emitter { out: &mut out, table: &table, source, tombstones: true };
            emitter.emit(Change::Create(row)).expect("event");
        });
        assert!(out.ends_with(b"}}\n"));
        assert_eq!(heap.count_total, 0);
    }
}
