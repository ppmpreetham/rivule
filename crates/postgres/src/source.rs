use pg_walstream::Lsn;
use rivule_core::{Metadata, Schema, SnapshotRecord, Type, serialize_text, source};
use serde::{Serialize, Serializer};

use super::config::Config;
use super::offset::{Offset, entries};

source! {
    #[derive(Debug, Clone, Copy)]
    pub struct Source<'a>("io.debezium.connector.postgresql.Source") {
        version: &'static str => Schema::from(Type::String),
        connector: &'static str => Schema::from(Type::String),
        name: &'a str => Schema::from(Type::String),
        ts_ms: i64 => Schema::from(Type::Int64),
        snapshot: SnapshotRecord => SnapshotRecord::schema(),
        db: &'a str => Schema::from(Type::String),
        sequence: Sequence => Schema::from(Type::String).optional(),
        ts_us: i64 => Schema::from(Type::Int64).optional(),
        ts_ns: i64 => Schema::from(Type::Int64).optional(),
        schema: &'a str => Schema::from(Type::String),
        table: &'a str => Schema::from(Type::String),
        xid as "txId": Option<u64> => Schema::from(Type::Int64).optional(),
        lsn: Lsn => Schema::from(Type::Int64).optional(),
        xmin: Option<u32> => Schema::from(Type::Int64).optional(),
        origin: Option<&'a str> => Schema::from(Type::String).optional(),
        origin_lsn: Option<Lsn> => Schema::from(Type::Int64).optional(),
    }
    sizing |source| {
        let (commit, xmin) = (source.sequence.commit.is_some(), source.xmin.is_some());
        let snapshot = source.snapshot != SnapshotRecord::False;
        (entries(commit, xmin, snapshot), if snapshot { 0 } else { 61 })
    }
    metadata |source| {
        Metadata {
            millis: Some(source.ts_ms),
            transaction: source.xid,
            incremental: source.snapshot == SnapshotRecord::Incremental,
        }
    }
    unset |source| {
        if source.snapshot == SnapshotRecord::False { &["snapshot"] } else { &[] }
    }
    cloud ["name", "lsn", "txId", "sequence"]
}

#[derive(Debug, Clone, Copy)]
pub struct Sequence {
    commit: Option<Lsn>,
    lsn: Lsn,
}

impl Serialize for Sequence {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let lsn = self.lsn.0;
        match self.commit {
            Some(commit) => {
                serialize_text(&format_args!(r#"["{}","{lsn}"]"#, commit.0), serializer)
            }
            None => serialize_text(&format_args!(r#"[null,"{lsn}"]"#), serializer),
        }
    }
}

impl<'a> Source<'a> {
    pub const CONNECTOR: &'static str = "postgresql";

    pub fn new(config: &'a Config, (schema, table): (&'a str, &'a str), offset: &Offset) -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION"),
            connector: Self::CONNECTOR,
            name: &config.topic_prefix,
            ts_ms: offset.micros.div_euclid(1000),
            snapshot: SnapshotRecord::False,
            db: &config.database,
            sequence: Sequence { commit: offset.commit, lsn: offset.lsn },
            ts_us: offset.micros,
            ts_ns: offset.micros * 1000,
            schema,
            table,
            xid: offset.xid,
            lsn: offset.lsn,
            xmin: offset.xmin,
            origin: None,
            origin_lsn: None,
        }
    }

    pub const fn with_origin(self, name: &'a str, lsn: Lsn) -> Self {
        if name.is_empty() {
            self
        } else {
            Self { origin: Some(name), origin_lsn: Some(lsn), ..self }
        }
    }
}
