use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Operation {
    #[serde(rename = "r")]
    Read,
    #[serde(rename = "c")]
    Create,
    #[serde(rename = "u")]
    Update,
    #[serde(rename = "d")]
    Delete,
    #[serde(rename = "t")]
    Truncate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotRecord {
    #[default]
    False,
    First,
    FirstInDataCollection,
    True,
    LastInDataCollection,
    Last,
}

#[derive(Debug, Serialize)]
pub struct Envelope<R, S> {
    pub before: Option<R>,
    pub after: Option<R>,
    pub source: S,
    pub transaction: Option<()>,
    pub op: Operation,
    pub ts_ms: i64,
    pub ts_us: i64,
    pub ts_ns: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct Record<'a, K, V> {
    pub topic: &'a str,
    pub key: Option<K>,
    pub value: Option<V>,
}
