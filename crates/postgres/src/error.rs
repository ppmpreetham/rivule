use std::io;

use pg_walstream::{Lsn, ReplicationError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot write events or offsets")]
    Io(#[from] io::Error),
    #[error("cannot encode an event")]
    Json(#[from] serde_json::Error),
    #[error("a query failed")]
    Query(#[from] tokio_postgres::Error),
    #[error("the replication connection failed")]
    Replication(#[from] ReplicationError),
    #[error("the configuration is not valid")]
    Config(#[from] serde_java_properties::de::Error),
    #[error("a filter is not a valid pattern")]
    Filter(#[from] regex::Error),
    #[error(
        "the slot is at {slot}, after the saved offset {offset}: changes between them are lost"
    )]
    SlotAhead { slot: Lsn, offset: Lsn },
    #[error("the catalog connection is closed")]
    Disconnected,
    #[error("a replication message is malformed")]
    Malformed,
    #[error("publication {0} does not exist and its automatic creation is disabled")]
    NoPublication(Box<str>),
    #[error("no table matches the filters for publication {0}")]
    NoTables(Box<str>),
}
