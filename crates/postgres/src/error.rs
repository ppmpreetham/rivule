use pg_walstream::{Lsn, ReplicationError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Engine(#[from] rivule_engine::Error),
    #[error("cannot describe a default value")]
    Json(#[from] serde_json::Error),
    #[error("cannot read a TLS certificate or key")]
    Certificate(#[from] std::io::Error),
    #[error("the TLS settings cannot be used")]
    Tls(#[from] native_tls::Error),
    #[error("{0} is not a PEM file")]
    NotPem(Box<str>),
    #[error("database.sslcert and database.sslkey must be set together")]
    Identity,
    #[error("database.sslmode={0} needs database.sslrootcert")]
    NoRoot(&'static str),
    #[error("a query failed")]
    Query(#[from] tokio_postgres::Error),
    #[error("the replication connection failed")]
    Replication(#[from] ReplicationError),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("a filter is not a valid pattern")]
    Filter(#[from] regex::Error),
    #[error(
        "the slot is at {slot}, after the saved offset {offset}: changes between them are lost"
    )]
    SlotAhead { slot: Lsn, offset: Lsn },
    #[error("the connector was stopped during a write")]
    Stopped,
    #[error("the catalog connection is closed")]
    Disconnected,
    #[error("a replication message is malformed")]
    Malformed,
    #[error("publication {0} does not exist and its automatic creation is disabled")]
    NoPublication(Box<str>),
    #[error("no table matches the filters for publication {0}")]
    NoTables(Box<str>),
}
