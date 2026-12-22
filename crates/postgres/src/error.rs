use pg_walstream::{Lsn, ReplicationError};
use rivule_client::is_temporary_state;
use tokio_postgres::error::SqlState;

const AUTHORIZATION: &str = "28";
const LOST: [&str; 2] = ["08", "57"];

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
    #[error(
        "'debezium.shutdown.after.snapshot' requires 'debezium.source.snapshot.mode=initial_only'"
    )]
    AfterSnapshot,
    #[error(
        "'debezium.shutdown.after.snapshot' requires 'debezium.shutdown.on.completion=true', otherwise the process keeps running after the engine stops"
    )]
    AfterSnapshotCompletion,
    #[error("Failed to start replication stream at {0}")]
    NotStarted(Lsn, #[source] Box<Self>),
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
    #[error(
        "the slot {0} does not exist, but an offset was saved: use snapshot.mode=when_needed to read the tables again"
    )]
    NoSlot(Box<str>),
    #[error("{0}.include.list and {0}.exclude.list cannot be used together")]
    BothLists(&'static str),
    #[error("the publication or the replication slot cannot be prepared")]
    Setup(#[source] Box<Self>),
    #[error("the connector was stopped during a write")]
    Stopped,
    #[error("the catalog connection is closed")]
    Disconnected,
    #[error(transparent)]
    Signal(#[from] rivule_signal::Error),
    #[error("the table does not exist or is not captured")]
    NoTable,
    #[error("the table has no primary key, or the surrogate key is not one of its columns")]
    NoKey,
    #[error("Column '{0}' not found in result set for table '{1}'")]
    NoColumn(Box<str>, Box<str>),
    #[error("a replication message is malformed")]
    Malformed,
    #[error("publication {0} does not exist and its automatic creation is disabled")]
    NoPublication(Box<str>),
    #[error("no table matches the filters for publication {0}")]
    NoTables(Box<str>),
    #[error("unknown option {0}")]
    Option(Box<str>),
    #[error(
        "message.key.columns: {0:?} has an invalid format (expecting '<table>:<column>,<column>;...')"
    )]
    KeyColumns(Box<str>),
    #[error("java.security.NoSuchAlgorithmException: {0} MessageDigest not available")]
    Algorithm(Box<str>),
    #[error("Cannot create field because of field name duplication {0}")]
    Duplicate(Box<str>),
}

impl Error {
    pub(super) fn code(&self) -> Option<SqlState> {
        match self {
            Self::Query(error) => error.code().map(|code| SqlState::from_code(code.code())),
            Self::Replication(error) => {
                error.sqlstate().map(|code| SqlState::from_code(code.as_str()))
            }
            _ => None,
        }
    }

    pub(super) fn setup(self) -> Self {
        match self.code() {
            Some(code) if !is_temporary_state(code.code()) => Self::Setup(Box::new(self)),
            _ => self,
        }
    }

    pub(super) fn skips_table(&self) -> bool {
        matches!(self, Self::NoTable | Self::NoKey)
            || matches!(self, Self::Query(_))
                && self.code().is_some_and(|code| {
                    let lost = LOST.iter().any(|class| code.code().starts_with(class));
                    code == SqlState::QUERY_CANCELED || !lost
                })
    }

    #[must_use]
    pub fn is_retriable(&self) -> bool {
        let database = match self {
            Self::Replication(error) => !matches!(error, ReplicationError::Config(_)),
            Self::Query(_) | Self::Disconnected => true,
            Self::Engine(error) => error.is_temporary(),
            _ => false,
        };
        database
            && self.code().is_none_or(|code| {
                !code.code().starts_with(AUTHORIZATION)
                    && code != SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE
            })
    }
}
