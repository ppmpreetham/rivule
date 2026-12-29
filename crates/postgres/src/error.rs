use std::error::Error as _;
use std::io::{self, ErrorKind};
use std::iter::successors;

use pg_walstream::{Lsn, ReplicationError};
use rivule_client::is_temporary_state;
use rivule_signal::Mark;
use tokio_postgres::error::{DbError, SqlState};

use super::tls::Error as TlsError;

const AUTHORIZATION: &str = "28";
const DISTINCT_SLOT: &str = "; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each.";
const LOST: [&str; 2] = ["08", "57"];
const LOST_IO: [ErrorKind; 10] = [
    ErrorKind::ConnectionRefused,
    ErrorKind::ConnectionReset,
    ErrorKind::ConnectionAborted,
    ErrorKind::NotConnected,
    ErrorKind::BrokenPipe,
    ErrorKind::UnexpectedEof,
    ErrorKind::TimedOut,
    ErrorKind::AddrNotAvailable,
    ErrorKind::HostUnreachable,
    ErrorKind::NetworkUnreachable,
];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Engine(#[from] rivule_engine::Error),
    #[error("cannot describe a default value")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Tls(#[from] TlsError),
    #[error(
        "'debezium.shutdown.after.snapshot' requires 'debezium.source.snapshot.mode=initial_only'"
    )]
    AfterSnapshot,
    #[error(
        "'debezium.shutdown.after.snapshot' requires 'debezium.shutdown.on.completion=true', otherwise the process keeps running after the engine stops"
    )]
    AfterSnapshotCompletion,
    #[error("Failed to start replication stream at {0}{hint}", hint = if *.1 { DISTINCT_SLOT } else { "" })]
    NotStarted(Lsn, bool, #[source] Box<Self>),
    #[error("a query failed")]
    Query(#[from] tokio_postgres::Error),
    #[error("the replication connection failed")]
    Replication(#[from] ReplicationError),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("a filter is not a valid pattern")]
    Filter(#[from] regex::Error),
    #[error(
        "the slot keeps changes only from {slot}, after the saved offset {offset}: changes between them are lost"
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
    #[error("{0}")]
    Converting(Box<str>),
    #[error("the connector was stopped during a write")]
    Stopped,
    #[error("the catalog connection is closed")]
    Disconnected,
    #[error(transparent)]
    Signal(#[from] rivule_signal::Error),
    #[error("{0}")]
    SignalTable(Box<str>),
    #[error("the {0:?} watermark cannot be written to the signal table")]
    Watermark(Mark, #[source] Box<Self>),
    #[error("the table does not exist or is not captured")]
    NoTable,
    #[error("the table has no primary key, or the surrogate key is not one of its columns")]
    NoKey,
    #[error("the stored chunk position has {0} values for {1} key columns")]
    KeyLength(usize, usize),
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
    #[error("java.security.NoSuchAlgorithmException: {0} MessageDigest not available")]
    Algorithm(Box<str>),
    #[error("Invalid SchemaBuilder call: doc has already been set (column {0})")]
    Documented(Box<str>),
    #[error("java.lang.IndexOutOfBoundsException: Index {0} out of bounds for length {0}")]
    Bounds(usize),
    #[error(
        "java.lang.NullPointerException: Cannot invoke \"String.toUpperCase(java.util.Locale)\" because the return value of \"io.debezium.relational.Column.typeName()\" is null"
    )]
    Untyped,
    #[error("Cannot create field because of field name duplication {0}")]
    Duplicate(Box<str>),
    #[error("Unable to find {0} snapshot lock mode. Please check your configuration.")]
    LockMode(Box<str>),
    #[error(
        "Data row is smaller than a column index, internal schema representation is probably out of sync with real database schema"
    )]
    RowSize,
    #[error("Query timeout must be a value greater than or equals to 0.")]
    QueryTimeout,
    #[error("integer overflow")]
    Overflow,
    #[error(
        "Replication slot '{0}' has been invalidated by PostgreSQL and cannot be used for streaming. Drop the slot and run a new snapshot to resume."
    )]
    Invalidated(Box<str>),
    #[error(
        "Unable to obtain valid replication slot. Make sure there are no long-running transactions running in parallel as they may hinder the allocation of the replication slot when starting this connector"
    )]
    NoValidSlot,
    #[error("{}", super::identity::entries(.0))]
    IdentityValues(Box<str>),
    #[error(
        "Cannot seek to the last known offset '{0}' on replication slot '{1}'. Error from server: {2}"
    )]
    Seek(Lsn, Box<str>, Box<str>),
    #[error("{0} in snapshot.select.statement.overrides is not a valid table name")]
    TableName(Box<str>),
    #[error(
        "LSN flush operation timed out for LSN '{0}'. Task is configured to fail on timeout as configured by lsn.flush.timeout.action configuration."
    )]
    FlushTimeout(Lsn),
    #[error(
        "Creation of replication slot failed; query to create replication slot timed out, please make sure that there are no long running queries on the database."
    )]
    SlotTimeout(#[source] Box<Self>),
    #[error(
        "Creation of publication failed: query to create/update publication timed out, please make sure that there are no maintenance activities going on the database end."
    )]
    PublicationTimeout(#[source] Box<Self>),
    #[error("Creation of replication slot failed{hint}", hint = if *.0 { DISTINCT_SLOT } else { "" })]
    SlotFailed(bool, #[source] Box<Self>),
    #[error("the creation of replication slot '{0}' did not stop after it was cancelled")]
    SlotStuck(Box<str>),
    #[error("{0}")]
    Timescale(&'static str, #[source] Box<Self>),
    #[error("TimescaleDB extension is not installed")]
    NoTimescale,
    #[error("Unable to parse TimescaleDB version '{0}'")]
    TimescaleVersion(Box<str>),
    #[error("{0}")]
    Backoff(&'static str),
}

fn lost(error: &tokio_postgres::Error) -> bool {
    let causes = successors(error.source(), |&cause| cause.source());
    let mut io = causes.filter_map(|cause| cause.downcast_ref::<io::Error>());
    error.is_closed() || io.any(|cause| LOST_IO.contains(&cause.kind()))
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

    fn server_message(&self) -> Option<&str> {
        match self {
            Self::Replication(error) => error.server_error().map(|error| error.message.as_str()),
            Self::Query(error) => error.as_db_error().map(DbError::message),
            _ => None,
        }
    }

    pub(super) fn not_started(self, at: Lsn) -> Self {
        let in_use = self
            .server_message()
            .and_then(|message| message.split_once("replication slot "))
            .is_some_and(|(_, rest)| rest.contains(" is active"));
        Self::NotStarted(at, in_use, Box::new(self))
    }

    pub(super) fn slot_failed(self) -> Self {
        if !matches!(
            self,
            Self::Query(_) | Self::Replication(_) | Self::Malformed | Self::QueryTimeout
        ) {
            return self;
        }
        let exists =
            self.server_message().is_some_and(|message| message.contains("already exists"));
        Self::SlotFailed(exists, Box::new(self))
    }

    pub(super) fn timed_out(&self) -> bool {
        self.code().is_some_and(|code| {
            code == SqlState::QUERY_CANCELED || code == SqlState::LOCK_NOT_AVAILABLE
        })
    }

    pub(super) fn setup(self) -> Self {
        match self.code() {
            Some(code) if !is_temporary_state(code.code()) => Self::Setup(Box::new(self)),
            _ => self,
        }
    }

    pub(super) fn skips_table(&self) -> bool {
        matches!(self, Self::NoTable | Self::NoKey | Self::KeyLength(..) | Self::Watermark(..))
            || matches!(self, Self::Query(_))
                && self.code().is_some_and(|code| {
                    let lost = LOST.iter().any(|class| code.code().starts_with(class));
                    code == SqlState::QUERY_CANCELED || !lost
                })
    }

    pub(super) fn is_lost(&self) -> bool {
        match self {
            Self::Watermark(_, error) => error.is_lost(),
            Self::Query(_) => !self.skips_table(),
            Self::Disconnected => true,
            _ => false,
        }
    }

    #[must_use]
    pub fn is_retriable(&self) -> bool {
        let database = match self {
            Self::Replication(error) => !matches!(error, ReplicationError::Config(_)),
            Self::Query(_) | Self::Disconnected | Self::SlotStuck(_) => true,
            Self::Engine(error) => error.is_temporary(),
            Self::Timescale(_, error) => matches!(&**error, Self::Query(error) if lost(error)),
            _ => false,
        };
        database
            && self.code().is_none_or(|code| {
                !code.code().starts_with(AUTHORIZATION)
                    && code != SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE
            })
    }
}

#[cfg(test)]
mod tests {
    use pg_walstream::{Lsn, ReplicationError, ServerError};
    use rivule_signal::Mark;

    use super::Error;

    #[test]
    fn a_slot_in_use_hints_at_distinct_slot_names() {
        let failed = |message: &str| {
            let mut server = ServerError::default();
            server.message = message.into();
            let error = ReplicationError::Protocol("failed".into(), Some(Box::new(server)));
            Error::Replication(error).not_started(Lsn(16)).to_string()
        };
        assert_eq!(
            failed("replication slot \"s\" is active for PID 7"),
            "Failed to start replication stream at 0/10; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each."
        );
        assert_eq!(
            failed("replication slot \"s\" does not exist"),
            "Failed to start replication stream at 0/10"
        );
    }

    #[test]
    fn a_failed_slot_creation_is_wrapped_like_java() {
        let failed = |code: &str, message: &str| {
            let mut server = ServerError::default();
            (server.message, server.code) = (message.into(), code.parse().ok());
            let error = ReplicationError::Protocol("failed".into(), Some(Box::new(server)));
            Error::Replication(error).slot_failed()
        };
        assert_eq!(
            failed("42710", "replication slot \"s\" already exists").to_string(),
            "Creation of replication slot failed; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each."
        );
        let other = failed("42501", "permission denied to create replication slot");
        assert_eq!(other.to_string(), "Creation of replication slot failed");
        assert!(!other.is_retriable());
        let lost = failed("08006", "lost");
        assert_eq!(lost.to_string(), "Creation of replication slot failed");
        assert!(!lost.is_retriable());
        let negative = Error::QueryTimeout.slot_failed();
        assert!(matches!(negative, Error::SlotFailed(false, _)));
        assert!(matches!(Error::Overflow.slot_failed(), Error::Overflow));
        assert!(matches!(Error::SlotStuck("s".into()).slot_failed(), Error::SlotStuck(_)));
    }

    #[test]
    fn a_failed_watermark_gives_the_table_up() {
        let lost = Error::Watermark(Mark::Open, Box::new(Error::Disconnected));
        assert!(lost.skips_table() && lost.is_lost() && !lost.is_retriable());
        let missing = Error::Watermark(Mark::Close, Box::new(Error::NoTable));
        assert!(missing.skips_table() && !missing.is_lost());
    }
}
