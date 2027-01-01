use std::error::Error as _;
use std::fmt::{self, Display, Formatter};
use std::io::{self, ErrorKind};
use std::iter::successors;

use pg_walstream::{Lsn, ReplicationError};
use rivule_signal::Mark;
use tokio_postgres::error::{DbError, ErrorPosition, SqlState};

use super::replication::Failure;
use super::tls::Error as TlsError;
use super::wire::Retry;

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
        "'debezium.shutdown.after.snapshot' requires 'debezium.source.snapshot.mode=initial_only', but the snapshot mode is '{0}'"
    )]
    AfterSnapshot(Box<str>),
    #[error(
        "'debezium.shutdown.after.snapshot' supports a single task, but 'debezium.source.tasks.max' is {0}"
    )]
    AfterSnapshotTasks(i32),
    #[error(
        "'debezium.shutdown.after.snapshot' supports a single database, but 'debezium.source.database.names' is '{0}'"
    )]
    AfterSnapshotDatabases(Box<str>),
    #[error("SRCFG00029: Expected an integer value, got \"{0}\"")]
    TasksMax(Box<str>),
    #[error("java.lang.IllegalArgumentException")]
    TasksNotPositive,
    #[error(
        "'debezium.shutdown.after.snapshot' requires 'debezium.shutdown.on.completion=true', otherwise the process keeps running after the engine stops"
    )]
    AfterSnapshotCompletion,
    #[error("Failed to start replication stream at {0}{hint}", hint = if *.1 { DISTINCT_SLOT } else { "" })]
    NotStarted(Lsn, bool, #[source] Box<Self>),
    #[error(
        "Cannot start streaming from replication slot '{0}' because prerequisite state is not met: {cause}",
        cause = Pgjdbc(.1)
    )]
    Prerequisite(Box<str>, #[source] Box<Self>),
    #[error("Failed to start replication stream due to a non-retriable error")]
    Permanent(#[source] Box<Self>),
    #[error("An exception occurred in the change event producer. This connector will be stopped.")]
    Producer(#[source] Box<Self>),
    #[error("The maximum number of restart retries has been reached")]
    Restarts(#[source] Box<Self>),
    #[error("a query failed")]
    Query(#[from] tokio_postgres::Error),
    #[error("the replication connection failed")]
    Replication(#[from] Failure),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("a filter is not a valid pattern")]
    Filter(#[source] rivule_engine::Error),
    #[error(transparent)]
    Unmatched(rivule_engine::Error),
    #[error(
        "The connector is trying to read change stream starting at {0}, but this is no longer available on the server. Reconfigure the connector to use a snapshot mode when needed."
    )]
    Unavailable(Box<str>),
    #[error("Unable to get last available log position")]
    LogPosition(#[source] Box<Self>),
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
    #[error("Column '{0}' not found in result set '{1}' for table '{2}'")]
    NoColumn(Box<str>, Box<str>, Box<str>),
    #[error("a replication message is malformed")]
    Malformed,
    #[error("Publication autocreation is disabled, please create one and restart the connector.")]
    NoPublication,
    #[error(
        "A logical publication for all tables named '{0}' for plugin 'PGOUTPUT' and database '{1}' is already active on the server and can not be altered. If you need to exclude some tables or include only specific subset, please recreate the publication with necessary configuration or let plugin recreate it by dropping existing publication. Otherwise please change the 'publication.autocreate.mode' property to 'all_tables'."
    )]
    AllTables(Box<str>, Box<str>),
    #[error("a log sequence number cannot be read")]
    Position(#[from] ReplicationError),
    #[error("no table matches the filters for publication {0}")]
    NoTables(Box<str>),
    #[error("unknown option {0}")]
    Option(Box<str>),
    #[error("java.security.NoSuchAlgorithmException: {0} MessageDigest not available")]
    Algorithm(Box<str>),
    #[error("java.util.NoSuchElementException: No value present (column {0})")]
    Unscaled(Box<str>),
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
    #[error("{0}")]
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
    #[error("{0}")]
    Timescale(&'static str, #[source] Box<Self>),
    #[error("TimescaleDB extension is not installed")]
    NoTimescale,
    #[error("Unable to parse TimescaleDB version '{0}'")]
    TimescaleVersion(Box<str>),
    #[error("{0}")]
    Backoff(&'static str),
    #[error(
        "The connector previously stopped while taking a snapshot, but now the connector is configured to never allow snapshots. Reconfigure the connector to use snapshots initially or when needed."
    )]
    StoppedSnapshot,
    #[error("{}", Pgjdbc(.0))]
    Jdbc(#[source] Box<Self>),
    #[error(transparent)]
    Chained(Box<Self>),
    #[error("Unable to refresh toastable columns mapping")]
    Toastable(#[source] Box<Self>),
}

pub(super) struct Pgjdbc<'e>(pub(super) &'e Error);

impl Display for Pgjdbc<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        fn line(
            formatter: &mut Formatter<'_>,
            name: &str,
            part: Option<impl Display>,
        ) -> fmt::Result {
            part.map_or(Ok(()), |part| write!(formatter, "\n  {name}: {part}"))
        }
        match self.0 {
            Error::Query(error) if let Some(server) = error.as_db_error() => {
                write!(formatter, "{}: {}", server.severity(), server.message())?;
                line(formatter, "Detail", server.detail())?;
                line(formatter, "Hint", server.hint())?;
                let position = match server.position() {
                    Some(ErrorPosition::Original(position)) => Some(position),
                    _ => None,
                };
                line(formatter, "Position", position)?;
                line(formatter, "Where", server.where_())
            }
            Error::Replication(error) if let Some(server) = error.server() => {
                write!(formatter, "{}: {}", server.severity, server.message)?;
                line(formatter, "Detail", server.detail.as_deref())?;
                line(formatter, "Hint", server.hint.as_deref())?;
                line(formatter, "Where", server.place.as_deref())
            }
            Error::Replication(error) => write!(formatter, "{error}"),
            error => write!(formatter, "{error}"),
        }
    }
}

fn lost(error: &tokio_postgres::Error) -> bool {
    let causes = successors(error.source(), |&cause| cause.source());
    let mut io = causes.filter_map(|cause| cause.downcast_ref::<io::Error>());
    error.is_closed() || io.any(|cause| LOST_IO.contains(&cause.kind()))
}

impl Retry for Error {
    fn refused(&self) -> bool {
        self.code() == Some(SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    }

    fn failed_io(&self) -> bool {
        match self {
            Self::Replication(failure) => failure.failed_io(),
            Self::Query(error) => {
                error.is_closed()
                    || error.source().is_some_and(<dyn std::error::Error>::is::<io::Error>)
            }
            _ => false,
        }
    }

    fn timed_out(&self) -> bool {
        matches!(self, Self::Replication(failure) if failure.timed_out())
    }
}

impl Error {
    pub(super) fn code(&self) -> Option<SqlState> {
        match self {
            Self::Query(error) => error.code().map(|code| SqlState::from_code(code.code())),
            Self::Replication(error) => error.sqlstate(),
            _ => None,
        }
    }

    fn server_message(&self) -> Option<&str> {
        match self {
            Self::Replication(error) => error.server().map(|error| &*error.message),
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

    pub(super) fn startable(self, slot: &str) -> Result<Self, Self> {
        match self.code() {
            Some(code) if code == SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE => {
                Err(Self::Prerequisite(slot.into(), Box::new(self)))
            }
            Some(code) if code.code().starts_with(AUTHORIZATION) => {
                Err(Self::Permanent(Box::new(self)))
            }
            _ => Ok(self),
        }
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

    pub(super) fn jdbc(self) -> Self {
        match self {
            Self::Query(_) | Self::Replication(_) | Self::QueryTimeout => {
                Self::Jdbc(Box::new(self))
            }
            Self::SlotTimeout(_) => Self::Chained(Box::new(self)),
            error => error,
        }
    }

    pub(super) fn timed_out(&self) -> bool {
        self.code().is_some_and(|code| {
            code == SqlState::QUERY_CANCELED || code == SqlState::LOCK_NOT_AVAILABLE
        })
    }

    pub(super) fn setup(self, existing: bool) -> Self {
        match self {
            Self::Setup(_) | Self::SlotFailed(..) => self,
            Self::PublicationTimeout(cause) if !existing => {
                Self::PublicationTimeout(Box::new(Self::Setup(cause)))
            }
            error if !existing && error.is_retriable() => Self::Setup(Box::new(error)),
            error => error,
        }
    }

    pub(super) const fn ends_read(&self) -> bool {
        matches!(*self, Self::NoColumn(..) | Self::RowSize)
            || matches!(*self, Self::KeyLength(found, keys) if found > keys)
    }

    pub(super) fn skips_table(&self) -> bool {
        matches!(
            self,
            Self::NoTable
                | Self::NoKey
                | Self::KeyLength(..)
                | Self::Watermark(..)
                | Self::NoColumn(..)
                | Self::RowSize
        ) || matches!(self, Self::Query(_))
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
            Self::Replication(_) | Self::Query(_) | Self::Disconnected | Self::Position(_) => true,
            Self::Engine(error) => error.is_temporary(),
            Self::Timescale(_, error) => match &**error {
                Self::Query(error) => lost(error),
                Self::Replication(Failure::Io(error)) => LOST_IO.contains(&error.kind()),
                _ => false,
            },
            Self::NotStarted(_, _, error)
            | Self::PublicationTimeout(error)
            | Self::Toastable(error) => {
                return error.is_retriable();
            }
            Self::Jdbc(error) => {
                return matches!(**error, Self::QueryTimeout) || error.is_retriable();
            }
            Self::Chained(error) => {
                return match &**error {
                    Self::SlotTimeout(cause) => cause.is_retriable(),
                    error => error.is_retriable(),
                };
            }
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
    use pg_walstream::Lsn;
    use rivule_signal::Mark;

    use super::super::replication::{Failure, Server};
    use super::Error;

    #[test]
    fn a_slot_in_use_hints_at_distinct_slot_names() {
        let failed = |message: &str| {
            let server = Server { message: message.into(), ..Server::default() };
            Error::Replication(Failure::Server(Box::new(server))).not_started(Lsn(16)).to_string()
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
    fn a_stopping_producer_failure_is_wrapped_like_java_error_handler() {
        let error = Error::Producer(Box::new(Error::Disconnected));
        assert_eq!(
            error.to_string(),
            "An exception occurred in the change event producer. This connector will be stopped."
        );
        let cause = std::error::Error::source(&error).map(ToString::to_string);
        assert_eq!(cause.as_deref(), Some("the catalog connection is closed"));
        assert!(!error.is_retriable());
    }

    #[test]
    fn used_up_restarts_wrap_the_last_error_like_java() {
        let error = Error::Restarts(Box::new(Error::Disconnected));
        assert_eq!(error.to_string(), "The maximum number of restart retries has been reached");
        let cause = std::error::Error::source(&error).map(ToString::to_string);
        assert_eq!(cause.as_deref(), Some("the catalog connection is closed"));
        assert!(!error.is_retriable());
    }

    #[test]
    fn a_failed_slot_creation_is_wrapped_like_java() {
        let failed = |code: &str, message: &str| {
            let server = Server { message: message.into(), code: code.into(), ..Server::default() };
            Error::Replication(Failure::Server(Box::new(server))).slot_failed()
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
    }

    fn server(code: &str, message: &str) -> Error {
        let server = Server {
            severity: "ERROR".into(),
            code: code.into(),
            message: message.into(),
            detail: Some("the slot was invalidated".into()),
            hint: None,
            place: None,
        };
        Error::Replication(Failure::Server(Box::new(server)))
    }

    #[test]
    fn a_stream_start_fails_fast_on_states_java_never_retries() {
        let invalidated = server("55000", "cannot read from logical replication slot \"s\"")
            .startable("s")
            .err()
            .map(|error| (error.to_string(), error.is_retriable()));
        assert_eq!(
            invalidated,
            Some((
                "Cannot start streaming from replication slot 's' because prerequisite state is not met: ERROR: cannot read from logical replication slot \"s\"\n  Detail: the slot was invalidated".into(),
                false
            ))
        );
        let refused = server("28000", "no pg_hba.conf entry").startable("s").err();
        let refused = refused.map(|error| (error.to_string(), error.is_retriable()));
        assert_eq!(
            refused,
            Some(("Failed to start replication stream due to a non-retriable error".into(), false))
        );
        assert!(server("42704", "missing").startable("s").is_ok());
    }

    #[test]
    fn a_stream_that_did_not_start_is_retried_like_its_cause() {
        let busy =
            server("55006", "replication slot \"s\" is active for PID 7").not_started(Lsn(16));
        assert!(busy.is_retriable());
        let seek = Error::Seek(Lsn(16), "s".into(), "behind".into()).not_started(Lsn(16));
        assert!(!seek.is_retriable());
        let timeout = Error::PublicationTimeout(Box::new(server("57014", "canceled")));
        assert!(timeout.is_retriable());
    }

    #[test]
    fn an_unreadable_or_lost_log_position_stops_the_connector_like_java() {
        let unread = Error::LogPosition(Box::new(server("08006", "lost")));
        assert_eq!(unread.to_string(), "Unable to get last available log position");
        assert!(!unread.is_retriable());
        let lost = Error::Unavailable("PostgresOffsetContext []".into());
        assert!(!lost.is_retriable());
        assert_eq!(
            lost.to_string(),
            "The connector is trying to read change stream starting at PostgresOffsetContext [], but this is no longer available on the server. Reconfigure the connector to use a snapshot mode when needed."
        );
    }

    #[test]
    fn publication_errors_are_retried_only_for_an_existing_slot() {
        let lost = || server("08006", "lost");
        assert!(lost().setup(true).is_retriable());
        let created = lost().setup(false);
        assert!(matches!(created, Error::Setup(_)) && !created.is_retriable());
        let denied = server("42501", "denied").setup(false);
        assert!(matches!(denied, Error::Setup(_)) && !denied.is_retriable());
        let refused = server("28000", "refused").setup(false);
        assert!(matches!(refused, Error::Replication(_)) && !refused.is_retriable());
        let timeout = || Error::PublicationTimeout(Box::new(server("57014", "canceled")));
        let created = timeout().setup(false);
        assert!(matches!(created, Error::PublicationTimeout(_)) && !created.is_retriable());
        assert!(timeout().setup(true).is_retriable());
    }

    #[test]
    fn a_failed_slot_setup_at_stream_start_is_wrapped_like_jdbc_connection_exception() {
        let lost = server("08006", "lost").jdbc();
        assert_eq!(lost.to_string(), "ERROR: lost\n  Detail: the slot was invalidated");
        assert!(matches!(lost, Error::Jdbc(_)) && lost.is_retriable());
        let denied = server("42501", "permission denied to create replication slot").jdbc();
        assert!(matches!(denied, Error::Jdbc(_)) && denied.is_retriable());
        let refused = server("28000", "no pg_hba.conf entry").jdbc();
        assert!(!refused.is_retriable());
        let timeout = Error::SlotTimeout(Box::new(server("57014", "canceled")));
        assert!(!timeout.is_retriable());
        let timeout = timeout.jdbc();
        assert!(timeout.is_retriable());
        assert!(timeout.to_string().starts_with("Creation of replication slot failed; query"));
        assert!(matches!(Error::NoValidSlot.jdbc(), Error::NoValidSlot));
        assert!(!Error::Malformed.jdbc().is_retriable());
        let negative = Error::QueryTimeout.jdbc();
        assert!(matches!(negative, Error::Jdbc(_)) && negative.is_retriable());
        assert_eq!(negative.to_string(), Error::QueryTimeout.to_string());
    }

    #[test]
    fn a_failed_watermark_gives_the_table_up() {
        let lost = Error::Watermark(Mark::Open, Box::new(Error::Disconnected));
        assert!(lost.skips_table() && lost.is_lost() && !lost.is_retriable());
        let missing = Error::Watermark(Mark::Close, Box::new(Error::NoTable));
        assert!(missing.skips_table() && !missing.is_lost());
    }

    #[test]
    fn errors_java_throws_outside_its_chunk_catch_end_the_read() {
        let unknown = Error::NoColumn("g".into(), "id, g".into(), "s.t".into());
        assert!(unknown.skips_table() && unknown.ends_read() && !unknown.is_lost());
        assert!(Error::KeyLength(3, 2).ends_read() && Error::KeyLength(3, 2).skips_table());
        assert!(!Error::KeyLength(1, 2).ends_read() && Error::KeyLength(1, 2).skips_table());
        assert!(Error::RowSize.ends_read() && Error::RowSize.skips_table());
        assert!(!Error::NoKey.ends_read() && !Error::NoTable.ends_read());
    }
}
