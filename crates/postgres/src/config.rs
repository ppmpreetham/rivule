use std::num::{NonZeroU32, NonZeroU64};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use postgres_protocol::escape::escape_identifier;
use regex::Regex;
use rivule_config::{
    Entries, Properties, any_case, flag, java_int, java_split, java_trim, split_patterns,
};
use rivule_core::{
    JavaOrder, Operation, identifier_parts, java_compare, java_hash, java_zone, java_zone_offset,
    table_id,
};
use rivule_engine::{Engine, Expression, Problems};
use rivule_signal::{Selects, Settings};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};

use super::catalog::{Endpoint, Usage};
use super::error::Error;
use super::identity::Identities;
use super::session::Delays;
use super::slot::{Flush, FlushTimeout, Mismatch};
use super::timescale;
use super::tls::{self, Raw, keys};

const SOURCE: &str = "debezium.source.";
const DATABASE: &str = "debezium.source.database.";
const DRIVER: &str = "debezium.source.driver.";
const MAPPED: [&str; 2] = ["column.mask.", "column.truncate."];
const OVERRIDES: &str = "snapshot.select.statement.overrides";
const OVERRIDE: &str = "snapshot.select.statement.overrides.";
const HEARTBEAT: &str = "debezium.source.heartbeat.interval.ms";
const METADATA: &str = "debezium.source.provide.transaction.metadata";
const LOCK_NAME: &str = "snapshot.locking.mode.custom.name";
const EMPTY_LOCK_NAME: &str = "snapshot.locking.mode.custom.name cannot be empty when snapshot.locking.mode 'custom' is defined";
const NON_NEGATIVE_LONG: &str = "A non-negative long value is expected";
const NON_NEGATIVE_INT: &str = "An non-negative integer is expected";
const POLL_INTERVAL: &str = "poll.interval.ms";
const POLL_MILLIS: u32 = 500;
const POLL_CAPPED: u32 = 5000;
const POSITIVE_INT: &str = "A positive, non-zero integer value is expected";
const POSITIVE_LONG: &str = "A positive, non-zero long value is expected";
const VALIDATION_TIMEOUT: &str = "connection.validation.timeout.ms";
const SYSTEM_TABLES: [&str; 1] = ["spatial_ref_sys"];
const SYSTEM_SCHEMAS: [&str; 2] = ["pg_catalog", "information_schema"];

static SESSION_OPTIONS: LazyLock<[String; 2]> = LazyLock::new(|| {
    [java_zone(), java_zone_offset()].map(|zone| {
        format!(
            "-c datestyle=ISO -c intervalstyle=postgres -c timezone={zone} -c bytea_output=hex \
             -c lc_monetary=C"
        )
    })
});
static OFFSET_ZONE: AtomicBool = AtomicBool::new(false);

pub fn session_options() -> &'static str {
    &SESSION_OPTIONS[usize::from(OFFSET_ZONE.load(Ordering::Relaxed))]
}

pub fn offset_session(offset: bool) -> bool {
    java_zone() != java_zone_offset() && OFFSET_ZONE.swap(offset, Ordering::Relaxed) != offset
}

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(rename = "connector.class")]
    _class: Option<Class>,
    #[serde(rename = "plugin.name", default, deserialize_with = "any_case")]
    _plugin: Plugin,
    #[serde(rename = "topic.prefix")]
    pub topic_prefix: String,
    #[serde(rename = "database.hostname")]
    pub host: String,
    #[serde(rename = "database.port", default = "default::port")]
    pub port: u16,
    #[serde(rename = "database.user")]
    pub user: String,
    #[serde(rename = "database.password", default)]
    pub password: String,
    #[serde(rename = "database.dbname")]
    pub database: String,
    #[serde(skip)]
    pub tls: tls::Settings,
    #[serde(skip)]
    pub timescale: Box<[timescale::Settings]>,
    #[serde(rename = "slot.name", default = "default::slot")]
    pub slot: String,
    #[serde(rename = "publication.name", default = "default::publication")]
    pub publication: String,
    #[serde(rename = "publication.autocreate.mode", default, deserialize_with = "any_case")]
    pub autocreate: Autocreate,
    #[serde(rename = "snapshot.mode", default, deserialize_with = "any_case")]
    snapshot: SnapshotMode,
    #[serde(
        rename = "snapshot.mode.configuration.based.snapshot.data",
        default,
        deserialize_with = "flag"
    )]
    snapshot_data: bool,
    #[serde(
        rename = "snapshot.mode.configuration.based.start.stream",
        default,
        deserialize_with = "flag"
    )]
    snapshot_stream: bool,
    #[serde(
        rename = "snapshot.mode.configuration.based.snapshot.on.data.error",
        default,
        deserialize_with = "flag"
    )]
    snapshot_on_error: bool,
    #[serde(rename = "snapshot.mode.configuration.based.snapshot.schema", default)]
    _snapshot_schema: String,
    #[serde(rename = "snapshot.mode.configuration.based.snapshot.on.schema.error", default)]
    _snapshot_on_schema_error: String,
    #[serde(rename = "snapshot.delay.ms", default)]
    snapshot_delay: i64,
    #[serde(rename = "snapshot.fetch.size")]
    fetch_size: Option<i32>,
    #[serde(rename = "snapshot.select.statement.overrides")]
    overridden: Option<String>,
    #[serde(skip)]
    overrides: Selects,
    #[serde(skip)]
    unparsed: Option<Box<str>>,
    #[serde(rename = "snapshot.include.collection.list")]
    snapshot_include: Option<String>,
    #[serde(rename = "snapshot.max.threads", default = "default::max_threads")]
    max_threads: i32,
    #[serde(rename = "snapshot.isolation.mode", default, deserialize_with = "any_case")]
    pub isolation: Isolation,
    #[serde(rename = "snapshot.locking.mode", default, deserialize_with = "any_case")]
    locking: Locking,
    #[serde(rename = "snapshot.locking.mode.custom.name", default)]
    lock_name: String,
    #[serde(rename = "snapshot.lock.timeout.ms", default = "default::lock_timeout")]
    pub lock_timeout: i64,
    #[serde(rename = "snapshot.tables.order.by.row.count", default, deserialize_with = "any_case")]
    row_order: RowOrder,
    #[serde(rename = "errors.max.retries", default = "default::retries")]
    pub max_retries: i64,
    #[serde(rename = "errors.retry.delay.initial.ms")]
    retry_initial: Option<String>,
    #[serde(rename = "errors.retry.delay.max.ms")]
    retry_max: Option<String>,
    #[serde(skip)]
    pub backoff: Delays,
    #[serde(rename = "slot.failover", default, deserialize_with = "flag")]
    pub failover: bool,
    #[serde(rename = "slot.drop.on.stop", default, deserialize_with = "flag")]
    pub drop_slot: bool,
    #[serde(rename = "slot.stream.params", default)]
    pub stream_params: String,
    #[serde(rename = "lsn.flush.timeout.ms", default = "default::flush_timeout")]
    flush_timeout: i64,
    #[serde(rename = "lsn.flush.timeout.action", default, deserialize_with = "any_case")]
    pub flush_timeout_action: FlushTimeout,
    #[serde(
        rename = "internal.create.slot.command.timeout",
        default = "default::slot_command_timeout"
    )]
    slot_command_timeout: i64,
    #[serde(
        rename = "internal.wal.search.warning.interval.ms",
        default = "default::search_warning_interval"
    )]
    search_warning_interval: i64,
    #[serde(rename = "publish.via.partition.root", default, deserialize_with = "flag")]
    pub via_partition_root: bool,
    #[serde(rename = "schema.refresh.mode", default, deserialize_with = "any_case")]
    schema_refresh: SchemaRefresh,
    #[serde(rename = "xmin.fetch.interval.ms", default)]
    xmin_interval: i64,
    #[serde(rename = "replica.identity.autoset.values")]
    identity_values: Option<String>,
    #[serde(skip)]
    pub identities: Option<Identities>,
    #[serde(rename = "lsn.flush.mode", default, deserialize_with = "some_case")]
    flush_mode: Option<Flush>,
    #[serde(rename = "flush.lsn.source", default, deserialize_with = "some_flag")]
    flushes_source: Option<bool>,
    #[serde(skip)]
    pub flush: Flush,
    #[serde(rename = "offset.mismatch.strategy", default, deserialize_with = "some_case")]
    mismatch_strategy: Option<Mismatch>,
    #[serde(
        rename = "internal.slot.seek.to.known.offset.on.start",
        default,
        deserialize_with = "some_flag"
    )]
    seeks_offset: Option<bool>,
    #[serde(skip)]
    pub mismatch: Mismatch,
    #[serde(rename = "database.shutdown.drain.timeout.ms", default)]
    drain_timeout: i64,
    #[serde(rename = "connection.validation.timeout.ms", default = "default::validation_timeout")]
    pub validation_timeout: i64,
    #[serde(skip)]
    pub drain: Option<Duration>,
    #[serde(rename = "slot.max.retries", default = "default::slot_retries")]
    pub slot_retries: u32,
    #[serde(rename = "slot.retry.delay.ms", default = "default::slot_delay")]
    pub slot_delay: u64,
    #[serde(rename = "retriable.restart.connector.wait.ms", default = "default::restart_wait")]
    pub restart_wait: NonZeroU64,
    #[serde(rename = "database.query.timeout.ms", default = "default::query_timeout")]
    pub query_timeout: u32,
    #[serde(rename = "heartbeat.action.query")]
    pub heartbeat_query: Option<String>,
    #[serde(rename = "message.prefix.include.list")]
    message_include: Option<String>,
    #[serde(rename = "message.prefix.exclude.list")]
    message_exclude: Option<String>,
    #[serde(rename = "signal.data.collection")]
    signal: Option<String>,
    #[serde(skip)]
    signal_parts: Option<Vec<String>>,
    #[serde(
        rename = "signal.data.collection.validation.enabled",
        default,
        deserialize_with = "flag"
    )]
    validates_signal: bool,
    #[serde(skip)]
    pub signals: Settings,
    #[serde(skip)]
    pub exit_after_snapshot: bool,
    #[serde(rename = "tasks.max")]
    tasks: Option<String>,
    #[serde(rename = "database.names")]
    database_names: Option<String>,
    #[serde(skip)]
    pub shutdown_on_completion: bool,
    #[serde(rename = "read.only", default, deserialize_with = "flag")]
    pub read_only: bool,
    #[serde(rename = "incremental.snapshot.chunk.size", default = "default::chunk_size")]
    pub chunk_size: NonZeroU32,
    #[serde(
        rename = "incremental.snapshot.watermarking.strategy",
        default,
        deserialize_with = "any_case"
    )]
    pub watermarks: Watermarks,
    #[serde(rename = "incremental.snapshot.allow.schema.changes", default)]
    _allow_schema_changes: String,
    #[serde(rename = "status.update.interval.ms", default = "default::status_interval")]
    pub status_interval: u64,
    #[serde(rename = "poll.interval.ms")]
    poll_interval: Option<String>,
    #[serde(rename = "skipped.operations")]
    skipped: Option<Skipped>,
    #[serde(rename = "decimal.handling.mode", default, deserialize_with = "any_case")]
    pub decimal: DecimalMode,
    #[serde(rename = "binary.handling.mode", default, deserialize_with = "any_case")]
    pub binary: BinaryMode,
    #[serde(rename = "interval.handling.mode", default, deserialize_with = "any_case")]
    pub interval: IntervalMode,
    #[serde(rename = "time.precision.mode", default, deserialize_with = "any_case")]
    pub time: TimeMode,
    #[serde(rename = "hstore.handling.mode", default, deserialize_with = "any_case")]
    pub hstore: HstoreMode,
    #[serde(rename = "include.schema.comments", default, deserialize_with = "flag")]
    pub comments: bool,
    #[serde(rename = "money.fraction.digits", default = "default::money_fraction_digits")]
    money_fraction_digits: i64,
    #[serde(rename = "unavailable.value.placeholder", default = "default::placeholder")]
    pub placeholder: String,
    #[serde(rename = "schema.include.list")]
    schema_include: Option<String>,
    #[serde(rename = "schema.exclude.list")]
    schema_exclude: Option<String>,
    #[serde(rename = "table.include.list")]
    table_include: Option<String>,
    #[serde(rename = "table.exclude.list")]
    table_exclude: Option<String>,
    #[serde(rename = "column.include.list")]
    column_include: Option<String>,
    #[serde(rename = "column.exclude.list")]
    column_exclude: Option<String>,
    #[serde(rename = "column.propagate.source.type")]
    propagate_columns: Option<String>,
    #[serde(rename = "datatype.propagate.source.type")]
    propagate_types: Option<String>,
    #[serde(rename = "message.key.columns")]
    key_columns: Option<String>,
    #[serde(
        rename = "event.converting.failure.handling.mode",
        default,
        deserialize_with = "any_case"
    )]
    pub converting: Converting,
    #[serde(rename = "include.unknown.datatypes", default, deserialize_with = "flag")]
    pub unknown_types: bool,
    #[serde(
        rename = "table.ignore.builtin",
        default = "default::enabled",
        deserialize_with = "flag"
    )]
    ignore_builtin: bool,
    #[serde(skip)]
    mappers: Vec<Mapper>,
}

mod default {
    use std::num::{NonZeroU32, NonZeroU64};

    pub const fn validation_timeout() -> i64 {
        60_000
    }

    pub const fn chunk_size() -> NonZeroU32 {
        const { NonZeroU32::new(1024).expect("not zero") }
    }

    pub const fn max_threads() -> i32 {
        1
    }

    pub const fn lock_timeout() -> i64 {
        10_000
    }

    pub const fn retries() -> i64 {
        -1
    }

    pub const fn slot_retries() -> u32 {
        6
    }

    pub const fn slot_delay() -> u64 {
        10_000
    }

    pub const fn restart_wait() -> NonZeroU64 {
        const { NonZeroU64::new(10_000).expect("not zero") }
    }

    pub const fn flush_timeout() -> i64 {
        30_000
    }

    pub const fn slot_command_timeout() -> i64 {
        90
    }

    pub const fn search_warning_interval() -> i64 {
        60_000
    }

    pub const fn query_timeout() -> u32 {
        600_000
    }

    pub const fn status_interval() -> u64 {
        10_000
    }

    pub const fn port() -> u16 {
        5432
    }

    pub fn slot() -> String {
        "debezium".into()
    }

    pub fn publication() -> String {
        "dbz_publication".into()
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn money_fraction_digits() -> i64 {
        2
    }

    pub fn placeholder() -> String {
        "__debezium_unavailable_value".into()
    }
}

#[derive(Debug, Deserialize)]
enum Class {
    #[serde(rename = "io.debezium.connector.postgresql.PostgresConnector")]
    Postgres,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Plugin {
    #[default]
    Pgoutput,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "String")]
pub struct Skipped(Vec<Operation>);

impl TryFrom<String> for Skipped {
    type Error = String;

    fn try_from(codes: String) -> Result<Self, String> {
        let operation = |code: &str| match code.trim().to_lowercase().as_str() {
            "c" => Ok(Operation::Create),
            "u" => Ok(Operation::Update),
            "d" => Ok(Operation::Delete),
            "t" => Ok(Operation::Truncate),
            _ => Err(format!("unknown operation code {code:?}")),
        };
        if codes.trim().eq_ignore_ascii_case("none") {
            return Ok(Self(Vec::new()));
        }
        codes.split(',').map(operation).collect::<Result<_, _>>().map(Self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Autocreate {
    #[default]
    AllTables,
    Filtered,
    NoTables,
    Disabled,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SchemaRefresh {
    #[default]
    ColumnsDiff,
    ColumnsDiffExcludeUnchangedToast,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotMode {
    Always,
    #[default]
    Initial,
    InitialOnly,
    NoData,
    WhenNeeded,
    ConfigurationBased,
}

impl SnapshotMode {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Initial => "initial",
            Self::InitialOnly => "initial_only",
            Self::NoData => "no_data",
            Self::WhenNeeded => "when_needed",
            Self::ConfigurationBased => "configuration_based",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    #[default]
    Serializable,
    RepeatableRead,
    ReadCommitted,
    ReadUncommitted,
}

impl Isolation {
    #[must_use]
    pub const fn begin(self) -> &'static str {
        match self {
            Self::Serializable => "BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE",
            Self::RepeatableRead => "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            Self::ReadCommitted => "BEGIN ISOLATION LEVEL READ COMMITTED, READ ONLY",
            Self::ReadUncommitted => "BEGIN ISOLATION LEVEL READ UNCOMMITTED, READ ONLY",
        }
    }

    #[must_use]
    pub const fn is_consistent(self) -> bool {
        matches!(self, Self::Serializable | Self::RepeatableRead)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Locking {
    Shared,
    #[default]
    None,
    Custom,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowOrder {
    Ascending,
    Descending,
    #[default]
    Disabled,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Watermarks {
    #[default]
    InsertInsert,
    InsertDelete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reads {
    Never,
    Once,
    Always,
}

#[derive(Debug, Clone, Copy)]
pub struct Policy {
    pub reads: Reads,
    pub streams: bool,
    pub recovers: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecimalMode {
    #[default]
    Precise,
    Double,
    String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Converting {
    Skip,
    #[default]
    Warn,
    Fail,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinaryMode {
    #[default]
    Bytes,
    Base64,
    Hex,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalMode {
    #[default]
    Numeric,
    String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeMode {
    #[default]
    Adaptive,
    AdaptiveTimeMicroseconds,
    Isostring,
    Connect,
    Microseconds,
    Nanoseconds,
    Structured,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HstoreMode {
    #[default]
    Json,
    Map,
}

fn some_case<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    any_case(deserializer).map(Some)
}

fn some_flag<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    flag(deserializer).map(Some)
}

fn deprecated<T>(chosen: Option<T>, old: Option<bool>, names: [&str; 2], map: fn(bool) -> T) -> T
where
    T: Default,
{
    let [old_name, name] = names;
    chosen
        .or_else(|| {
            old.map(|value| {
                tracing::warn!(
                    "Property '{old_name}' is deprecated and replaced by '{name}' and will be removed in a future build."
                );
                map(value)
            })
        })
        .unwrap_or_default()
}

fn drain(millis: i64, flush: Flush, status: u64) -> Option<Duration> {
    let millis = u64::try_from(millis).ok().filter(|&millis| millis > 0)?;
    if flush == Flush::Manual {
        tracing::warn!(
            "Ignoring 'database.shutdown.drain.timeout.ms' because 'lsn.flush.mode' is 'manual'; the connector does not confirm LSNs to the server in this mode"
        );
        return None;
    }
    if millis <= status {
        tracing::warn!(
            "'database.shutdown.drain.timeout.ms' ({millis} ms) is not greater than 'status.update.interval.ms' ({status} ms); the drain can end only by timeout, so it does not confirm the last processed commit LSN"
        );
    }
    Some(Duration::from_millis(millis))
}

fn server_flag(text: &str) -> bool {
    let words = ["true", "1", "yes", "y", "on", "ja", "j", "si", "sim", "oui"];
    words.iter().any(|word| text.trim().eq_ignore_ascii_case(word))
}

const HISTORY: &str = "schema.history.internal";
const DDL_FILTER: &str = "internal.schema.history.internal.ddl.filter";

impl Config {
    pub fn reads_toastable(&self) -> bool {
        self.schema_refresh == SchemaRefresh::ColumnsDiffExcludeUnchangedToast
    }

    pub fn new(properties: &mut Properties) -> Result<Self, Error> {
        let mut problems = Problems::default();
        let config = Self::read(properties, &mut problems)?;
        problems.finish()?;
        Ok(config)
    }

    fn after_snapshot(&self, properties: &Properties, on_completion: bool) -> Option<Error> {
        let set = |key| properties.get(key).filter(|text: &&str| !text.is_empty());
        let channels = set("debezium.source.notification.enabled.channels").unwrap_or_default();
        if !channels.split(',').any(|channel| java_trim(channel) == "sink") {
            tracing::info!(
                "'debezium.shutdown.after.snapshot' is enabled and the source doesn't enable the 'sink' notification channel: the server enabled it, with the internal topic '__debezium-server-snapshot-notifications', to know when the initial snapshot ends. These notifications are not delivered to the sink. Enable the 'sink' channel in 'debezium.source.notification.enabled.channels' to receive them."
            );
        }
        let tasks = match self.tasks.as_deref().map(java_trim).filter(|text| !text.is_empty()) {
            Some(text) => match java_int::<i32>(text) {
                None => return Some(Error::TasksMax(text.into())),
                tasks => tasks,
            },
            None => None,
        };
        let mode = set("debezium.source.snapshot.mode").unwrap_or("initial");
        if !mode.eq_ignore_ascii_case("initial_only") {
            return Some(Error::AfterSnapshot(mode.into()));
        }
        if let Some(tasks) = tasks.filter(|&tasks| tasks > 1) {
            return Some(Error::AfterSnapshotTasks(tasks));
        }
        if let Some(names) = self.database_names.as_deref().filter(|names| !names.is_empty()) {
            let mut named = names.split(',').map(java_trim).filter(|name| !name.is_empty());
            if let Some(first) = named.next()
                && named.any(|name| name != first)
            {
                return Some(Error::AfterSnapshotDatabases(names.into()));
            }
        }
        (!on_completion).then_some(Error::AfterSnapshotCompletion)
    }

    fn task_options(&self) -> Option<Error> {
        let tasks = self.tasks.as_deref().map(java_trim);
        if tasks.and_then(java_int::<i32>).is_some_and(|tasks| tasks < 1) {
            return Some(Error::TasksNotPositive);
        }
        if tasks.is_some_and(|tasks| tasks != "1") {
            tracing::warn!("'tasks.max' is ignored: the Postgres connector always runs one task");
        }
        if self.database_names.is_some() {
            tracing::warn!(
                "'database.names' is ignored: the Postgres connector reads 'database.dbname'"
            );
        }
        None
    }

    pub fn read(properties: &mut Properties, problems: &mut Problems) -> Result<Self, Error> {
        let tls_keys: Vec<String> = keys().collect();
        let mut shared =
            [&Engine::SHARED[..], &Settings::OPTIONS, &MAPPED, &[OVERRIDE, HISTORY, DDL_FILTER]]
                .concat();
        shared.extend(tls_keys.iter().map(String::as_str));
        let config: Self = properties.lenient(SOURCE, &shared)?;
        if let Some(list) =
            config.key_columns.as_deref().filter(|list| !key_entries(list).is_valid())
        {
            problems.report("message.key.columns", key_entries(list));
        }
        let locking = match (config.locking, config.lock_name.as_str()) {
            (Locking::Custom, "") => {
                problems.invalid(LOCK_NAME, EMPTY_LOCK_NAME);
                Locking::None
            }
            (Locking::Custom, "shared") => Locking::Shared,
            (Locking::Custom, "none" | "no_locking_support") => Locking::None,
            (Locking::Custom, name) => {
                problems.refuse(Error::LockMode(name.into()));
                Locking::None
            }
            (locking, _) => locking,
        };
        let overrides = config.overridden.as_deref().map(|list| overrides(properties, list));
        config.check_ranges(problems);
        if config.poll_millis().is_some_and(|millis| millis > POLL_CAPPED) {
            tracing::warn!(
                "The value for {POLL_INTERVAL} is bigger than the maximum allowed value: {POLL_CAPPED}. Using the maximum allowed value instead."
            );
        }
        let backoff = Delays::read(config.retry_initial.as_deref(), config.retry_max.as_deref());
        let identities = config.identity_values.as_deref().map(Identities::new).transpose();
        let identities = problems.check("replica.identity.autoset.values", identities).flatten();
        let flush = deprecated(
            config.flush_mode,
            config.flushes_source,
            ["flush.lsn.source", "lsn.flush.mode"],
            Flush::from_source,
        );
        flush.announce();
        let mismatch = deprecated(
            config.mismatch_strategy,
            config.seeks_offset,
            ["internal.slot.seek.to.known.offset.on.start", "offset.mismatch.strategy"],
            Mismatch::from_seek,
        );
        mismatch.announce();
        let drain = drain(config.drain_timeout, flush, config.status_interval);
        let mappers = mappers(properties);
        let flag =
            |key| properties.get(key).filter(|text| !java_trim(text).is_empty()).map(server_flag);
        let exit_after_snapshot = flag("debezium.shutdown.after.snapshot").unwrap_or(false);
        let shutdown_on_completion = flag("debezium.shutdown.on.completion").unwrap_or(true);
        let shutdown = exit_after_snapshot
            .then(|| config.after_snapshot(properties, shutdown_on_completion))
            .flatten()
            .or_else(|| config.task_options());
        let signals = Settings::new(properties)?;
        let tls = properties.layered::<Raw>(DRIVER, DATABASE, &[])?.try_into()?;
        let timescale = timescale::Settings::all(properties)?;
        let (overrides, unparsed) = match overrides {
            Some(Ok(overrides)) => (overrides, None),
            Some(Err(name)) => (Selects::default(), Some(name)),
            None => (Selects::default(), None),
        };
        let signal_parts = config.signal_collection().and_then(|text| identifier_parts(text).ok());
        let config = Self {
            tls,
            timescale,
            overrides,
            unparsed,
            locking,
            backoff,
            identities,
            flush,
            mismatch,
            drain,
            signal_parts,
            signals,
            exit_after_snapshot,
            shutdown_on_completion,
            mappers,
            ..config
        };
        config.fill_heartbeat(properties);
        config.check_lists(problems);
        match shutdown {
            Some(error) if problems.is_empty() => Err(error),
            _ => Ok(config),
        }
    }

    fn check_ranges(&self, problems: &mut Problems) {
        let ranges = [
            ("snapshot.delay.ms", self.snapshot_delay < 0, NON_NEGATIVE_LONG),
            (
                "snapshot.fetch.size",
                self.fetch_size.is_some_and(i32::is_negative),
                NON_NEGATIVE_INT,
            ),
            ("snapshot.max.threads", self.max_threads < 1, POSITIVE_INT),
            (
                "errors.max.retries",
                i32::try_from(self.max_retries).is_err(),
                "An integer is expected",
            ),
            ("xmin.fetch.interval.ms", self.xmin_interval < 0, NON_NEGATIVE_LONG),
            (
                "lsn.flush.timeout.ms",
                !(1..=i64::from(i32::MAX)).contains(&self.flush_timeout),
                POSITIVE_INT,
            ),
            ("database.shutdown.drain.timeout.ms", self.drain_timeout < 0, NON_NEGATIVE_LONG),
            (VALIDATION_TIMEOUT, self.validation_timeout < 1, POSITIVE_LONG),
            (
                "status.update.interval.ms",
                !(1..=u64::from(i32::MAX.cast_unsigned())).contains(&self.status_interval),
                POSITIVE_INT,
            ),
            (POLL_INTERVAL, self.poll_millis().is_none(), POSITIVE_INT),
            (
                "money.fraction.digits",
                i16::try_from(self.money_fraction_digits).is_err(),
                "A short value is expected",
            ),
        ];
        for (field, _, problem) in ranges.into_iter().filter(|(_, wrong, _)| *wrong) {
            problems.invalid(field, problem);
        }
    }

    fn check_lists(&self, problems: &mut Problems) {
        let pairs = [
            ("schema", &self.schema_include, &self.schema_exclude),
            ("table", &self.table_include, &self.table_exclude),
            ("column", &self.column_include, &self.column_exclude),
            ("message.prefix", &self.message_include, &self.message_exclude),
        ];
        let mut valid = true;
        for (name, include, exclude) in pairs {
            let (exclude_field, include_field) = lists(name);
            valid &= check_patterns(problems, include_field, include.as_deref());
            if given(include.as_deref()).is_some() && given(exclude.as_deref()).is_some() {
                let clash = format!("\"{include_field}\" is already specified");
                problems.invalid(exclude_field, &clash);
                valid = false;
            }
            valid &= check_patterns(problems, exclude_field, exclude.as_deref());
        }
        let lists = [
            ("snapshot.include.collection.list", &self.snapshot_include),
            ("column.propagate.source.type", &self.propagate_columns),
            ("datatype.propagate.source.type", &self.propagate_types),
        ];
        for (field, list) in lists {
            valid &= check_patterns(problems, field, list.as_deref());
        }
        if valid && let Err(error) = self.filters() {
            problems.refuse(error);
        }
    }

    #[must_use]
    pub fn endpoint(&self, usage: Usage) -> Endpoint<'_> {
        Endpoint {
            host: &self.host,
            port: self.port,
            user: &self.user,
            password: Some(&self.password),
            database: &self.database,
            tls: &self.tls,
            usage,
        }
    }

    #[must_use]
    pub const fn snapshot_name(&self) -> &'static str {
        self.snapshot.name()
    }

    #[must_use]
    pub const fn policy(&self) -> Policy {
        let (reads, streams, recovers) = match self.snapshot {
            SnapshotMode::Always => (Reads::Always, true, false),
            SnapshotMode::Initial => (Reads::Once, true, false),
            SnapshotMode::InitialOnly => (Reads::Once, false, false),
            SnapshotMode::NoData => (Reads::Never, true, false),
            SnapshotMode::WhenNeeded => (Reads::Once, true, true),
            SnapshotMode::ConfigurationBased => (
                if self.snapshot_data { Reads::Always } else { Reads::Never },
                self.snapshot_stream,
                self.snapshot_on_error,
            ),
        };
        Policy { reads, streams, recovers }
    }

    #[must_use]
    pub fn money_scale(&self) -> i32 {
        i16::try_from(self.money_fraction_digits).map_or(2, i32::from)
    }

    fn poll_millis(&self) -> Option<u32> {
        let Some(text) = self.poll_interval.as_deref() else { return Some(POLL_MILLIS) };
        java_int(text).filter(|&millis: &u32| millis > 0)
    }

    #[must_use]
    pub fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_millis().unwrap_or(POLL_MILLIS).into())
    }

    #[must_use]
    pub fn xmin_interval(&self) -> Option<Duration> {
        let interval = u64::try_from(self.xmin_interval).ok().filter(|&millis| millis > 0);
        interval.map(Duration::from_millis)
    }

    fn fill_heartbeat(&self, properties: &mut Properties) {
        let set = |key| properties.get(key).map(java_trim).filter(|text| !text.is_empty());
        let interval = set(HEARTBEAT).map_or(Some(0), |text| text.parse::<i64>().ok());
        let metadata = set(METADATA).is_some_and(|text| text.eq_ignore_ascii_case("true"));
        if self.flush == Flush::ConnectorAndDriver && interval == Some(0) && !metadata {
            tracing::warn!(
                "heartbeat.interval.ms was internally set to 600000 ms since lsn.flush.mode=CONNECTOR_AND_DRIVER requires periodic opportunities to propagate LSNs to Kafka. If this behavior is not desired, explicitly set heartbeat.interval.ms to more than 0 or enable provide.transaction.metadata."
            );
            properties.set(HEARTBEAT.into(), "600000".into());
        }
    }

    pub fn overrides(&self) -> Result<&Selects, Error> {
        match &self.unparsed {
            Some(name) => Err(Error::TableName(name.as_ref().into())),
            None => Ok(&self.overrides),
        }
    }

    #[must_use]
    pub const fn locks(&self) -> bool {
        matches!(self.locking, Locking::Shared)
    }

    #[must_use]
    pub const fn row_order(&self) -> RowOrder {
        if self.max_threads > 1 { self.row_order } else { RowOrder::Disabled }
    }

    #[must_use]
    pub fn snapshot_delay(&self) -> u64 {
        u64::try_from(self.snapshot_delay).unwrap_or_default()
    }

    #[must_use]
    pub fn fetch_size(&self) -> u32 {
        self.fetch_size.map_or(10_240, |size| u32::try_from(size).unwrap_or_default())
    }

    #[must_use]
    pub fn signal_table(&self) -> Option<(&str, &str)> {
        match self.signal_parts()? {
            [schema, table] => Some((schema, table)),
            _ => None,
        }
    }

    #[must_use]
    pub fn signal_parts(&self) -> Option<&[String]> {
        self.signal_parts.as_deref()
    }

    #[must_use]
    pub fn signal_collection(&self) -> Option<&str> {
        self.signal.as_deref().map(str::trim).filter(|text| !text.is_empty())
    }

    #[must_use]
    pub fn validates_signal_table(&self) -> bool {
        self.validates_signal
            && self.snapshot != SnapshotMode::InitialOnly
            && self.signals.reads_source()
    }

    #[must_use]
    pub fn watermark_table(&self) -> Option<(&str, &str)> {
        self.signal_table().filter(|_| !self.read_only && self.signals.reads_source())
    }

    pub fn filters(&self) -> Result<Filters<'_>, Error> {
        Ok(Filters {
            signal: self.signal_table(),
            ignore_builtin: self.ignore_builtin,
            schemas: Filter::new(
                "schema",
                self.schema_include.as_deref(),
                self.schema_exclude.as_deref(),
            )?,
            tables: Filter::new(
                "table",
                self.table_include.as_deref(),
                self.table_exclude.as_deref(),
            )?,
            columns: Filter::new(
                "column",
                self.column_include.as_deref(),
                self.column_exclude.as_deref(),
            )?,
            messages: Filter::new(
                "message.prefix",
                self.message_include.as_deref(),
                self.message_exclude.as_deref(),
            )?,
            snapshot: self
                .snapshot_include
                .as_deref()
                .filter(|list| !list.trim().is_empty())
                .map(patterns)
                .transpose()
                .map_err(Error::Filter)?,
            mappers: self.rules()?,
            keys: self.key_columns.as_deref().map_or(Ok(Vec::new()), key_patterns)?.into(),
        })
    }

    #[must_use]
    pub fn skips(&self, operation: Operation) -> bool {
        self.skipped
            .as_ref()
            .map_or(operation == Operation::Truncate, |skipped| skipped.0.contains(&operation))
    }

    #[must_use]
    pub fn published(&self) -> Option<impl Iterator<Item = &'static str>> {
        let skipped = self.skipped.as_ref().filter(|skipped| !skipped.0.is_empty())?;
        let kinds = [
            (Operation::Create, "insert"),
            (Operation::Update, "update"),
            (Operation::Delete, "delete"),
            (Operation::Truncate, "truncate"),
        ];
        Some(kinds.into_iter().filter(|(kind, _)| !skipped.0.contains(kind)).map(|(_, name)| name))
    }

    #[must_use]
    pub const fn flush_timeout(&self) -> Duration {
        Duration::from_millis(self.flush_timeout.unsigned_abs())
    }

    pub fn slot_command_timeout(&self) -> Result<Option<Duration>, Error> {
        let seconds = i32::try_from(self.slot_command_timeout).map_err(|_| Error::Overflow)?;
        let seconds = u64::try_from(seconds).map_err(|_| Error::QueryTimeout)?;
        Ok((seconds > 0).then(|| Duration::from_secs(seconds)))
    }

    #[must_use]
    pub const fn statement_timeout(&self) -> i64 {
        self.slot_command_timeout.saturating_mul(1000)
    }

    #[must_use]
    pub fn search_warning_interval(&self) -> Option<Duration> {
        let millis = u64::try_from(self.search_warning_interval).ok();
        millis.filter(|&millis| millis > 0).map(Duration::from_millis)
    }

    fn rules(&self) -> Result<Box<[Rule<'_>]>, Error> {
        let hashed = self.mappers.partition_point(|mapper| mapper.action.rank() < 2);
        let (early, late) = self.mappers.split_at(hashed);
        let propagated = [(&self.propagate_columns, false), (&self.propagate_types, true)];
        let propagated = propagated.into_iter().filter_map(|(list, datatype)| {
            let rule = |columns| Rule { columns, datatype, action: Action::Propagate };
            Some(patterns(list.as_deref()?).map(rule))
        });
        let early = early.iter().map(Mapper::rule);
        early
            .chain(propagated)
            .chain(late.iter().map(Mapper::rule))
            .collect::<Result<_, _>>()
            .map_err(Error::Filter)
    }
}

fn overrides(properties: &Properties, list: &str) -> Result<Selects, Box<str>> {
    let mut selects = Vec::new();
    for table in java_split(list, ',').map(java_trim) {
        let Some(statement) = properties.get(&format!("{SOURCE}{OVERRIDE}{table}")) else {
            tracing::warn!(
                "Detected {OVERRIDES} for {OVERRIDE}{table} but no statement property {table} defined"
            );
            continue;
        };
        if table.is_empty() {
            continue;
        }
        let id = table_id(table).map_err(|unparsed| unparsed.to_string().into_boxed_str())?;
        selects.push((id, java_trim(statement).to_owned()));
    }
    Ok(selects.into_iter().collect())
}

#[derive(Debug)]
struct Mapper {
    columns: String,
    action: Masking,
}

impl Mapper {
    fn rule(&self) -> Result<Rule<'_>, rivule_engine::Error> {
        let action = self.action.borrowed();
        patterns(&self.columns).map(|columns| Rule { columns, datatype: false, action })
    }
}

#[derive(Debug)]
enum Masking {
    Truncate(usize),
    Mask(usize),
    Hash(Hashing),
}

#[derive(Debug)]
pub struct Hashing {
    pub algorithm: String,
    pub salt: String,
    pub v2: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum Action<'c> {
    Truncate(usize),
    Mask(usize),
    Hash(&'c Hashing),
    Propagate,
}

impl Masking {
    const fn borrowed(&self) -> Action<'_> {
        match self {
            Self::Truncate(length) => Action::Truncate(*length),
            Self::Mask(length) => Action::Mask(*length),
            Self::Hash(hashing) => Action::Hash(hashing),
        }
    }

    const fn rank(&self) -> u8 {
        match self {
            Self::Truncate(_) => 0,
            Self::Mask(_) => 1,
            Self::Hash(Hashing { v2: false, .. }) => 2,
            Self::Hash(Hashing { v2: true, .. }) => 3,
        }
    }

    fn parse(key: &str) -> Option<Self> {
        let sized = |prefix| digits(key, prefix).map(|digits| length(key, digits));
        if let Some(length) = sized("column.truncate.to.") {
            return length.map(Self::Truncate);
        }
        if let Some(length) = sized("column.mask.with.") {
            return length.map(Self::Mask);
        }
        let hash = key.strip_prefix("column.mask.hash.");
        let v1 = hash.and_then(|rest| Hashing::parse(rest, false));
        let v2 = || Hashing::parse(hash?.strip_prefix("v2.")?, true);
        let hashing = v1.or_else(v2);
        if hashing.is_none() {
            tracing::warn!(key, "the option fits no column mapper and is ignored");
        }
        hashing.map(Self::Hash)
    }
}

impl Hashing {
    fn parse(rest: &str, v2: bool) -> Option<Self> {
        let (algorithm, salt) =
            rest.split_once('.').filter(|(algorithm, _)| !algorithm.is_empty())?;
        let salt = salt.strip_prefix("with.salt.").filter(|salt| !salt.is_empty())?;
        Some(Self { algorithm: algorithm.to_owned(), salt: salt.to_owned(), v2 })
    }
}

fn length(key: &str, digits: &str) -> Option<usize> {
    let length = digits.parse::<i32>().ok().and_then(|length| usize::try_from(length).ok());
    if length.is_none() {
        tracing::error!(key, digits, "Unexpected value extracted from configuration field");
    }
    length
}

fn digits<'k>(key: &'k str, prefix: &str) -> Option<&'k str> {
    let digits = key.strip_prefix(prefix)?.strip_suffix(".chars")?;
    (!digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())).then_some(digits)
}

fn mappers(properties: &Properties) -> Vec<Mapper> {
    let pairs = properties.pairs(SOURCE).collect::<Vec<_>>();
    let mut order = JavaOrder::default();
    let hashes = pairs.iter().map(|(key, _)| java_hash(key).unwrap_or_default());
    order.sort_by(16, hashes, |left, right| java_compare(pairs[left].0, pairs[right].0));
    let mapped = order
        .order()
        .map(|at| pairs[at])
        .filter(|(key, _)| MAPPED.iter().any(|prefix| key.starts_with(prefix)));
    let mut mappers = mapped
        .filter_map(|(key, value)| {
            let action = Masking::parse(key)?;
            Some(Mapper { columns: java_trim(value).to_owned(), action })
        })
        .collect::<Vec<_>>();
    mappers.sort_by_key(|mapper| mapper.action.rank());
    mappers
}

pub(crate) fn key_entries(list: &str) -> Entries<'_> {
    Entries {
        field: "message.key.columns",
        text: list,
        separator: ';',
        valid: |entry| KEY_PATTERN.is_match(entry),
        expecting: r"^\s*([^:]+):([^:,]+(,[^:,]+)*)\s*$",
    }
}

fn lists(name: &str) -> (&'static str, &'static str) {
    match name {
        "schema" => ("schema.exclude.list", "schema.include.list"),
        "table" => ("table.exclude.list", "table.include.list"),
        "column" => ("column.exclude.list", "column.include.list"),
        _ => ("message.prefix.exclude.list", "message.prefix.include.list"),
    }
}

static KEY_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(KEY_COLUMNS).expect("a valid pattern"));

const KEY_COLUMNS: &str = r"^[\t\n\x0B\x0C\r ]*([^:]+):([^:,]+(,[^:,]+)*)[\t\n\x0B\x0C\r ]*$";

fn key_patterns(list: &str) -> Result<Vec<Patterns>, Error> {
    let tables = java_split(list, ';').filter_map(|segment| segment.split_once(':'));
    let columns = tables.flat_map(|(table, columns)| {
        let columns = columns.split(',');
        columns.map(move |column| format!("{table}.{}", java_trim(column)))
    });
    columns.map(|pattern| patterns(&pattern)).collect::<Result<_, _>>().map_err(Error::Filter)
}

#[derive(Debug)]
pub struct Filters<'c> {
    signal: Option<(&'c str, &'c str)>,
    ignore_builtin: bool,
    schemas: Filter,
    tables: Filter,
    columns: Filter,
    messages: Filter,
    snapshot: Option<Patterns>,
    mappers: Box<[Rule<'c>]>,
    keys: Box<[Patterns]>,
}

#[derive(Debug)]
struct Rule<'c> {
    columns: Patterns,
    datatype: bool,
    action: Action<'c>,
}

#[derive(Debug)]
struct Filter {
    include: Option<Patterns>,
    exclude: Option<Patterns>,
}

#[derive(Debug)]
pub struct Patterns(Box<[Expression]>);

type Matched<T> = Result<T, Error>;

impl Patterns {
    pub fn is_match(&self, text: &str) -> Matched<bool> {
        Ok(self.first(text)?.is_some())
    }

    fn first(&self, text: &str) -> Matched<Option<usize>> {
        for (at, pattern) in self.0.iter().enumerate() {
            if pattern.try_match(text).map_err(Error::Unmatched)? {
                return Ok(Some(at));
            }
        }
        Ok(None)
    }
}

impl Filter {
    fn new(
        name: &'static str,
        include: Option<&str>,
        exclude: Option<&str>,
    ) -> Result<Self, Error> {
        let [include, exclude] = [include, exclude].map(given);
        if include.is_some() && exclude.is_some() {
            return Err(Error::BothLists(name));
        }
        let compile = |list: Option<&str>| list.map(patterns).transpose().map_err(Error::Filter);
        Ok(Self { include: compile(include)?, exclude: compile(exclude)? })
    }

    fn accepts(&self, name: &str) -> Matched<bool> {
        let included = match &self.include {
            Some(set) => set.is_match(name)?,
            None => true,
        };
        let excluded = match &self.exclude {
            Some(set) => set.is_match(name)?,
            None => false,
        };
        Ok(included && !excluded)
    }
}

fn given(list: Option<&str>) -> Option<&str> {
    list.filter(|list| !list.trim().is_empty())
}

fn patterns(list: &str) -> Result<Patterns, rivule_engine::Error> {
    patterns_of([list])
}

pub fn patterns_of<'l>(
    lists: impl IntoIterator<Item = &'l str>,
) -> Result<Patterns, rivule_engine::Error> {
    let patterns = lists.into_iter().flat_map(split_patterns);
    patterns
        .map(|pattern| Expression::whole(&pattern, true))
        .collect::<Result<_, _>>()
        .map(Patterns)
}

fn check_patterns(problems: &mut Problems, field: &'static str, list: Option<&str>) -> bool {
    let Some(error) = list.and_then(invalid_pattern) else { return true };
    let expected = "A comma-separated list of valid regular expressions is expected, but";
    problems.invalid(field, &format!("{expected} {error}"));
    false
}

fn invalid_pattern(list: &str) -> Option<Box<str>> {
    let error = split_patterns(list)
        .into_iter()
        .find_map(|pattern| Expression::whole(&pattern, true).err())?;
    Some(match error {
        rivule_engine::Error::Expression(_, reason) => reason,
        error => error.to_string().into(),
    })
}

pub fn selects(set: &Patterns, schema: &str, table: &str) -> Matched<bool> {
    let quoted = || format!("{}.{}", escape_identifier(schema), escape_identifier(table));
    Ok(set.is_match(&format!("{schema}.{table}"))? || set.is_match(&quoted())?)
}

impl<'c> Filters<'c> {
    pub fn message(&self, prefix: &str) -> Matched<bool> {
        self.messages.accepts(prefix)
    }

    pub fn table(&self, schema: &str, table: &str) -> Matched<bool> {
        let system = self.ignore_builtin
            && (SYSTEM_TABLES.iter().any(|system| system.eq_ignore_ascii_case(table))
                || SYSTEM_SCHEMAS.iter().any(|system| system.eq_ignore_ascii_case(schema))
                || schema.starts_with("pg_temp"));
        Ok(self.is_signal(schema, table)
            || !system
                && self.schemas.accepts(schema)?
                && self.tables.accepts(&format!("{schema}.{table}"))?)
    }

    pub fn snapshots(&self, schema: &str, table: &str) -> Matched<bool> {
        self.snapshot.as_ref().map_or(Ok(true), |set| selects(set, schema, table))
    }

    pub fn is_signal(&self, schema: &str, table: &str) -> bool {
        self.signal == Some((schema, table))
    }

    pub fn rank(&self, name: &str) -> Matched<usize> {
        let Some(include) = &self.tables.include else { return Ok(0) };
        Ok(include.first(name)?.unwrap_or(usize::MAX))
    }

    pub fn action(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        kind: &str,
    ) -> Matched<Option<Action<'c>>> {
        let named = format!("{schema}.{table}.{column}");
        let typed = format!("{schema}.{table}.{kind}");
        for rule in &self.mappers {
            if rule.columns.is_match(if rule.datatype { &typed } else { &named })? {
                return Ok(Some(rule.action));
            }
        }
        Ok(None)
    }

    pub fn key_columns<'n>(
        &self,
        schema: &str,
        table: &str,
        columns: impl Iterator<Item = &'n str>,
    ) -> Matched<Box<[usize]>> {
        let names = columns.map(|column| format!("{schema}.{table}.{column}"));
        let names = names.collect::<Vec<_>>();
        let mut keys = Vec::new();
        for set in &self.keys {
            for (at, name) in names.iter().enumerate() {
                if set.is_match(name)? {
                    keys.push(at);
                }
            }
        }
        Ok(keys.into())
    }

    pub const fn filters_columns(&self) -> bool {
        self.columns.include.is_some() || self.columns.exclude.is_some()
    }

    pub fn column(&self, schema: &str, table: &str, column: &str) -> Matched<bool> {
        self.columns.accepts(&format!("{schema}.{table}.{column}"))
    }
}

#[cfg(test)]
pub fn sample(options: &str) -> Config {
    let required =
        ["topic.prefix=t", "database.hostname=h", "database.user=u", "database.dbname=d"];
    let text = required.map(|option| format!("{SOURCE}{option}\n")).concat() + options;
    Config::new(&mut Properties::parse(&text).expect("properties")).expect("config")
}

#[cfg(test)]
mod tests {
    use tokio_postgres::config::{SslMode, SslNegotiation};

    use rivule_signal::Select;

    use std::time::Duration;

    use super::{
        Action, Config, Converting, DecimalMode, Error, Flush, FlushTimeout, HEARTBEAT, Isolation,
        METADATA, Mismatch, Operation, Properties, RowOrder, TimeMode,
    };
    use crate::session::{Backoff, Delays};

    fn parse(text: &str) -> Result<Config, Error> {
        let text = format!("debezium.source.{}", text.trim().replace('\n', "\ndebezium.source."));
        Config::new(&mut Properties::parse(&text)?)
    }

    const REQUIRED: &str =
        "topic.prefix=t\ndatabase.hostname=h\ndatabase.user=u\ndatabase.dbname=d\n";

    #[test]
    fn shutdown_after_snapshot_is_checked_like_the_server() {
        let checked = |options: &str| {
            let text = format!(
                "debezium.source.{}\ndebezium.shutdown.after.snapshot=true\n{options}",
                REQUIRED.trim().replace('\n', "\ndebezium.source.")
            );
            Properties::parse(&text)
                .map_err(Error::from)
                .and_then(|mut properties| Config::new(&mut properties))
                .err()
                .map(|error| error.to_string())
        };
        let only = "debezium.source.snapshot.mode=initial_only\n";
        assert_eq!(
            checked("").as_deref(),
            Some(
                "'debezium.shutdown.after.snapshot' requires 'debezium.source.snapshot.mode=initial_only', but the snapshot mode is 'initial'"
            )
        );
        assert_eq!(checked("debezium.source.snapshot.mode=INITIAL_ONLY\n"), None);
        assert_eq!(
            checked(&format!("{only}debezium.source.tasks.max=2\n")).as_deref(),
            Some(
                "'debezium.shutdown.after.snapshot' supports a single task, but 'debezium.source.tasks.max' is 2"
            )
        );
        assert_eq!(
            checked(&format!("{only}debezium.source.tasks.max=two\n")).as_deref(),
            Some("SRCFG00029: Expected an integer value, got \"two\"")
        );
        assert_eq!(checked(&format!("{only}debezium.source.tasks.max=1\n")), None);
        assert_eq!(checked(&format!("{only}debezium.source.database.names=d, d,\n")), None);
        assert_eq!(
            checked(&format!("{only}debezium.source.database.names=d,e\n")).as_deref(),
            Some(
                "'debezium.shutdown.after.snapshot' supports a single database, but 'debezium.source.database.names' is 'd,e'"
            )
        );
        assert_eq!(
            checked(&format!("{only}debezium.shutdown.on.completion=false\n")).as_deref(),
            Some(
                "'debezium.shutdown.after.snapshot' requires 'debezium.shutdown.on.completion=true', otherwise the process keeps running after the engine stops"
            )
        );
        assert!(parse(&format!("{REQUIRED}tasks.max=3\ndatabase.names=a,b")).is_ok());
        assert_eq!(
            checked("debezium.source.tasks.max=two\n").as_deref(),
            Some("SRCFG00029: Expected an integer value, got \"two\"")
        );
        assert!(matches!(parse(&format!("{REQUIRED}tasks.max=0")), Err(Error::TasksNotPositive)));
    }

    #[test]
    fn schema_history_keys_are_accepted_as_java() {
        let history = "schema.history.internal.file.filename=h.dat\nschema.history.internal.x=1";
        assert!(parse(&format!("{REQUIRED}{history}")).is_ok());
        assert!(parse(&format!("{REQUIRED}schema.historyx=1")).is_ok());
    }

    #[test]
    fn unknown_options_are_ignored_and_known_ones_checked_like_java() {
        let unknown = "topic.naming.strategy=io.debezium.schema.SchemaTopicNamingStrategy\n\
                       snapshot.max.threads.multiplier=2\nOther=1\n\
                       driver.connectTimeout=5\noffset.flush.timeout.ms=1\nsignal.other=1\n\
                       signal.kafka.other=1\ndatabase.names=a,b\ntasks.max=x";
        assert!(parse(&format!("{REQUIRED}{unknown}")).is_ok());
        assert!(parse(&format!("{REQUIRED}{unknown}\nsnapshot.mode=bogus")).is_err());
        assert!(parse(&format!("{REQUIRED}{unknown}\nsnapshot.delay.ms=x")).is_err());
    }

    #[test]
    fn the_poll_interval_is_a_positive_integer_as_java() {
        let poll = |options: &str| {
            parse(&format!("{REQUIRED}{options}")).map(|config| config.poll_interval())
        };
        assert_eq!(poll("").ok(), Some(Duration::from_millis(500)));
        assert_eq!(poll("poll.interval.ms=9000").ok(), Some(Duration::from_millis(9000)));
        for bad in ["0", "-1", "x", "2147483648"] {
            let error =
                poll(&format!("poll.interval.ms={bad}")).err().map(|error| error.to_string());
            assert!(
                error.is_some_and(|error| error.contains(
                    "The 'poll.interval.ms' value is invalid: A positive, non-zero integer value is expected"
                )),
                "{bad}"
            );
        }
    }

    #[test]
    fn tls_options_come_from_the_database_then_the_driver_prefix() {
        let session = |options: &str| {
            let config = parse(&format!("{REQUIRED}{options}")).expect("config");
            let session = config.tls.load();
            (session.ssl_mode(), session.negotiation())
        };
        let disabled = session("database.sslmode=disable\ndriver.sslmode=require");
        assert!(matches!(disabled, (SslMode::Disable, SslNegotiation::Postgres)));
        let direct = session("driver.sslmode=require\ndriver.sslNegotiation=direct");
        assert!(matches!(direct, (SslMode::Require, SslNegotiation::Direct)));
        let preferred = session("database.sslNegotiation=direct");
        assert!(matches!(preferred, (SslMode::Require, SslNegotiation::Direct)));
        assert!(parse(&format!("{REQUIRED}database.sslnegotiation=direct")).is_ok());
        assert!(parse(&format!("{REQUIRED}driver.connectTimeout=5")).is_ok());
        assert!(parse(&format!("{REQUIRED}database.sslmode=strict")).is_err());
    }

    #[test]
    fn retry_delays_are_read_and_checked_like_the_embedded_engine() {
        let config = parse(&format!("{REQUIRED}errors.retry.delay.initial.ms=7")).expect("config");
        assert_eq!(config.backoff.checked().ok(), Backoff::new(Some("7"), None).ok());
        let delays = |options: &str| {
            let config = parse(&format!("{REQUIRED}{options}")).expect("config");
            config.backoff.checked().err().map(|error| error.to_string())
        };
        let greater = "Maximum delay must be greater than initial delay";
        assert_eq!(delays("errors.retry.delay.initial.ms=10000").as_deref(), Some(greater));
        assert_eq!(delays("errors.retry.delay.max.ms=300").as_deref(), Some(greater));
        let positive = "Initial delay must be positive";
        assert_eq!(delays("errors.retry.delay.initial.ms=0").as_deref(), Some(positive));
        assert_eq!(Delays::default().checked().ok(), Some(Backoff::default()));
        let refused = |options: &str| {
            parse(&format!("{REQUIRED}{options}")).err().map(|error| error.to_string())
        };
        let integer = "Connector configuration is not valid. The 'errors.max.retries' value is invalid: An integer is expected";
        assert_eq!(refused("errors.max.retries=2147483648").as_deref(), Some(integer));
        let short = "Connector configuration is not valid. The 'money.fraction.digits' value is invalid: A short value is expected";
        assert_eq!(refused("money.fraction.digits=32768").as_deref(), Some(short));
        let digits = |options: &str| {
            parse(&format!("{REQUIRED}{options}")).map(|config| config.money_scale()).ok()
        };
        assert_eq!(digits("money.fraction.digits=-32768"), Some(-32768));
        assert_eq!(digits("money.fraction.digits=-1"), Some(-1));
        assert_eq!(digits(""), Some(2));
    }

    #[test]
    fn debezium_keys_are_read() {
        let text = format!(
            "{REQUIRED}decimal.handling.mode=string\ntable.include.list=public\\\\.a, public.b"
        );
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        assert_eq!((config.decimal, config.port), (DecimalMode::String, 5432));
        assert!(
            filters.table("public", "A").expect("matched")
                && filters.table("public", "b").expect("matched")
        );
        assert!(!filters.table("public", "ab").expect("matched"));
    }

    #[test]
    fn postgis_reference_tables_are_system_tables() {
        let config = parse(REQUIRED).expect("config");
        let filters = config.filters().expect("filters");
        assert!(
            !filters.table("public", "spatial_ref_sys").expect("matched")
                && !filters.table("gis", "SPATIAL_REF_SYS").expect("matched")
        );
        assert!(filters.table("public", "spatial_ref").expect("matched"));
        assert!(
            !filters.table("INFORMATION_SCHEMA", "t").expect("matched")
                && !filters.table("pg_temp_3", "t").expect("matched")
        );
        let config = parse(&format!("{REQUIRED}table.ignore.builtin=false")).expect("config");
        let filters = config.filters().expect("filters");
        assert!(
            filters.table("public", "spatial_ref_sys").expect("matched")
                && filters.table("INFORMATION_SCHEMA", "t").expect("matched")
        );
    }

    #[test]
    fn signal_tables_may_be_quoted() {
        let table = |name: &str| {
            let config =
                parse(&format!("{REQUIRED}signal.data.collection={name}")).expect("config");
            config.signal_table().map(|(schema, table)| format!("{schema}|{table}"))
        };
        assert_eq!(table("public.sig").as_deref(), Some("public|sig"));
        assert_eq!(table("\"my s\".\"a.b\"").as_deref(), Some("my s|a.b"));
        assert_eq!(table("public").as_deref(), None);
    }

    #[test]
    fn escaped_commas_stay_in_a_pattern() {
        let text = format!("{REQUIRED}table.include.list=public.t\\\\d{{1\\\\,3}}");
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        assert!(
            filters.table("public", "t123").expect("matched")
                && !filters.table("public", "t1234").expect("matched")
        );
    }

    #[test]
    fn unknown_operation_codes_are_errors() {
        assert!(parse(&format!("{REQUIRED}skipped.operations=C, t")).is_ok());
        assert!(parse(&format!("{REQUIRED}skipped.operations=x")).is_err());
    }

    #[test]
    fn the_first_matching_column_mapper_wins_in_java_order() {
        let text = format!(
            "{REQUIRED}column.mask.hash.v2.MD5.with.salt.a.b=public.t.c\n\
            column.mask.with.3.chars=public.t.c\ncolumn.truncate.to.2.chars=public.t.d\n\
            column.propagate.source.type=public.t.[ef]\n\
            column.mask.hash.SHA-256.with.salt.x=public.t.[eg]"
        );
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        let action = |column| filters.action("public", "T", column, "text").expect("matched");
        assert!(matches!(action("c"), Some(Action::Mask(3))));
        assert!(matches!(action("d"), Some(Action::Truncate(2))));
        assert!(matches!(action("e"), Some(Action::Propagate)));
        let salted =
            |salt: &str| matches!(action("g"), Some(Action::Hash(hash)) if hash.salt == salt);
        assert!(salted("x") && action("h").is_none());
    }

    #[test]
    fn column_mapper_keys_are_checked() {
        for ignored in
            ["column.mask.with.x.chars", "column.mask.hash.MD5.with.salt.", "column.mask.x"]
        {
            let config = parse(&format!("{REQUIRED}{ignored}=public.t.c")).expect("config");
            assert!(
                config
                    .filters()
                    .expect("filters")
                    .action("public", "t", "c", "text")
                    .expect("matched")
                    .is_none()
            );
        }
        let config = parse(&format!("{REQUIRED}column.truncate.to.99999999999.chars=.*"));
        let filters = config.as_ref().map(Config::filters);
        assert!(filters.is_ok_and(|filters| {
            filters.is_ok_and(|filters| {
                filters.action("s", "t", "c", "text").expect("matched").is_none()
            })
        }));
    }

    #[test]
    fn message_keys_follow_the_listed_order() {
        let text = format!("{REQUIRED}message.key.columns=public.t:b, a;public.(.*):c;x.y:a;");
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        let keys =
            filters.key_columns("public", "t", ["a", "b", "c"].into_iter()).expect("matched");
        assert_eq!(&*keys, [1, 0, 2]);
        assert!(filters.key_columns("other", "t", ["a"].into_iter()).expect("matched").is_empty());
        for bad in ["public.t", "", "a:b;;c:d", "a:b,"] {
            assert!(parse(&format!("{REQUIRED}message.key.columns={bad}")).is_err(), "{bad}");
        }
        let error = |list: &str| {
            let text = format!("{REQUIRED}message.key.columns={list}");
            parse(&text).map(drop).map_err(|error| error.to_string())
        };
        let invalid = |part: &str| {
            format!(
                "Connector configuration is not valid. The 'message.key.columns' value is invalid: {part} has an invalid format (expecting '^\\s*([^:]+):([^:,]+(,[^:,]+)*)\\s*$')"
            )
        };
        assert_eq!(error("a:b; c"), Err(invalid(" c")));
        let tail = invalid("y").replace("Connector configuration is not valid. ", "");
        assert_eq!(error("x;a:b;y;"), Err(format!("{} {tail}", invalid("x"))));
    }

    #[test]
    fn snapshot_options_are_read_and_checked() {
        let config = parse(REQUIRED).expect("config");
        assert_eq!((config.snapshot_delay, config.lock_timeout), (0, 10_000));
        assert_eq!(
            (config.isolation, config.locks(), config.row_order()),
            (Isolation::Serializable, false, RowOrder::Disabled)
        );
        let text = format!(
            "{REQUIRED}snapshot.delay.ms=5\nsnapshot.fetch.size=0\nsnapshot.isolation.mode=READ_COMMITTED\n\
            snapshot.locking.mode=Shared\nsnapshot.lock.timeout.ms=-1\nsnapshot.tables.order.by.row.count=descending"
        );
        let config = parse(&text).expect("config");
        assert_eq!((config.snapshot_delay, config.lock_timeout, config.locks()), (5, -1, true));
        assert!(!config.isolation.is_consistent());
        assert_eq!(config.isolation.begin(), "BEGIN ISOLATION LEVEL READ COMMITTED, READ ONLY");
        assert_eq!(config.row_order(), RowOrder::Disabled);
        let threads = parse(&format!("{text}\nsnapshot.max.threads=2")).expect("config");
        assert_eq!(threads.row_order(), RowOrder::Descending);
        for bad in [
            "snapshot.max.threads=0",
            "snapshot.delay.ms=-1",
            "snapshot.fetch.size=-1",
            "snapshot.isolation.mode=snapshot",
            "snapshot.locking.mode=exclusive",
            "snapshot.tables.order.by.row.count=up",
            "snapshot.fetch.size=2147483648",
            "snapshot.max.threads=2147483648",
            "snapshot.delay.ms=9223372036854775808",
        ] {
            assert!(parse(&format!("{REQUIRED}{bad}")).is_err(), "{bad}");
        }
    }

    #[test]
    fn every_invalid_option_is_reported_in_one_error() {
        let text = format!(
            "{REQUIRED}snapshot.delay.ms=-1\nsnapshot.max.threads=0\nlsn.flush.timeout.ms=0\n\
            table.include.list=a\ntable.exclude.list=b\nconnection.validation.timeout.ms=0\n\
            schema.include.list=a\nschema.exclude.list=b\ncolumn.include.list=a\ncolumn.exclude.list=b\n\
            message.prefix.include.list=a\nmessage.prefix.exclude.list=b\nstatus.update.interval.ms=0\n\
            snapshot.locking.mode=custom\n\
            snapshot.locking.mode.custom.name=mine"
        );
        let error = parse(&text).err().map(|error| error.to_string());
        assert_eq!(
            error.as_deref(),
            Some(
                "Connector configuration is not valid. \
                The 'table.exclude.list' value is invalid: \"table.include.list\" is already specified \
                The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected \
                The 'schema.exclude.list' value is invalid: \"schema.include.list\" is already specified \
                The 'snapshot.max.threads' value is invalid: A positive, non-zero integer value is expected \
                The 'lsn.flush.timeout.ms' value is invalid: A positive, non-zero integer value is expected \
                The 'status.update.interval.ms' value is invalid: A positive, non-zero integer value is expected \
                The 'message.prefix.exclude.list' value is invalid: \"message.prefix.include.list\" is already specified \
                The 'column.exclude.list' value is invalid: \"column.include.list\" is already specified \
                The 'connection.validation.timeout.ms' value is invalid: A positive, non-zero long value is expected"
            )
        );
    }

    #[test]
    fn bad_patterns_are_reported_per_field_with_the_other_problems() {
        let text = format!(
            "{REQUIRED}table.include.list=a,(b\ntable.exclude.list=c\nsnapshot.delay.ms=-1\n\
            datatype.propagate.source.type=[x\nsnapshot.include.collection.list=ok\\\\,fine,also"
        );
        let error = parse(&text).err().map(|error| error.to_string()).unwrap_or_default();
        let expected = "A comma-separated list of valid regular expressions is expected, but";
        assert!(
            error.starts_with(&format!(
                "Connector configuration is not valid. The 'table.exclude.list' value is invalid: \"table.include.list\" is already specified \
                The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected \
                The 'table.include.list' value is invalid: {expected} "
            )),
            "{error}"
        );
        let propagated = "The 'datatype.propagate.source.type' value is invalid:";
        assert!(error.contains(&format!("{propagated} {expected} ")), "{error}");
        assert!(!error.contains("snapshot.include.collection.list"), "{error}");
        let mapper = format!("{REQUIRED}column.mask.with.3.chars=(a\nsnapshot.delay.ms=-1");
        let error = parse(&mapper).err().map(|error| error.to_string()).unwrap_or_default();
        assert!(error.starts_with("Connector configuration is not valid. The 'snapshot.delay.ms'"));
        let mapper = parse(&format!("{REQUIRED}column.mask.with.3.chars=(a")).err();
        assert_eq!(
            mapper.map(|error| error.to_string()).as_deref(),
            Some("a filter is not a valid pattern")
        );
    }

    #[test]
    fn filters_take_java_pattern_syntax_and_ascii_case_folding() {
        let list = r"table.include.list=s\\.(?!skip)[a-z]+,(t)\\.\\1x,s\\.ä";
        let config =
            parse(&format!("{REQUIRED}{list}\nmessage.prefix.include.list=a.c")).expect("config");
        let filters = config.filters().expect("filters");
        assert!(
            filters.table("s", "keep").expect("matched")
                && filters.table("S", "KEEP").expect("matched")
        );
        assert!(!filters.table("s", "skip").expect("matched"));
        assert!(
            filters.table("t", "tx").expect("matched")
                && !filters.table("t", "ux").expect("matched")
        );
        assert!(
            filters.table("S", "ä").expect("matched") && !filters.table("s", "Ä").expect("matched")
        );
        assert!(
            filters.message("abc").expect("matched") && !filters.message("a\rc").expect("matched")
        );
    }

    #[test]
    fn a_filter_pattern_that_gives_up_fails_instead_of_not_matching() {
        let list = r"table.exclude.list=s\\.(a|b|ab)*(?=c)";
        let config = parse(&format!("{REQUIRED}{list}")).expect("config");
        let filters = config.filters().expect("filters");
        let error = filters.table("s", &"ab".repeat(30)).err();
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(
            error.contains("(a|b|ab)*(?=c)") && error.contains("could not be matched"),
            "{error}"
        );
        assert!(filters.table("s", "x").is_ok_and(|kept| kept));
    }

    #[test]
    fn custom_lock_modes_find_the_built_in_locks_only() {
        let custom = |name: &str| {
            let text = format!("{REQUIRED}snapshot.locking.mode=custom\n{name}");
            parse(&text).err().map(|error| error.to_string())
        };
        let empty = "Connector configuration is not valid. The 'snapshot.locking.mode.custom.name' value is invalid: snapshot.locking.mode.custom.name cannot be empty when snapshot.locking.mode 'custom' is defined";
        assert_eq!(custom("").as_deref(), Some(empty));
        let missing = "Unable to find mine snapshot lock mode. Please check your configuration.";
        assert_eq!(custom("snapshot.locking.mode.custom.name=mine").as_deref(), Some(missing));
        assert!(parse(&format!("{REQUIRED}snapshot.locking.mode.custom.name=mine")).is_ok());
        let locks = |name: &str| {
            let text = format!(
                "{REQUIRED}snapshot.locking.mode=custom\nsnapshot.locking.mode.custom.name={name}"
            );
            parse(&text).expect("config").locks()
        };
        assert!(locks("shared") && !locks("none") && !locks("no_locking_support"));
        assert!(custom("snapshot.locking.mode.custom.name=Shared").is_some());
        let both = custom("snapshot.locking.mode.custom.name=mine\nsnapshot.delay.ms=-1");
        assert_eq!(
            both.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected"
            )
        );
    }

    #[test]
    fn select_overrides_are_found_by_table_id() {
        let text = format!(
            "{REQUIRED}snapshot.select.statement.overrides=public.a, \"public\".\"b\",public.c,public.d\n\
            snapshot.select.statement.overrides.public.a=SELECT 1 AS id\n\
            snapshot.select.statement.overrides.\"public\".\"b\"=SELECT 2 AS id\n\
            snapshot.select.statement.overrides.public.d= \n\
            snapshot.select.statement.overrides.public.e=SELECT 5"
        );
        let config = parse(&text).expect("config");
        let select = |table| config.overrides.select(table);
        assert_eq!(select("public.a"), Select::Statement("SELECT 1 AS id"));
        assert_eq!(select("public.b"), Select::Statement("SELECT 2 AS id"));
        assert_eq!(select("public.c"), Select::Columns);
        assert_eq!(select("public.d"), Select::Skipped);
        assert_eq!(select("public.e"), Select::Columns);
        assert_eq!(select("public.A"), Select::Columns);
        let trailing = format!(
            "{REQUIRED}snapshot.select.statement.overrides=public.a,,\n\
            snapshot.select.statement.overrides.public.a=SELECT 1 AS id"
        );
        let config = parse(&trailing).expect("config");
        assert_eq!(config.overrides.select("public.a"), Select::Statement("SELECT 1 AS id"));
    }

    #[test]
    fn an_unparsable_override_name_fails_only_when_the_snapshot_starts() {
        let text = format!(
            "{REQUIRED}snapshot.select.statement.overrides=public.a,public..b,public.c\n\
            snapshot.select.statement.overrides.public.a=SELECT 1\n\
            snapshot.select.statement.overrides.public..b=SELECT 2"
        );
        let config = parse(&text).expect("config");
        let error = config.overrides().err().map(|error| error.to_string());
        assert_eq!(error.as_deref(), Some("Unexpected input: ."));
        let unused = format!("{REQUIRED}snapshot.select.statement.overrides=public..b");
        assert!(parse(&unused).expect("config").overrides().is_ok());
    }

    #[test]
    fn the_snapshot_list_matches_plain_and_quoted_names() {
        let text = format!("{REQUIRED}snapshot.include.collection.list=public.a,\"s\"\\.\"b\"");
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        assert!(
            filters.snapshots("public", "A").expect("matched")
                && filters.snapshots("s", "b").expect("matched")
        );
        assert!(
            !filters.snapshots("public", "b").expect("matched")
                && !filters.snapshots("s", "a").expect("matched")
        );
        assert!(parse(&format!("{REQUIRED}snapshot.include.collection.list=public.(")).is_err());
        assert!(parse(&format!("{REQUIRED}table.include.list=public.(")).is_err());
        let all = parse(&format!("{REQUIRED}snapshot.include.collection.list= ")).expect("config");
        assert!(all.filters().expect("filters").snapshots("x", "y").expect("matched"));
    }

    #[test]
    fn internal_timeouts_are_not_checked_and_fail_where_java_uses_them() {
        let config = |options: &str| parse(&format!("{REQUIRED}{options}")).expect("config");
        let negative = config(
            "internal.create.slot.command.timeout=-2\ninternal.wal.search.warning.interval.ms=-1",
        );
        assert!(matches!(negative.slot_command_timeout(), Err(Error::QueryTimeout)));
        assert_eq!(negative.statement_timeout(), -2000);
        assert_eq!(negative.search_warning_interval(), None);
        let huge = config("internal.create.slot.command.timeout=2147483648");
        assert!(matches!(huge.slot_command_timeout(), Err(Error::Overflow)));
        assert_eq!(huge.statement_timeout(), 2_147_483_648_000);
        let most = config("internal.create.slot.command.timeout=9223372036854775807");
        assert_eq!(most.statement_timeout(), i64::MAX);
    }

    #[test]
    fn options_that_are_not_ported_are_errors() {
        assert!(parse(&format!("{REQUIRED}plugin.name=decoderbufs")).is_err());
    }

    #[test]
    fn stop_flush_and_publication_options_are_read_and_checked() {
        let config = |options: &str| parse(&format!("{REQUIRED}{options}")).expect("config");
        let defaults = config("");
        assert!(!defaults.drop_slot && !defaults.via_partition_root);
        assert_eq!(defaults.flush_timeout(), Duration::from_secs(30));
        assert_eq!(defaults.flush_timeout_action, FlushTimeout::Fail);
        assert_eq!(defaults.slot_command_timeout().ok(), Some(Some(Duration::from_secs(90))));
        assert_eq!(defaults.statement_timeout(), 90_000);
        assert_eq!(defaults.search_warning_interval(), Some(Duration::from_mins(1)));
        assert!(defaults.published().is_none() && defaults.skips(Operation::Truncate));
        let set = config(
            "slot.drop.on.stop=TRUE\nlsn.flush.timeout.ms=5\nlsn.flush.timeout.action=Warn\n\
            internal.create.slot.command.timeout=0\ninternal.wal.search.warning.interval.ms=0\n\
            publish.via.partition.root=true\nschema.refresh.mode=columns_diff_exclude_unchanged_toast\n\
            skipped.operations=u,t",
        );
        assert!(set.drop_slot && set.via_partition_root);
        assert_eq!(set.flush_timeout(), Duration::from_millis(5));
        assert_eq!(set.flush_timeout_action, FlushTimeout::Warn);
        assert_eq!(
            (set.slot_command_timeout().ok(), set.search_warning_interval()),
            (Some(None), None)
        );
        let published = set.published().map(Iterator::collect::<Vec<_>>);
        assert_eq!(published, Some(vec!["insert", "delete"]));
        let none = config("skipped.operations=none");
        assert!(none.published().is_none() && !none.skips(Operation::Truncate));
        for bad in [
            "lsn.flush.timeout.ms=0",
            "lsn.flush.timeout.ms=2147483648",
            "lsn.flush.timeout.action=retry",
            "schema.refresh.mode=always",
            "slot.drop.on.stop=maybe",
        ] {
            assert!(parse(&format!("{REQUIRED}{bad}")).is_err(), "{bad}");
        }
    }

    #[test]
    fn slot_options_are_read_with_their_deprecated_forms() {
        let config = |options: &str| parse(&format!("{REQUIRED}{options}")).expect("config");
        let defaults = config("");
        assert_eq!((defaults.flush, defaults.mismatch), (Flush::Connector, Mismatch::NoValidation));
        assert_eq!((defaults.xmin_interval(), defaults.failover), (None, false));
        assert_eq!(config("flush.lsn.source=false").flush, Flush::Manual);
        let both = config("flush.lsn.source=false\nlsn.flush.mode=Connector_And_Driver");
        assert_eq!(both.flush, Flush::ConnectorAndDriver);
        let seek = config("internal.slot.seek.to.known.offset.on.start=true");
        assert_eq!(seek.mismatch, Mismatch::TrustOffset);
        let greater = config("offset.mismatch.strategy=trust_greater_lsn\nslot.failover=true");
        assert_eq!((greater.mismatch, greater.failover), (Mismatch::TrustGreaterLsn, true));
        let drain = |options| config(options).drain;
        assert_eq!(drain("database.shutdown.drain.timeout.ms=0"), None);
        assert_eq!(drain("database.shutdown.drain.timeout.ms=9"), Some(Duration::from_millis(9)));
        assert_eq!(drain("database.shutdown.drain.timeout.ms=9\nlsn.flush.mode=manual"), None);
        let xmin = config("xmin.fetch.interval.ms=250").xmin_interval();
        assert_eq!(xmin, Some(Duration::from_millis(250)));
        for bad in
            ["xmin.fetch.interval.ms=-1", "lsn.flush.mode=driver", "offset.mismatch.strategy=x"]
        {
            assert!(parse(&format!("{REQUIRED}{bad}")).is_err(), "{bad}");
        }
        assert!(parse(&format!("{REQUIRED}replica.identity.autoset.values=s.t:SOME")).is_err());
    }

    #[test]
    fn the_driver_flush_mode_turns_heartbeats_on() {
        let mut properties = Properties::parse(
            "debezium.source.lsn.flush.mode=connector_and_driver\ndebezium.source.heartbeat.interval.ms=0",
        )
        .expect("properties");
        let config =
            parse(&format!("{REQUIRED}lsn.flush.mode=connector_and_driver")).expect("config");
        config.fill_heartbeat(&mut properties);
        assert_eq!(properties.get(HEARTBEAT), Some("600000"));
        let mut set =
            Properties::parse("debezium.source.heartbeat.interval.ms=5").expect("properties");
        config.fill_heartbeat(&mut set);
        assert_eq!(set.get(HEARTBEAT), Some("5"));
        let mut metadata = Properties::parse(&format!("{METADATA}=true")).expect("properties");
        config.fill_heartbeat(&mut metadata);
        assert_eq!(metadata.get(HEARTBEAT), None);
    }

    #[test]
    fn signal_collection_names_are_split_like_table_ids() {
        let split = |text: &str| {
            let config =
                parse(&format!("{REQUIRED}signal.data.collection={text}")).expect("config");
            config.signal_parts().map(|parts| parts.join("|"))
        };
        assert_eq!(split("sig").as_deref(), Some("sig"));
        assert_eq!(split("db.public.sig").as_deref(), Some("db|public|sig"));
        assert_eq!(split("\"a.b\".c").as_deref(), Some("a.b|c"));
        assert_eq!(split("\"a\"\"b\".`c`").as_deref(), Some("a\"b|c"));
        assert_eq!(split("public . 'sig'").as_deref(), Some("public|sig"));
        assert_eq!(split("public..sig"), None);
        assert_eq!(split("public.sig."), None);
    }

    #[test]
    fn signal_validation_needs_streaming_and_the_source_channel() {
        let validates = |options: &str| {
            let text =
                format!("{REQUIRED}signal.data.collection.validation.enabled=true\n{options}");
            parse(&text).expect("config").validates_signal_table()
        };
        assert!(validates(""));
        assert!(validates("snapshot.mode=no_data"));
        assert!(!validates("snapshot.mode=initial_only"));
        assert!(!validates("signal.enabled.channels=file"));
        assert!(!parse(REQUIRED).expect("config").validates_signal_table());
    }

    #[test]
    fn in_process_signals_need_the_in_process_channel() {
        let sent = |options: &str| {
            let config = parse(&format!("{REQUIRED}{options}")).expect("config");
            config.signals.signaler().signal("1", "log", r#"{"message":"m"}"#).is_ok()
        };
        assert!(sent("signal.enabled.channels=source,in-process"));
        assert!(sent("signal.enabled.channels= source , in-process"));
        assert!(!sent(""));
        assert!(!sent("signal.enabled.channels=file"));
    }

    #[test]
    fn enum_options_are_trimmed_like_java() {
        let text = format!(
            "{REQUIRED}decimal.handling.mode=string \t\ntime.precision.mode=Connect \nsnapshot.mode=initial"
        );
        let config = parse(&text).expect("config");
        assert_eq!((config.time, config.decimal), (TimeMode::Connect, DecimalMode::String));
    }

    #[test]
    fn the_converting_failure_mode_is_read_in_any_case() {
        let mode = |value: &str| {
            parse(&format!("{REQUIRED}event.converting.failure.handling.mode={value}"))
                .map(|config| config.converting)
        };
        assert_eq!(parse(REQUIRED).map(|config| config.converting).ok(), Some(Converting::Warn));
        assert_eq!(mode("FAIL").ok(), Some(Converting::Fail));
        assert_eq!(mode("skip").ok(), Some(Converting::Skip));
        assert!(mode("drop").is_err());
    }

    #[test]
    fn signal_emit_failure_options_are_read() {
        let config = parse(REQUIRED).expect("config");
        assert_eq!((config.signals.emit_retries, config.signals.emit_backoff.get()), (0, 10_000));
        let text = format!(
            "{REQUIRED}signal.emit.failure.max.retries=3\nsignal.emit.failure.backoff.ms=5"
        );
        let config = parse(&text).expect("config");
        assert_eq!((config.signals.emit_retries, config.signals.emit_backoff.get()), (3, 5));
        assert!(parse(&format!("{REQUIRED}signal.emit.failure.max.retries=-1")).is_err());
        assert!(parse(&format!("{REQUIRED}signal.emit.failure.max.retries=2147483648")).is_err());
        assert!(parse(&format!("{REQUIRED}signal.emit.failure.backoff.ms=0")).is_err());
    }
}
