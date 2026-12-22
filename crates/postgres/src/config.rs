use std::env::var;
use std::iter;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::Path;

use regex::{Regex, RegexSet};
use rivule_config::{Properties, any_case, flag, java_trim};
use rivule_core::{JavaOrder, Operation, java_hash};
use rivule_engine::Engine;
use rivule_signal::Settings;
use serde::Deserialize;

use super::error::Error;

const SOURCE: &str = "debezium.source.";
const MAPPED: [&str; 2] = ["column.mask.", "column.truncate."];

pub const SESSION_OPTIONS: &str = "-c datestyle=ISO -c intervalstyle=postgres -c timezone=UTC \
    -c bytea_output=hex -c lc_monetary=C";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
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
    #[serde(rename = "database.sslmode", default, deserialize_with = "any_case")]
    pub tls: TlsMode,
    #[serde(rename = "database.sslrootcert")]
    pub root_certificate: Option<String>,
    #[serde(rename = "database.sslcert")]
    pub certificate: Option<String>,
    #[serde(rename = "database.sslkey")]
    pub private_key: Option<String>,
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
    #[serde(rename = "errors.max.retries", default = "default::retries")]
    pub max_retries: i64,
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
    #[serde(rename = "skipped.operations", default)]
    pub skipped: Skipped,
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
    pub money_fraction_digits: usize,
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
    #[serde(rename = "include.unknown.datatypes", default, deserialize_with = "flag")]
    pub unknown_types: bool,
    #[serde(skip)]
    mappers: Vec<Mapper>,
}

mod default {
    use std::num::{NonZeroU32, NonZeroU64};

    pub const fn chunk_size() -> NonZeroU32 {
        const { NonZeroU32::new(1024).expect("not zero") }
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

    pub const fn money_fraction_digits() -> usize {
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

impl Default for Skipped {
    fn default() -> Self {
        Self(vec![Operation::Truncate])
    }
}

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
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HstoreMode {
    #[default]
    Json,
    Map,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TlsMode {
    Disable,
    Allow,
    #[default]
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl TlsMode {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Allow => "allow",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }

    pub const fn verifies(self) -> bool {
        matches!(self, Self::VerifyCa | Self::VerifyFull)
    }
}

fn server_flag(text: &str) -> bool {
    let words = ["true", "1", "yes", "y", "on", "ja", "j", "si", "sim", "oui"];
    words.iter().any(|word| text.trim().eq_ignore_ascii_case(word))
}

fn identifier(text: &str) -> Option<(&str, &str)> {
    match text.strip_prefix('"') {
        Some(quoted) => quoted.find('"').map(|end| (&quoted[..end], &quoted[end + 1..])),
        None => Some(text.split_at(text.find('.').unwrap_or(text.len()))),
    }
}

fn split(text: &str) -> Option<(&str, Option<&str>)> {
    let (name, tail) = identifier(text).filter(|(name, _)| !name.is_empty())?;
    let rest = if tail.is_empty() { None } else { Some(tail.strip_prefix('.')?) };
    Some((name, rest))
}

pub fn names(text: &str) -> impl Iterator<Item = Option<&str>> {
    let mut rest = Some(text);
    iter::from_fn(move || {
        let parsed = split(rest.take()?);
        rest = parsed.and_then(|(_, rest)| rest);
        Some(parsed.map(|(name, _)| name))
    })
}

impl Config {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let shared = [&Engine::SHARED[..], &Settings::OPTIONS, &MAPPED].concat();
        let config: Self = properties.section_without(SOURCE, &shared)?;
        if let Some(list) = &config.key_columns {
            check_key_columns(list)?;
        }
        let mappers = mappers(properties)?;
        let flag =
            |key| properties.get(key).filter(|text| !java_trim(text).is_empty()).map(server_flag);
        let exit_after_snapshot = flag("debezium.shutdown.after.snapshot").unwrap_or(false);
        let shutdown_on_completion = flag("debezium.shutdown.on.completion").unwrap_or(true);
        if exit_after_snapshot && config.snapshot != SnapshotMode::InitialOnly {
            return Err(Error::AfterSnapshot);
        }
        if exit_after_snapshot && !shutdown_on_completion {
            return Err(Error::AfterSnapshotCompletion);
        }
        let signals = Settings::new(properties)?;
        let root_certificate = config.root_certificate.or_else(|| {
            let home = if cfg!(windows) { var("APPDATA") } else { var("HOME") }.ok()?;
            let folder = if cfg!(windows) { "postgresql" } else { ".postgresql" };
            let path = Path::new(&home).join(folder).join("root.crt");
            config.tls.verifies().then(|| path.to_string_lossy().into_owned())
        });
        Ok(Self {
            root_certificate,
            signals,
            exit_after_snapshot,
            shutdown_on_completion,
            mappers,
            ..config
        })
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
    pub fn signal_table(&self) -> Option<(&str, &str)> {
        let mut names = names(self.signal_collection()?);
        let named = (names.next()??, names.next()??);
        names.next().is_none().then_some(named)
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
            mappers: self.rules()?,
            keys: self.key_columns.as_deref().map_or(Ok(Vec::new()), key_patterns)?.into(),
        })
    }

    #[must_use]
    pub fn skips(&self, operation: Operation) -> bool {
        self.skipped.0.contains(&operation)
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
        Ok(early
            .chain(propagated)
            .chain(late.iter().map(Mapper::rule))
            .collect::<Result<_, _>>()?)
    }
}

#[derive(Debug)]
struct Mapper {
    columns: String,
    action: Masking,
}

impl Mapper {
    fn rule(&self) -> Result<Rule<'_>, regex::Error> {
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

    fn parse(key: &str) -> Result<Option<Self>, Error> {
        let sized = |prefix| digits(key, prefix).map(|digits| length(key, digits));
        if let Some(length) = sized("column.truncate.to.") {
            return Ok(length.map(Self::Truncate));
        }
        if let Some(length) = sized("column.mask.with.") {
            return Ok(length.map(Self::Mask));
        }
        let hash = key.strip_prefix("column.mask.hash.");
        let v1 = hash.and_then(|rest| Hashing::parse(rest, false));
        let v2 = || Hashing::parse(hash?.strip_prefix("v2.")?, true);
        let hashing = v1.or_else(v2).ok_or_else(|| Error::Option(key.into()))?;
        Ok(Some(Self::Hash(hashing)))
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

fn mappers(properties: &Properties) -> Result<Vec<Mapper>, Error> {
    let pairs = properties.pairs(SOURCE).collect::<Vec<_>>();
    let mut order = JavaOrder::default();
    order.sort(16, pairs.iter().map(|(key, _)| java_hash(key).unwrap_or_default()));
    let mapped = order
        .order()
        .map(|at| pairs[at])
        .filter(|(key, _)| MAPPED.iter().any(|prefix| key.starts_with(prefix)));
    let mut mappers = mapped
        .filter_map(|(key, value)| {
            let action = Masking::parse(key).transpose()?;
            Some(action.map(|action| Mapper { columns: java_trim(value).to_owned(), action }))
        })
        .collect::<Result<Vec<_>, _>>()?;
    mappers.sort_by_key(|mapper| mapper.action.rank());
    Ok(mappers)
}

fn check_key_columns(list: &str) -> Result<(), Error> {
    let pattern = Regex::new(KEY_COLUMNS)?;
    let mut segments = segments(list);
    let bad = list.is_empty().then_some(list);
    let bad = bad.or_else(|| segments.find(|segment| !pattern.is_match(segment)));
    bad.map_or(Ok(()), |segment| Err(Error::KeyColumns(segment.into())))
}

fn segments(list: &str) -> impl Iterator<Item = &str> {
    let list = list.trim_end_matches(';');
    list.split(';').filter(move |_| !list.is_empty())
}

const KEY_COLUMNS: &str = r"^[\t\n\x0B\x0C\r ]*([^:]+):([^:,]+(,[^:,]+)*)[\t\n\x0B\x0C\r ]*$";

fn key_patterns(list: &str) -> Result<Vec<RegexSet>, Error> {
    let tables = segments(list).filter_map(|segment| segment.split_once(':'));
    let columns = tables.flat_map(|(table, columns)| {
        let columns = columns.split(',');
        columns.map(move |column| format!("{table}.{}", java_trim(column)))
    });
    Ok(columns.map(|pattern| patterns(&pattern)).collect::<Result<_, _>>()?)
}

#[derive(Debug)]
pub struct Filters<'c> {
    signal: Option<(&'c str, &'c str)>,
    schemas: Filter,
    tables: Filter,
    columns: Filter,
    messages: Filter,
    mappers: Box<[Rule<'c>]>,
    keys: Box<[RegexSet]>,
}

#[derive(Debug)]
struct Rule<'c> {
    columns: RegexSet,
    datatype: bool,
    action: Action<'c>,
}

#[derive(Debug)]
struct Filter {
    include: Option<RegexSet>,
    exclude: Option<RegexSet>,
}

impl Filter {
    fn new(
        name: &'static str,
        include: Option<&str>,
        exclude: Option<&str>,
    ) -> Result<Self, Error> {
        let [include, exclude] =
            [include, exclude].map(|list| list.filter(|list| !list.trim().is_empty()));
        if include.is_some() && exclude.is_some() {
            return Err(Error::BothLists(name));
        }
        let compile = |list: Option<&str>| list.map(patterns).transpose();
        Ok(Self { include: compile(include)?, exclude: compile(exclude)? })
    }

    fn accepts(&self, name: &str) -> bool {
        self.include.as_ref().is_none_or(|set| set.is_match(name))
            && !self.exclude.as_ref().is_some_and(|set| set.is_match(name))
    }
}

fn patterns(list: &str) -> Result<RegexSet, regex::Error> {
    patterns_of([list])
}

pub fn patterns_of<'l>(lists: impl IntoIterator<Item = &'l str>) -> Result<RegexSet, regex::Error> {
    let lists = lists.into_iter().map(|list| list.replace("\\,", "\0"));
    RegexSet::new(lists.flat_map(|list| {
        let patterns = list.split(',').map(|pattern| pattern.trim().replace('\0', ","));
        patterns.map(|pattern| format!("^(?i:{pattern})$")).collect::<Vec<_>>()
    }))
}

impl<'c> Filters<'c> {
    pub fn message(&self, prefix: &str) -> bool {
        self.messages.accepts(prefix)
    }

    pub fn table(&self, schema: &str, table: &str) -> bool {
        self.is_signal(schema, table)
            || self.schemas.accepts(schema) && self.tables.accepts(&format!("{schema}.{table}"))
    }

    pub fn is_signal(&self, schema: &str, table: &str) -> bool {
        self.signal == Some((schema, table))
    }

    pub fn rank(&self, schema: &str, table: &str) -> usize {
        let include = self.tables.include.as_ref();
        include.map_or(0, |include| {
            let matches = include.matches(&format!("{schema}.{table}"));
            matches.iter().next().unwrap_or(usize::MAX)
        })
    }

    pub fn action(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        kind: &str,
    ) -> Option<Action<'c>> {
        let named = format!("{schema}.{table}.{column}");
        let typed = format!("{schema}.{table}.{kind}");
        let rule = self
            .mappers
            .iter()
            .find(|rule| rule.columns.is_match(if rule.datatype { &typed } else { &named }));
        rule.map(|rule| rule.action)
    }

    pub fn key_columns<'n>(
        &self,
        schema: &str,
        table: &str,
        columns: impl Iterator<Item = &'n str>,
    ) -> Box<[usize]> {
        let names = columns.map(|column| format!("{schema}.{table}.{column}"));
        let names = &names.collect::<Vec<_>>();
        let keys = self.keys.iter();
        keys.flat_map(|set| (0..names.len()).filter(move |&at| set.is_match(&names[at]))).collect()
    }

    pub fn column(&self, schema: &str, table: &str, column: &str) -> bool {
        self.columns.accepts(&format!("{schema}.{table}.{column}"))
    }
}

#[cfg(test)]
pub fn sample(options: &str) -> Config {
    let required =
        ["topic.prefix=t", "database.hostname=h", "database.user=u", "database.dbname=d"];
    let text = required.map(|option| format!("{SOURCE}{option}\n")).concat() + options;
    Config::new(&Properties::parse(&text).expect("properties")).expect("config")
}

#[cfg(test)]
mod tests {
    use super::{Action, Config, DecimalMode, Error, Properties, names};

    fn parse(text: &str) -> Result<Config, Error> {
        let text = format!("debezium.source.{}", text.trim().replace('\n', "\ndebezium.source."));
        Config::new(&Properties::parse(&text)?)
    }

    const REQUIRED: &str =
        "topic.prefix=t\ndatabase.hostname=h\ndatabase.user=u\ndatabase.dbname=d\n";

    #[test]
    fn debezium_keys_are_read() {
        let text = format!(
            "{REQUIRED}decimal.handling.mode=string\ntable.include.list=public\\\\.a, public.b"
        );
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        assert_eq!((config.decimal, config.port), (DecimalMode::String, 5432));
        assert!(filters.table("public", "A") && filters.table("public", "b"));
        assert!(!filters.table("public", "ab"));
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
        assert!(filters.table("public", "t123") && !filters.table("public", "t1234"));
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
        let action = |column| filters.action("public", "T", column, "text");
        assert!(matches!(action("c"), Some(Action::Mask(3))));
        assert!(matches!(action("d"), Some(Action::Truncate(2))));
        assert!(matches!(action("e"), Some(Action::Propagate)));
        let salted =
            |salt: &str| matches!(action("g"), Some(Action::Hash(hash)) if hash.salt == salt);
        assert!(salted("x") && action("h").is_none());
    }

    #[test]
    fn column_mapper_keys_are_checked() {
        assert!(parse(&format!("{REQUIRED}column.mask.with.x.chars=a")).is_err());
        assert!(parse(&format!("{REQUIRED}column.mask.hash.MD5.with.salt.=a")).is_err());
        let config = parse(&format!("{REQUIRED}column.truncate.to.99999999999.chars=.*"));
        let filters = config.as_ref().map(Config::filters);
        assert!(filters.is_ok_and(|filters| {
            filters.is_ok_and(|filters| filters.action("s", "t", "c", "text").is_none())
        }));
    }

    #[test]
    fn message_keys_follow_the_listed_order() {
        let text = format!("{REQUIRED}message.key.columns=public.t:b, a;public.(.*):c;x.y:a;");
        let config = parse(&text).expect("config");
        let filters = config.filters().expect("filters");
        let keys = filters.key_columns("public", "t", ["a", "b", "c"].into_iter());
        assert_eq!(&*keys, [1, 0, 2]);
        assert!(filters.key_columns("other", "t", ["a"].into_iter()).is_empty());
        for bad in ["public.t", "", "a:b;;c:d", "a:b,"] {
            assert!(parse(&format!("{REQUIRED}message.key.columns={bad}")).is_err(), "{bad}");
        }
    }

    #[test]
    fn options_that_are_not_ported_are_errors() {
        assert!(parse(&format!("{REQUIRED}xmin.fetch.interval.ms=5")).is_err());
    }

    #[test]
    fn signal_collection_names_are_split_like_table_ids() {
        let split = |text| names(text).collect::<Option<Vec<_>>>();
        assert_eq!(split("sig"), Some(vec!["sig"]));
        assert_eq!(split("db.public.sig"), Some(vec!["db", "public", "sig"]));
        assert_eq!(split("\"a.b\".c"), Some(vec!["a.b", "c"]));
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
    fn signal_emit_failure_options_are_read() {
        let config = parse(REQUIRED).expect("config");
        assert_eq!((config.signals.emit_retries, config.signals.emit_backoff.get()), (0, 10_000));
        let text = format!(
            "{REQUIRED}signal.emit.failure.max.retries=3\nsignal.emit.failure.backoff.ms=5"
        );
        let config = parse(&text).expect("config");
        assert_eq!((config.signals.emit_retries, config.signals.emit_backoff.get()), (3, 5));
        assert!(parse(&format!("{REQUIRED}signal.emit.failure.max.retries=-1")).is_err());
        assert!(parse(&format!("{REQUIRED}signal.emit.failure.backoff.ms=0")).is_err());
    }
}
