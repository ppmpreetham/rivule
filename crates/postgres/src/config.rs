use regex::RegexSet;
use rivule_config::{Properties, any_case};
use rivule_core::Operation;
use rivule_engine::Engine;
use serde::Deserialize;

use super::error::Error;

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
    pub snapshot: SnapshotMode,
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
    #[serde(rename = "hstore.handling.mode", default, deserialize_with = "any_case")]
    pub hstore: HstoreMode,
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
}

mod default {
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
    #[default]
    Initial,
    NoData,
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

impl Config {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        Ok(properties.section_without("debezium.source.", &Engine::SHARED)?)
    }

    pub fn filters(&self) -> Result<Filters, Error> {
        Ok(Filters {
            schemas: Filter::new(self.schema_include.as_deref(), self.schema_exclude.as_deref())?,
            tables: Filter::new(self.table_include.as_deref(), self.table_exclude.as_deref())?,
            columns: Filter::new(self.column_include.as_deref(), self.column_exclude.as_deref())?,
        })
    }

    #[must_use]
    pub fn skips(&self, operation: Operation) -> bool {
        self.skipped.0.contains(&operation)
    }
}

#[derive(Debug)]
pub struct Filters {
    schemas: Filter,
    tables: Filter,
    columns: Filter,
}

#[derive(Debug)]
struct Filter {
    include: Option<RegexSet>,
    exclude: Option<RegexSet>,
}

impl Filter {
    fn new(include: Option<&str>, exclude: Option<&str>) -> Result<Self, Error> {
        let compile = |list: Option<&str>| {
            list.map(|list| {
                let list = list.replace("\\,", "\0");
                RegexSet::new(
                    list.split(',')
                        .map(|pattern| format!("^(?i:{})$", pattern.trim().replace('\0', ","))),
                )
            })
            .transpose()
        };
        Ok(Self { include: compile(include)?, exclude: compile(exclude)? })
    }

    fn accepts(&self, name: &str) -> bool {
        self.include.as_ref().is_none_or(|set| set.is_match(name))
            && !self.exclude.as_ref().is_some_and(|set| set.is_match(name))
    }
}

impl Filters {
    pub fn table(&self, schema: &str, table: &str) -> bool {
        self.schemas.accepts(schema) && self.tables.accepts(&format!("{schema}.{table}"))
    }

    pub fn column(&self, schema: &str, table: &str, column: &str) -> bool {
        self.columns.accepts(&format!("{schema}.{table}.{column}"))
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, DecimalMode, Error, Properties};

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
    fn escaped_commas_stay_in_a_pattern() {
        let text = format!("{REQUIRED}table.include.list=public.t\\\\d{{1\\\\,3}}");
        let filters = parse(&text).and_then(|config| config.filters()).expect("filters");
        assert!(filters.table("public", "t123") && !filters.table("public", "t1234"));
    }

    #[test]
    fn unknown_operation_codes_are_errors() {
        assert!(parse(&format!("{REQUIRED}skipped.operations=C, t")).is_ok());
        assert!(parse(&format!("{REQUIRED}skipped.operations=x")).is_err());
    }

    #[test]
    fn options_that_are_not_ported_are_errors() {
        assert!(parse(&format!("{REQUIRED}heartbeat.interval.ms=5")).is_err());
    }
}
