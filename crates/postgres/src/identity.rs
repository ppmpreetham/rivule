use std::fmt::{Display, Formatter, Result as Formatted};
use std::sync::LazyLock;

use postgres_protocol::escape::escape_identifier;
use regex::Regex;
use rivule_config::{Entries, java_split};
use rivule_engine::Expression;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Row};

use super::catalog::{qualified, table_name};
use super::error::Error;

const ENTRY: &str = r"(?i)^\s*(?<tablepredicate>[^\s:]+):(?<replicaidentity>DEFAULT|(INDEX) (?<indexname>.\w*)|FULL|NOTHING)\s*$";
const KIND: &str = "SELECT relreplident::text FROM pg_catalog.pg_class c \
    LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname=$1 and c.relname=$2";
const INDEX: &str = "with rel_index as (select split_part(indexrelid::regclass::text, '.', 1) as index_schema, \
    split_part(indexrelid::regclass::text, '.', 2) as index_name from pg_catalog.pg_index where indisreplident ) \
    SELECT i.index_name FROM pg_catalog.pg_class c     LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid \
    LEFT join rel_index i on n.nspname = i.index_schema WHERE n.nspname=$1 and c.relname=$2";

static PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    let space = r"[ \t\n\x0B\f\r]";
    let entry = format!(
        r"(?i)^{space}*(?<table>[^ \t\n\x0B\f\r:]+):(?<identity>DEFAULT|(INDEX) (?<index>.[A-Za-z0-9_]*)|FULL|NOTHING){space}*$"
    );
    Regex::new(&entry).expect("a valid pattern")
});

const KINDS: [&str; 4] = ["DEFAULT", "INDEX", "FULL", "NOTHING"];

#[derive(Debug, PartialEq, Eq)]
enum Identity {
    Kind(&'static str),
    Index(Box<str>),
}

impl Display for Identity {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        match self {
            Self::Kind(kind) => f.write_str(kind),
            Self::Index(index) => write!(f, "USING INDEX {index}"),
        }
    }
}

fn statement(schema: &str, table: &str, identity: &Identity) -> String {
    let table = qualified(schema, table);
    match identity {
        Identity::Kind(kind) => format!("ALTER TABLE {table} REPLICA IDENTITY {kind};"),
        Identity::Index(index) => {
            let index = escape_identifier(index);
            format!("ALTER TABLE {table} REPLICA IDENTITY USING INDEX {index};")
        }
    }
}

type Rule = (Expression, Identity);

#[derive(Debug)]
pub struct Identities(Result<Box<[Rule]>, Box<str>>);

pub(crate) fn entries(text: &str) -> Entries<'_> {
    Entries {
        field: "replica.identity.autoset.values",
        text,
        separator: ',',
        valid: |entry| PATTERN.is_match(entry),
        expecting: ENTRY,
    }
}

fn rule(table: &str, identity: &str, index: Option<&str>) -> Result<Rule, Box<str>> {
    let kind = identity.split(char::is_whitespace).next().unwrap_or_default();
    let Some(&kind) = KINDS.iter().find(|known| **known == kind) else {
        let class =
            "io.debezium.connector.postgresql.connection.ReplicaIdentityInfo.ReplicaIdentity";
        return Err(format!("No enum constant {class}.{kind}").into());
    };
    let pattern = Expression::whole(table, true).map_err(|error| error.to_string())?;
    let target = index.map_or(Identity::Kind(kind), |index| Identity::Index(index.into()));
    Ok((pattern, target))
}

impl Identities {
    pub fn new(text: &str) -> Result<Self, Error> {
        if !entries(text).is_valid() {
            return Err(Error::IdentityValues(text.into()));
        }
        let rules =
            java_split(text, ',').filter_map(|entry| PATTERN.captures(entry)).map(|found| {
                rule(
                    &found["table"],
                    &found["identity"],
                    found.name("index").map(|index| index.as_str()),
                )
            });
        Ok(Self(rules.collect()))
    }

    fn find(&self, table: &str) -> Result<Result<Option<&Identity>, Box<str>>, Error> {
        let rules = match self.0.as_deref() {
            Ok(rules) => rules,
            Err(message) => return Ok(Err(Box::<str>::from(&**message))),
        };
        let mut found = None;
        for (pattern, target) in rules {
            if !pattern.try_match(table).map_err(Error::Unmatched)? {
                continue;
            }
            if found.replace(target).is_some() {
                let message = format!("More than one Regular expressions matched table {table}");
                return Ok(Err(message.into()));
            }
        }
        Ok(Ok(found))
    }

    pub async fn apply(&self, client: &Client, rows: &[Row]) -> Result<(), Error> {
        tracing::info!("Updating Replica Identity");
        let mut tables = rows.iter().map(|row| (table_name(row), row)).collect::<Vec<_>>();
        tables.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        for (name, row) in tables {
            let (schema, table) = (row.get::<_, &str>(1), row.get::<_, &str>(2));
            match self.find(&name)? {
                Err(message) => {
                    tracing::error!(
                        "Unable to update Replica Identity for table {name}: {message}"
                    );
                }
                Ok(None) => tracing::debug!(
                    "Replica identity for table '{name}' will not be updated because Replica Identity is not defined on REPLICA_IDENTITY_AUTOSET_VALUES property"
                ),
                Ok(Some(target)) => match current(client, schema, table, &name).await {
                    Ok(current) if current == target.to_string() => {
                        tracing::info!("Replica identity for table '{name}' is already {current}");
                    }
                    Ok(_) => {
                        alter(client, &statement(schema, table, target)).await;
                        tracing::info!("Replica identity set to {target} for table '{name}'");
                    }
                    Err(_) => {
                        tracing::error!(
                            "Cannot determine REPLICA IDENTITY information for table {name}"
                        );
                        tracing::info!("Replica identity for table '{name}' is already null");
                    }
                },
            }
        }
        Ok(())
    }
}

async fn current(client: &Client, schema: &str, table: &str, name: &str) -> Result<String, Error> {
    match Kind::of(read_kind(client, schema, table, name).await?.as_deref()) {
        Kind::Index => index(client, schema, table, name).await,
        kind => Ok(kind.name().into()),
    }
}

async fn read_kind(
    client: &Client,
    schema: &str,
    table: &str,
    name: &str,
) -> Result<Option<String>, Error> {
    let found = client.query(KIND, &[&schema, &table]).await?;
    let kind = found.first().map(|row| row.get::<_, String>(0));
    if kind.is_none() {
        tracing::warn!("Cannot determine REPLICA IDENTITY information for table '{name}'");
    }
    Ok(kind)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Nothing,
    Full,
    Default,
    Index,
    Unknown,
}

impl Kind {
    fn of(code: Option<&str>) -> Self {
        match code {
            Some("n") => Self::Nothing,
            Some("d") => Self::Default,
            Some("f") => Self::Full,
            Some("i") => Self::Index,
            _ => Self::Unknown,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Nothing => "NOTHING",
            Self::Full => "FULL",
            Self::Default => "DEFAULT",
            Self::Index => "INDEX",
            Self::Unknown => "UNKNOWN",
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::Nothing => "UPDATE and DELETE events will not contain any old values",
            Self::Full => {
                "UPDATE AND DELETE events will contain the previous values of all the columns"
            }
            Self::Default => {
                "UPDATE and DELETE events will contain previous values only for PK columns"
            }
            Self::Index => {
                "UPDATE and DELETE events will contain previous values only for columns present in the REPLICA IDENTITY index"
            }
            Self::Unknown => "Unknown REPLICA IDENTITY",
        }
    }
}

pub async fn describe(client: &Client, tables: &[(&str, &str)]) {
    for &(schema, table) in tables {
        let name = format!("{schema}.{table}");
        let Ok(code) = read_kind(client, schema, table, &name).await else {
            tracing::warn!("Cannot determine REPLICA IDENTITY info for '{name}'");
            continue;
        };
        let kind = Kind::of(code.as_deref());
        tracing::info!(
            "REPLICA IDENTITY for '{name}' is '{}'; {}",
            kind.name(),
            kind.description()
        );
    }
}

const TOASTABLE: &str = "select att.attname from pg_attribute att  join pg_class tbl on tbl.oid = att.attrelid \
    join pg_namespace ns on tbl.relnamespace = ns.oid where tbl.relname = $1 and ns.nspname = $2 \
    and att.attnum > 0 and att.attstorage in ('x', 'e', 'm') and not att.attisdropped;";

pub async fn toastable(client: &Client, tables: &[(&str, &str)]) -> Result<(), Error> {
    for &(schema, table) in tables {
        let read = client.query(TOASTABLE, &[&table, &schema]).await;
        read.map_err(|error| Error::Toastable(Box::new(error.into())))?;
    }
    Ok(())
}

async fn index(client: &Client, schema: &str, table: &str, name: &str) -> Result<String, Error> {
    let found = client.query(INDEX, &[&schema, &table]).await?;
    let index = found.first().map(|row| row.get::<_, Option<String>>(0));
    if index.is_none() {
        tracing::warn!("Cannot determine index linked to REPLICA IDENTITY for table '{name}'");
    }
    let index = index.map(|index| index.unwrap_or_else(|| "null".into())).unwrap_or_default();
    Ok(format!("USING INDEX {index}"))
}

async fn alter(client: &Client, statement: &str) {
    let Err(error) = client.execute(statement, &[]).await else { return };
    let cause: &dyn std::error::Error = &error;
    if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
        tracing::error!(
            error = cause,
            "Replica identity could not be updated because of lack of privileges"
        );
    } else {
        tracing::error!(
            error = cause,
            "Unexpected error while attempting to alter Replica Identity"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{ENTRY, Identities, Identity, Kind, statement};

    fn found(identities: &Identities, table: &str) -> Result<Option<String>, Box<str>> {
        let found = identities.find(table).expect("matched");
        found.map(|found| found.map(ToString::to_string))
    }

    #[test]
    fn a_pattern_that_gives_up_fails_instead_of_not_matching() {
        let identities = Identities::new("s\\.(a|b|ab)*(?=c):FULL").expect("valid");
        let error = identities.find(&format!("s.{}", "ab".repeat(30))).err();
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(
            error.contains("(a|b|ab)*(?=c)") && error.contains("could not be matched"),
            "{error}"
        );
    }

    #[test]
    fn names_in_the_statement_are_quoted() {
        let full = statement("public", "Mixed", &Identity::Kind("FULL"));
        assert_eq!(full, r#"ALTER TABLE "public"."Mixed" REPLICA IDENTITY FULL;"#);
        let index = statement("s1", "t", &Identity::Index("Idx".into()));
        assert_eq!(index, r#"ALTER TABLE "s1"."t" REPLICA IDENTITY USING INDEX "Idx";"#);
    }

    #[test]
    fn entries_follow_the_java_pattern() {
        let identities = Identities::new("s1.a:FULL,s1.b:INDEX b_idx,s1.B:FULL,s2\\..*:NOTHING,")
            .expect("valid");
        assert_eq!(found(&identities, "S1.A"), Ok(Some("FULL".into())));
        assert_eq!(
            found(&identities, "s1.b"),
            Err("More than one Regular expressions matched table s1.b".into())
        );
        assert_eq!(found(&identities, "s2.c"), Ok(Some("NOTHING".into())));
        assert_eq!(found(&identities, "s3.c"), Ok(None));
        let index = Identities::new(" s2.c:INDEX c_idx ").expect("valid");
        assert_eq!(found(&index, "s2.c"), Ok(Some("USING INDEX c_idx".into())));
        let error = |text| Identities::new(text).map(|_| ()).map_err(|error| error.to_string());
        let invalid = |entry: &str| {
            format!(
                "The 'replica.identity.autoset.values' value is invalid: {entry} has an invalid format (expecting '{ENTRY}')"
            )
        };
        assert_eq!(
            error("s1.b,s1.a:FULL,s1.c:INDEX"),
            Err(format!("{} {}", invalid("s1.b"), invalid("s1.c:INDEX")))
        );
        assert_eq!(
            error(""),
            Err(format!(
                "The 'replica.identity.autoset.values' value is invalid: Must not be empty {}",
                invalid("")
            ))
        );
        assert_eq!(found(&Identities::new(",,").expect("valid"), "s1.a"), Ok(None));
    }

    #[test]
    fn kinds_read_and_describe_like_java() {
        let described = |code| {
            let kind = Kind::of(code);
            (kind.name(), kind.description())
        };
        assert_eq!(
            described(Some("i")),
            (
                "INDEX",
                "UPDATE and DELETE events will contain previous values only for columns present in the REPLICA IDENTITY index"
            )
        );
        assert_eq!(described(None), ("UNKNOWN", "Unknown REPLICA IDENTITY"));
        assert_eq!(described(Some("x")).0, "UNKNOWN");
        assert_eq!(described(Some("f")).0, "FULL");
    }

    #[test]
    fn lowercase_kinds_pass_the_check_but_fail_every_table() {
        let identities = Identities::new("s1.a:FULL,s1.b:default").expect("valid");
        let message = "No enum constant io.debezium.connector.postgresql.connection.ReplicaIdentityInfo.ReplicaIdentity.default";
        assert_eq!(found(&identities, "s1.a"), Err(message.into()));
    }
}
