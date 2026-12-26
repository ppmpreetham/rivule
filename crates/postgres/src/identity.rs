use std::fmt::{Display, Formatter, Result as Formatted};
use std::sync::LazyLock;

use postgres_protocol::escape::escape_identifier;
use regex::Regex;
use rivule_config::{Entries, java_split};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::catalog::{captured_tables, qualified, table_name};
use super::config::Filters;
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

type Rule = (Regex, Identity);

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
    let pattern = Regex::new(&format!("^(?i:{table})$")).map_err(|error| error.to_string())?;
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

    fn find(&self, table: &str) -> Result<Option<&Identity>, Box<str>> {
        let rules = self.0.as_deref().map_err(|message| Box::<str>::from(&**message))?;
        let mut found = rules.iter().filter(|(pattern, _)| pattern.is_match(table));
        let first = found.next().map(|(_, target)| target);
        match found.next() {
            Some(_) => {
                Err(format!("More than one Regular expressions matched table {table}").into())
            }
            None => Ok(first),
        }
    }

    pub async fn apply(&self, client: &Client, filters: &Filters<'_>) -> Result<(), Error> {
        tracing::info!("Updating Replica Identity");
        let rows = captured_tables(client, filters).await?;
        let mut tables = rows.iter().map(|row| (table_name(row), row)).collect::<Vec<_>>();
        tables.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        for (name, row) in tables {
            let (schema, table) = (row.get::<_, &str>(1), row.get::<_, &str>(2));
            match self.find(&name) {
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
    let found = client.query(KIND, &[&schema, &table]).await?;
    let kind = found.first().map(|row| row.get::<_, String>(0));
    if kind.is_none() {
        tracing::warn!("Cannot determine REPLICA IDENTITY information for table '{name}'");
    }
    let kind = match kind.as_deref() {
        Some("n") => "NOTHING",
        Some("d") => "DEFAULT",
        Some("f") => "FULL",
        Some("i") => return index(client, schema, table, name).await,
        _ => "UNKNOWN",
    };
    Ok(kind.into())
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
    use super::{ENTRY, Identities, Identity, statement};

    fn found(identities: &Identities, table: &str) -> Result<Option<String>, Box<str>> {
        identities.find(table).map(|found| found.map(ToString::to_string))
    }

    #[test]
    fn names_in_the_statement_are_quoted() {
        let hostile = statement("public", "x OWNER TO evil --", &Identity::Kind("FULL"));
        assert_eq!(hostile, r#"ALTER TABLE "public"."x OWNER TO evil --" REPLICA IDENTITY FULL;"#);
        let mixed = statement("S1", "Mixed\"T", &Identity::Index("Idx\"; DROP".into()));
        assert_eq!(
            mixed,
            r#"ALTER TABLE "S1"."Mixed""T" REPLICA IDENTITY USING INDEX "Idx""; DROP";"#
        );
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
    fn lowercase_kinds_pass_the_check_but_fail_every_table() {
        let identities = Identities::new("s1.a:FULL,s1.b:default").expect("valid");
        let message = "No enum constant io.debezium.connector.postgresql.connection.ReplicaIdentityInfo.ReplicaIdentity.default";
        assert_eq!(found(&identities, "s1.a"), Err(message.into()));
    }
}
