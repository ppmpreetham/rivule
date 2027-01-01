use tokio_postgres::types::{Kind, Type};
use tokio_postgres::{Client, Row};

use super::config::{Config, Filters, Watermarks};
use super::error::Error;

const PREFIX: &str = "[signal.data.collection.validation]";
const EXPECTED: [&str; 3] = ["id", "type", "data"];
const SIZES: [i32; 3] = [42, 32, 2000];
const UNKNOWN: i32 = i32::MAX;
const DOMAIN: i8 = b'd'.cast_signed();
const MATCHES: &str = "SELECT n.nspname, c.relname FROM pg_class c \
    JOIN pg_namespace n ON n.oid = c.relnamespace \
    WHERE ($1::text IS NULL OR n.nspname LIKE $1) AND c.relname LIKE $2 \
    AND ($3::text IS NULL OR $3 = current_database())";
const COLUMNS: &str = "SELECT a.attname, a.atttypid, a.atttypmod, t.typtype, t.typbasetype, \
    t.typtypmod FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
    JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_type t ON t.oid = a.atttypid \
    WHERE c.relkind IN ('r', 'p', 'v', 'f', 'm') AND a.attnum > 0 AND NOT a.attisdropped \
    AND n.nspname LIKE $1 AND c.relname LIKE $2 ORDER BY n.nspname, c.relname, a.attnum";

const INT2: u32 = 21;
const INT4: u32 = 23;
const OID: u32 = 26;
const INT8: u32 = 20;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const NUMERIC: u32 = 1700;
const CHAR: u32 = 18;
const BOOL: u32 = 16;
const BPCHAR: u32 = 1042;
const VARCHAR: u32 = 1043;
const DATE: u32 = 1082;
const TIME: u32 = 1083;
const TIMETZ: u32 = 1266;
const TIMESTAMP: u32 = 1114;
const TIMESTAMPTZ: u32 = 1184;
const INTERVAL: u32 = 1186;
const BIT: u32 = 1560;
const VARBIT: u32 = 1562;

pub async fn validate(
    client: &Client,
    config: &Config,
    filters: &Filters<'_>,
) -> Result<(), Error> {
    let Some(raw) = config.signal_collection().filter(|_| config.validates_signal_table()) else {
        return Ok(());
    };
    let Some(parts) = config.signal_parts() else {
        tracing::warn!("{PREFIX} Could not validate signal data collection '{raw}'");
        return Ok(());
    };
    match check(client, config, filters, raw, parts).await {
        Ok(None) => Ok(()),
        Ok(Some(error)) => Err(Error::SignalTable(error.into())),
        Err(error) => {
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(
                error = cause,
                "{PREFIX} Could not validate signal data collection '{raw}'"
            );
            Ok(())
        }
    }
}

async fn check(
    client: &Client,
    config: &Config,
    filters: &Filters<'_>,
    raw: &str,
    parts: &[String],
) -> Result<Option<String>, Error> {
    let (catalog, schema, table) = match parts {
        [table] => (None, None, table),
        [schema, table] => (None, Some(schema), table),
        [catalog, schema, table, ..] => (Some(catalog), Some(schema), table),
        [] => return Ok(None),
    };
    let expected = parts[..parts.len().min(3)].join(".");
    let found = client.query(MATCHES, &[&schema, &table, &catalog]).await?;
    let id = |row: &Row| format!("{}.{}", row.get::<_, &str>(0), row.get::<_, &str>(1));
    let Some(resolved) = found.iter().find(|row| id(row) == expected) else {
        return Ok(Some(unresolved(raw, found.iter().map(id).collect())));
    };
    let (schema, table) = (resolved.get::<_, &str>(0), resolved.get::<_, &str>(1));
    let rows = client.query(COLUMNS, &[&schema, &table]).await?;
    let mut columns: Vec<(&str, i32)> = Vec::with_capacity(rows.len());
    for row in &rows {
        let name = row.get(0);
        match columns.iter_mut().find(|(known, _)| *known == name) {
            Some(column) => column.1 = size(row),
            None => columns.push((name, size(row))),
        }
    }
    let mut kept = Vec::with_capacity(columns.len());
    for column in columns {
        if filters.column(schema, table, column.0)? {
            kept.push(column);
        }
    }
    let columns = kept;
    let columns = match <[_; 3]>::try_from(columns) {
        Ok(columns) => columns,
        Err(columns) => return Ok(Some(counted(raw, columns.len()))),
    };
    let error = misnamed(raw, &columns, config.watermarks == Watermarks::InsertDelete);
    undersized(raw, &columns);
    Ok(error)
}

fn counted(raw: &str, count: usize) -> String {
    format!(
        "Signal data collection '{raw}' has {count} columns; exactly 3 are required. Adjust the \
         table or column.include.list/column.exclude.list accordingly."
    )
}

fn unresolved(raw: &str, mut ids: Vec<String>) -> String {
    ids.sort_unstable();
    match &ids[..] {
        [] => format!("Signal data collection '{raw}' does not exist."),
        [only] => format!("signal.data.collection must be '{only}', not '{raw}'."),
        _ => format!("signal.data.collection must be one of [{}], not '{raw}'.", ids.join(", ")),
    }
}

fn misnamed(raw: &str, columns: &[(&str, i32); 3], insert_delete: bool) -> Option<String> {
    let mut error = None;
    let misnamed = columns
        .iter()
        .zip(EXPECTED)
        .enumerate()
        .filter(|(_, ((name, _), expected))| !same(name, expected));
    for (at, ((name, _), expected)) in misnamed {
        if at == 0 && insert_delete {
            error = Some(format!(
                "Signal data collection '{raw}' first column must be named '{expected}' for the \
                 insert_delete watermarking strategy, but is '{name}'."
            ));
        } else {
            let place = at + 1;
            tracing::warn!(
                "{PREFIX} Signal data collection '{raw}' column {place} is named '{name}'; \
                 '{expected}' is recommended."
            );
        }
    }
    error
}

fn undersized(raw: &str, columns: &[(&str, i32); 3]) {
    let small =
        columns.iter().zip(SIZES).filter(|((_, size), minimum)| (1..*minimum).contains(size));
    for ((name, size), minimum) in small {
        tracing::warn!(
            "{PREFIX} Signal data collection '{raw}' column '{name}' has size {size}; at least \
             {minimum} is recommended to avoid truncating signal payloads."
        );
    }
}

fn same(name: &str, expected: &str) -> bool {
    let folded = |letter: char| match letter {
        'ı' | 'İ' => 'i',
        letter => letter.to_ascii_lowercase(),
    };
    name.chars().map(folded).eq(expected.chars())
}

fn size(column: &Row) -> i32 {
    let (oid, modifier) = (column.get(1), column.get(2));
    if column.get::<_, i8>(3) != DOMAIN {
        return precision(oid, modifier);
    }
    match (column.get(4), column.get(5)) {
        (base, -1) => precision(base, modifier),
        (NUMERIC, domain) => precision(NUMERIC, domain),
        (_, domain) => domain,
    }
}

fn element(oid: u32) -> u32 {
    let array = Type::from_oid(oid).filter(|known| known.name().starts_with('_'));
    match array.as_ref().map(Type::kind) {
        Some(Kind::Array(member)) if member.oid() != INTERVAL => member.oid(),
        _ => oid,
    }
}

fn precision(oid: u32, modifier: i32) -> i32 {
    let seconds = match modifier {
        -1 => 7,
        0 => 0,
        1 => 3,
        digits => digits + 1,
    };
    match element(oid) {
        INT2 => 5,
        INT4 | OID => 10,
        INT8 => 19,
        FLOAT4 => 8,
        FLOAT8 => 17,
        NUMERIC if modifier == -1 => 0,
        NUMERIC => ((modifier - 4) >> 16) & 0xFFFF,
        CHAR | BOOL => 1,
        BPCHAR | VARCHAR | VARBIT if modifier == -1 => UNKNOWN,
        BPCHAR | VARCHAR => modifier - 4,
        BIT | VARBIT => modifier,
        DATE => 13,
        TIME => 8 + seconds,
        TIMETZ => 14 + seconds,
        TIMESTAMP => 22 + seconds,
        TIMESTAMPTZ => 28 + seconds,
        INTERVAL => 49,
        _ => UNKNOWN,
    }
}

#[cfg(test)]
mod tests {
    use super::{UNKNOWN, precision, same, unresolved};

    #[test]
    fn sizes_follow_the_jdbc_driver() {
        let cases = [
            (1043, 9, 5),
            (1043, -1, UNKNOWN),
            (25, -1, UNKNOWN),
            (1042, 7, 3),
            (21, -1, 5),
            (23, -1, 10),
            (20, -1, 19),
            (1700, -1, 0),
            (1700, 655_366, 10),
            (1083, -1, 15),
            (1083, 4, 13),
            (1083, 0, 8),
            (1266, 2, 17),
            (1114, -1, 29),
            (1114, 3, 26),
            (1184, 1, 31),
            (1184, -1, 35),
            (1186, 3, 49),
            (1007, -1, 10),
            (1015, 14, 10),
            (1187, -1, UNKNOWN),
            (1560, 4, 4),
            (1563, -1, UNKNOWN),
            (2950, -1, UNKNOWN),
        ];
        for (oid, modifier, size) in cases {
            assert_eq!(precision(oid, modifier), size, "{oid} {modifier}");
        }
    }

    #[test]
    fn names_are_compared_like_java_equals_ignore_case() {
        assert!(same("ID", "id"));
        assert!(same("Type", "type"));
        assert!(same("ıd", "id"));
        assert!(same("İD", "id"));
        assert!(!same("ident", "id"));
        assert!(!same("signal_id", "id"));
    }

    #[test]
    fn unresolved_names_list_the_candidates_in_order() {
        assert_eq!(unresolved("x.s", Vec::new()), "Signal data collection 'x.s' does not exist.");
        assert_eq!(
            unresolved("s", vec!["public.s".into()]),
            "signal.data.collection must be 'public.s', not 's'."
        );
        assert_eq!(
            unresolved("s", vec!["b.s".into(), "a.s".into()]),
            "signal.data.collection must be one of [a.s, b.s], not 's'."
        );
    }
}
