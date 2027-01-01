use std::num::NonZeroU32;

use postgres_protocol::escape::{escape_identifier, escape_literal};
use tokio_postgres::{Client, SimpleColumn, SimpleQueryMessage, SimpleQueryRow};

use super::key::Class;
use super::queue::{Edge, Request};
use crate::error::Error;
use crate::snapshot::short;
use crate::table::{Column, Table};

const ESTIMATE: &str = "SELECT c.reltuples::bigint FROM pg_class c \
    JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2";

pub struct Described;

pub struct Bounded<'q> {
    last: Option<&'q Edge>,
    end: &'q Edge,
}

pub struct Chunk<'q, S> {
    client: &'q Client,
    request: &'q Request,
    table: &'q Table,
    keys: Box<[usize]>,
    filtered: bool,
    state: S,
}

pub struct Filled {
    pub rows: Vec<SimpleQueryRow>,
    pub picks: Box<[Option<usize>]>,
    pub end: Edge,
}

impl<'q> Chunk<'q, Described> {
    pub fn describe(
        client: &'q Client,
        request: &'q Request,
        table: &'q Table,
        filtered: bool,
    ) -> Result<Self, Error> {
        let keys = match &request.surrogate {
            Some(key) => {
                table.columns.iter().position(|column| column.name == *key).into_iter().collect()
            }
            None => table.keys.iter().copied().collect::<Box<[_]>>(),
        };
        if keys.is_empty() {
            return Err(Error::NoKey);
        }
        Ok(Self { client, request, table, keys, filtered, state: Described })
    }

    pub async fn last_edge(&self) -> Result<Option<Edge>, Error> {
        let columns = list(self.columns().map(|column| escape_identifier(&column.name)));
        let order = list(self.columns().map(|column| escape_identifier(&column.name) + " DESC"));
        let condition = self.request.condition.iter().map(|text| format!(" WHERE ({text})"));
        let query = format!(
            "SELECT {columns} FROM {}{} ORDER BY {order} LIMIT 1",
            self.table.qualified(),
            condition.collect::<String>()
        );
        let rows = rows(self.client, &query).await?;
        Ok(rows.first().map(|row| edge(row, 0..self.keys.len())))
    }

    pub async fn total(&self, end: &Edge) -> Option<u64> {
        let total = self.count(end).await;
        let total = total.inspect_err(|error| {
            let cause: &dyn std::error::Error = error;
            let (schema, table) = self.table.names();
            tracing::warn!(
                error = cause,
                "Failed to count rows for table '{schema}.{table}' during incremental snapshot; total row count will be omitted"
            );
        });
        total.ok().and_then(|total| u64::try_from(total).ok())
    }

    async fn count(&self, end: &Edge) -> Result<i64, Error> {
        let condition = &self.request.condition;
        let (schema, table) = self.table.names();
        if condition.is_none() {
            match self.client.query_opt(ESTIMATE, &[&schema, &table]).await {
                Ok(estimate) => {
                    let estimate = estimate.map(|row| row.get(0)).filter(|&rows: &i64| rows > 0);
                    if let Some(estimate) = estimate {
                        return Ok(estimate);
                    }
                }
                Err(error) => {
                    let cause: &dyn std::error::Error = &error;
                    tracing::warn!(
                        error = cause,
                        "Unable to read row count estimate for table '{schema}.{table}' from pg_class; incremental snapshot will fall back to an exact count"
                    );
                }
            }
        }
        let until = bound(self.columns(), "<=", end);
        let query = count_query(&self.table.qualified(), &until, condition.as_deref());
        Ok(self.client.query_one(&query, &[]).await?.get(0))
    }

    pub fn classes(&self, warn: bool) -> Box<[Class]> {
        let classes = self.columns().map(|column| {
            Class::of(column).unwrap_or_else(|| {
                if warn {
                    let (schema, table) = self.table.names();
                    tracing::warn!(
                        column = &*column.name,
                        "the key column of '{schema}.{table}' is saved in the incremental snapshot offset as text, which Debezium would not compare as its type"
                    );
                }
                Class::Text
            })
        });
        classes.collect()
    }

    pub fn fits(&self, edge: &Edge) -> Result<(), Error> {
        fits(self.keys.len(), edge)
    }

    pub fn between(self, last: Option<&'q Edge>, end: &'q Edge) -> Chunk<'q, Bounded<'q>> {
        let Self { client, request, table, keys, filtered, state: Described } = self;
        Chunk { client, request, table, keys, filtered, state: Bounded { last, end } }
    }
}

impl Chunk<'_, Bounded<'_>> {
    pub async fn read(self, size: NonZeroU32) -> Result<Option<Filled>, Error> {
        let Bounded { last, end } = self.state;
        let window = Window {
            after: last.map(|last| bound(self.columns(), ">", last)),
            until: bound(self.columns(), "<=", end),
            order: list(self.columns().map(|column| escape_identifier(&column.name))),
        };
        let columns = projection(&self.table.columns, &self.table.keys, self.filtered);
        let select = format!("SELECT {columns} FROM {}", self.table.qualified());
        let query = chunk_query(&select, &window, self.request.condition.as_deref(), size);
        let mut picks = None;
        let mut rows = Vec::new();
        for message in self.client.simple_query(&query).await? {
            match message {
                SimpleQueryMessage::RowDescription(columns) => {
                    let names = columns.iter().map(SimpleColumn::name).collect::<Vec<_>>();
                    let picked = self.table.pick(&names);
                    picks = Some(picked.map_err(|name| self.table.no_column(name, &names))?);
                }
                SimpleQueryMessage::Row(row) => rows.push(row),
                _ => {}
            }
        }
        let picks = picks.unwrap_or_else(|| (0..self.table.columns.len()).map(Some).collect());
        let columns = &self.table.columns;
        let cut = |keys: &[usize]| short(columns, keys, &picks);
        if !rows.is_empty() && (cut(&self.table.keys) || cut(&self.keys)) {
            return Err(Error::RowSize);
        }
        let keys = self.keys.iter().map(|&at| picks[at]);
        let Some(end) = rows.last().map(|row| picked(row, keys)) else {
            return Ok(None);
        };
        Ok(Some(Filled { rows, picks, end }))
    }
}

impl<S> Chunk<'_, S> {
    fn columns(&self) -> impl Iterator<Item = &Column> {
        self.keys.iter().map(|&at| &self.table.columns[at])
    }
}

fn projection(columns: &[Column], keys: &[usize], filtered: bool) -> String {
    if !filtered {
        return "*".into();
    }
    let columns = columns.iter().enumerate();
    let columns = columns.filter(|(at, column)| keys.contains(at) || column.visible);
    list(columns.map(|(_, column)| escape_identifier(&column.name)))
}

fn fits(keys: usize, edge: &Edge) -> Result<(), Error> {
    match edge.len() {
        length if length == keys => Ok(()),
        length => Err(Error::KeyLength(length, keys)),
    }
}

async fn rows(client: &Client, query: &str) -> Result<Vec<SimpleQueryRow>, Error> {
    let messages = client.simple_query(query).await?.into_iter();
    let rows = messages.filter_map(|message| match message {
        SimpleQueryMessage::Row(row) => Some(row),
        _ => None,
    });
    Ok(rows.collect())
}

struct Window {
    after: Option<String>,
    until: String,
    order: String,
}

fn chunk_query(select: &str, window: &Window, condition: Option<&str>, size: NonZeroU32) -> String {
    let Window { after, until, order } = window;
    let after = after.as_ref().map(|after| format!("{after} AND "));
    let condition = condition.map(|text| format!(" AND ({text})"));
    format!(
        "{select} WHERE {}{until}{} ORDER BY {order} LIMIT {size}",
        after.unwrap_or_default(),
        condition.unwrap_or_default()
    )
}

fn count_query(table: &str, until: &str, condition: Option<&str>) -> String {
    let condition = condition.map(|text| format!(" AND {text}"));
    format!("SELECT COUNT(1) FROM {table} WHERE {until}{}", condition.unwrap_or_default())
}

fn edge(row: &SimpleQueryRow, columns: impl Iterator<Item = usize>) -> Edge {
    picked(row, columns.map(Some))
}

fn picked(row: &SimpleQueryRow, columns: impl Iterator<Item = Option<usize>>) -> Edge {
    columns.map(|at| at.and_then(|at| row.get(at)).map(Into::into)).collect()
}

fn list(items: impl Iterator<Item = String>) -> String {
    items.reduce(|list, item| list + ", " + &item).unwrap_or_default()
}

fn bound<'c>(columns: impl Iterator<Item = &'c Column>, operator: &str, edge: &Edge) -> String {
    let parts = columns.zip(edge).flat_map(|(column, value)| {
        let name = escape_identifier(&column.name);
        let null = format!("{name} IS NULL");
        let null = column.is_optional().then(|| (null, value.is_none().to_string()));
        null.into_iter().chain(value.as_ref().map(|value| (name, escape_literal(value))))
    });
    let (names, values) = parts.unzip::<_, _, Vec<_>, Vec<_>>();
    format!("ROW({}) {operator} ROW({})", names.join(", "), values.join(", "))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::{Column, Edge, Window, bound, chunk_query, count_query, fits, projection};
    use crate::error::Error;

    #[test]
    fn the_first_chunk_is_bounded_by_the_largest_key_like_java() {
        let window = |after: Option<&str>| Window {
            after: after.map(Into::into),
            until: "ROW(\"a\") <= ROW('9')".into(),
            order: "\"a\"".into(),
        };
        let size = NonZeroU32::MIN;
        assert_eq!(
            chunk_query("SELECT * FROM t", &window(None), None, size),
            r#"SELECT * FROM t WHERE ROW("a") <= ROW('9') ORDER BY "a" LIMIT 1"#
        );
        assert_eq!(
            chunk_query(
                "SELECT * FROM t",
                &window(Some("ROW(\"a\") > ROW('3')")),
                Some("b = 1"),
                size
            ),
            r#"SELECT * FROM t WHERE ROW("a") > ROW('3') AND ROW("a") <= ROW('9') AND (b = 1) ORDER BY "a" LIMIT 1"#
        );
    }

    #[test]
    fn the_count_appends_the_condition_bare_like_java() {
        let query = count_query("\"s\".\"t\"", "ROW(\"a\") <= ROW(1)", Some("a = 1 OR b = 2"));
        assert_eq!(
            query,
            r#"SELECT COUNT(1) FROM "s"."t" WHERE ROW("a") <= ROW(1) AND a = 1 OR b = 2"#
        );
        assert_eq!(count_query("t", "x", None), "SELECT COUNT(1) FROM t WHERE x");
    }

    fn column(name: &str) -> Column {
        Column { name: name.into(), label: None, visible: true, field: None, mapping: None }
    }

    #[test]
    fn chunks_select_every_column_unless_columns_are_filtered_like_java() {
        let mut columns = [column("id"), column("a b"), column("hidden")];
        assert_eq!(projection(&columns, &[0], false), "*");
        columns[0].visible = false;
        columns[2].visible = false;
        assert_eq!(projection(&columns, &[0], true), r#""id", "a b""#);
        assert_eq!(projection(&columns, &[2], true), r#""a b", "hidden""#);
    }

    #[test]
    fn nulls_come_after_every_value() {
        let columns = [column("a"), column("b")];
        let edge: Edge = [None, Some("it's".into())].into();
        assert_eq!(
            bound(columns.iter(), ">", &edge),
            r#"ROW("a" IS NULL, "b" IS NULL, "b") > ROW(true, false, 'it''s')"#
        );
    }

    #[test]
    fn a_stored_position_goes_on_with_new_key_columns_of_the_same_count_like_java() {
        let edge: Edge = [Some("1".into()), None].into();
        assert!(fits(2, &edge).is_ok());
        for keys in [1, 3] {
            let error = fits(keys, &edge).expect_err("another length");
            assert!(matches!(error, Error::KeyLength(2, found) if found == keys));
            assert!(error.skips_table());
        }
    }
}
