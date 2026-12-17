use pg_walstream::Lsn;
use postgres_protocol::escape::escape_identifier;
use rivule_core::{Description, Schema, Type as Connect};
use rivule_engine::Engine;
use tokio_postgres::types::{Kind as TypeKind, Type};
use tokio_postgres::{Client, Config as ClientConfig, Row};

use super::config::{Autocreate, Config, Filters, SESSION_OPTIONS};
use super::error::Error;
use super::kind::Kind;
use super::pgoutput::{Relation, RelationColumn};
use super::source::Source;
use super::table::{Column, Field, Table};
use super::tls;

const BASE: i8 = b'b'.cast_signed();
const TABLES: &str = "SELECT c.oid, n.nspname, c.relname FROM pg_class c \
    JOIN pg_namespace n ON n.oid = c.relnamespace \
    WHERE c.relkind IN ('r', 'p') AND n.nspname !~ '^pg_' \
    AND n.nspname <> 'information_schema' ORDER BY 2, 3";
const COLUMNS: &str = "WITH RECURSIVE base AS ( \
    SELECT a.attnum, a.attname, a.atttypid AS declared, a.atttypid AS oid, a.atttypmod AS modifier, \
        a.attnotnull AS required \
    FROM pg_attribute a WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
    UNION ALL \
    SELECT b.attnum, b.attname, b.declared, t.typbasetype, \
        CASE WHEN b.modifier = -1 THEN t.typtypmod ELSE b.modifier END, b.required OR t.typnotnull \
    FROM base b JOIN pg_type t ON t.oid = b.oid WHERE t.typtype = 'd') \
    SELECT b.attname, b.declared, b.oid, b.modifier, b.required, t.typname, t.typtype, \
        e.oid, e.typname, e.typtype, pg_get_expr(d.adbin, d.adrelid), \
        array_position((k.indkey::int2[])[0:k.indnkeyatts - 1], b.attnum), \
        (SELECT string_agg(enumlabel, ',' ORDER BY enumsortorder) FROM pg_enum \
            WHERE enumtypid = COALESCE(e.oid, t.oid)) \
    FROM base b JOIN pg_type t ON t.oid = b.oid AND t.typtype <> 'd' \
    LEFT JOIN pg_type e ON e.oid = t.typelem AND t.typcategory = 'A' \
    LEFT JOIN pg_attrdef d ON d.adrelid = $1 AND d.adnum = b.attnum \
    LEFT JOIN (SELECT i.indkey, i.indnkeyatts FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
        WHERE i.indrelid = $1 AND i.indisunique AND i.indexprs IS NULL ORDER BY i.indisprimary DESC, c.relname LIMIT 1) k \
        ON true ORDER BY b.attnum";

pub async fn connect(config: &Config) -> Result<Client, Error> {
    let (client, connection) = ClientConfig::new()
        .host(&config.host)
        .port(config.port)
        .user(&config.user)
        .password(&config.password)
        .dbname(&config.database)
        .options(SESSION_OPTIONS)
        .ssl_mode(tls::mode(config.tls))
        .connect(tls::connector(config)?)
        .await?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!(%error, "the catalog connection stopped");
        }
    });
    Ok(client)
}

pub async fn captured_tables(client: &Client, filters: &Filters<'_>) -> Result<Vec<Row>, Error> {
    let mut tables = client.query(TABLES, &[]).await?;
    tables.retain(|row| filters.table(row.get(1), row.get(2)));
    tables.sort_by_key(|row| filters.rank(row.get(1), row.get(2)));
    Ok(tables)
}

pub async fn relation(client: &Client, schema: &str, table: &str) -> Result<Option<u32>, Error> {
    let query = "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
        WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')";
    Ok(client.query_opt(query, &[&schema, &table]).await?.map(|row| row.get(0)))
}

pub async fn has_rows(client: &Client, schema: &str, table: &str) -> Result<bool, Error> {
    let query = format!("SELECT EXISTS (SELECT FROM {})", qualified(schema, table));
    Ok(client.query_one(&query, &[]).await?.get(0))
}

pub async fn confirmed_lsn(client: &Client, slot: &str) -> Result<Option<Lsn>, Error> {
    let query = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
        WHERE slot_name = $1 AND database = current_database()";
    let Some(row) = client.query_opt(query, &[&slot]).await? else { return Ok(None) };
    Ok(Some(row.get::<_, &str>(0).parse()?))
}

pub async fn has_messages(client: &Client) -> Result<bool, Error> {
    let query = "SELECT current_setting('server_version_num')::int4 >= 140000";
    Ok(client.query_one(query, &[]).await?.get(0))
}

pub async fn current_lsn(client: &Client) -> Result<Lsn, Error> {
    let row = client.query_one("SELECT pg_current_wal_lsn()::text", &[]).await?;
    Ok(row.get::<_, &str>(0).parse()?)
}

pub async fn current_xid(client: &Client) -> Result<u32, Error> {
    let row = client.query_one("SELECT (txid_current() % (2^32)::int8)::oid", &[]).await?;
    Ok(row.get(0))
}

pub async fn ensure_publication(
    client: &Client,
    config: &Config,
    filters: &Filters<'_>,
) -> Result<(), Error> {
    let name = config.publication.as_str();
    let publication = escape_identifier(name);
    let query = "SELECT FROM pg_publication WHERE pubname = $1";
    let exists = client.query_opt(query, &[&name]).await?.is_some();
    let statement = match (config.autocreate, exists) {
        (Autocreate::Filtered, _) => {
            let tables = captured_tables(client, filters).await?;
            let tables = tables
                .iter()
                .map(|row| qualified(row.get(1), row.get(2)))
                .reduce(|list, table| list + ", " + &table)
                .ok_or_else(|| Error::NoTables(name.into()))?;
            let (verb, link) = if exists { ("ALTER", "SET") } else { ("CREATE", "FOR") };
            format!("{verb} PUBLICATION {publication} {link} TABLE {tables}")
        }
        (_, true) => return Ok(()),
        (Autocreate::AllTables, _) => format!("CREATE PUBLICATION {publication} FOR ALL TABLES"),
        (Autocreate::NoTables, _) => format!("CREATE PUBLICATION {publication}"),
        (Autocreate::Disabled, _) => return Err(Error::NoPublication(name.into())),
    };
    Ok(client.batch_execute(&statement).await?)
}

pub fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", escape_identifier(schema), escape_identifier(table))
}

fn topic(prefix: &str, schema: &str, table: &str) -> String {
    format!("{prefix}.{schema}.{table}")
        .replace(|char: char| !char.is_ascii_alphanumeric() && !"._-".contains(char), "_")
}

pub struct Catalog<'c> {
    pub client: &'c Client,
    pub config: &'c Config,
    pub filters: &'c Filters<'c>,
    pub engine: &'c mut Engine,
}

impl Catalog<'_> {
    pub async fn table(&mut self, id: u32, schema: &str, name: &str) -> Result<Table, Error> {
        let rows = self.client.query(COLUMNS, &[&id]).await?;
        self.assemble(schema, name, &rows.iter().map(Definition::from).collect::<Vec<_>>()).await
    }

    pub async fn relation(&mut self, relation: &Relation<'_>) -> Result<Table, Error> {
        let Relation { id, schema, name, .. } = *relation;
        let rows = self.client.query(COLUMNS, &[&id]).await?;
        let columns = relation.columns().map(|column| {
            let column = column?;
            let row = rows.iter().find(|row| {
                row.get::<_, &str>(0) == column.name && row.get::<_, u32>(1) == column.oid
            });
            Ok(match row {
                Some(row) => Definition::from(row).streamed(column.modifier),
                None => Definition::from(column),
            })
        });
        self.assemble(schema, name, &columns.collect::<Result<Vec<_>, Error>>()?).await
    }

    async fn assemble(
        &mut self,
        schema: &str,
        name: &str,
        of: &[Definition<'_>],
    ) -> Result<Table, Error> {
        let visible = |column: &str| self.filters.column(schema, name, column);
        let columns = of.iter().map(|of| of.column(self.config, visible)).collect::<Box<[_]>>();
        let keys = Definition::keys(of);
        let describe = |shape: Schema<'static>, at: usize| match &columns[at].field {
            Some(field) => {
                Ok(shape.field(of[at].name.to_owned(), field.schema(of[at].allowed, self.config)?))
            }
            None => Ok::<_, Error>(shape),
        };
        let mut shown = (0..of.len()).filter(|&at| columns[at].visible);
        let row = shown.try_fold(Schema::from(Connect::Struct).optional(), describe)?;
        let key = keys.iter().copied().try_fold(Connect::Struct.into(), describe)?;
        let description = Description {
            topic: &topic(&self.config.topic_prefix, schema, name),
            key: (!keys.is_empty()).then_some(key),
            row,
        };
        let channel = self.engine.define::<Source>(description).await?;
        let signals = self.config.signals.reads_source() && self.filters.is_signal(schema, name);
        Ok(Table { schema: schema.into(), name: name.into(), columns, keys, signals, channel })
    }
}

struct TypeName<'a> {
    oid: u32,
    name: &'a str,
    class: i8,
}

struct Definition<'a> {
    name: &'a str,
    base: TypeName<'a>,
    element: Option<TypeName<'a>>,
    modifier: i32,
    required: bool,
    default: Option<&'a str>,
    key: Option<i32>,
    streamed: bool,
    allowed: Option<&'a str>,
}

impl Definition<'_> {
    fn keys(columns: &[Self]) -> Box<[usize]> {
        let mut keys =
            (0..columns.len()).filter(|&at| columns[at].key.is_some()).collect::<Box<[_]>>();
        keys.sort_unstable_by_key(|&at| columns[at].key);
        keys
    }

    fn column(&self, config: &Config, visible: impl Fn(&str) -> bool) -> Column {
        let field = self.kind().map(|kind| Field::new(kind, !self.required, self.default, config));
        if field.is_none() {
            tracing::warn!(column = self.name, "the type is not supported, the column is omitted");
        }
        Column { name: self.name.into(), visible: visible(self.name), field }
    }

    const fn streamed(self, modifier: i32) -> Self {
        let modifier = if modifier == -1 { self.modifier } else { modifier };
        Self { modifier, streamed: true, ..self }
    }

    fn kind(&self) -> Option<(Kind, bool)> {
        if self.streamed && self.base.oid == Type::NAME.oid() {
            return Some((Kind::Unstreamed, false));
        }
        let (of, array) = self.element.as_ref().map_or((&self.base, false), |of| (of, true));
        let resolve = if array { Kind::resolve_element } else { Kind::resolve };
        resolve(of.oid, of.name, of.class, self.modifier).map(|kind| (kind, array))
    }
}

impl<'a> From<&'a Row> for Definition<'a> {
    fn from(row: &'a Row) -> Self {
        Self {
            name: row.get(0),
            base: TypeName { oid: row.get(2), name: row.get(5), class: row.get(6) },
            modifier: row.get(3),
            required: row.get(4),
            element: row.get::<_, Option<u32>>(7).map(|oid| TypeName {
                oid,
                name: row.get(8),
                class: row.get(9),
            }),
            default: row.get(10),
            key: row.get(11),
            streamed: false,
            allowed: row.get(12),
        }
    }
}

impl<'a> From<RelationColumn<'a>> for Definition<'a> {
    fn from(column: RelationColumn<'a>) -> Self {
        let element = Type::from_oid(column.oid).and_then(|builtin| match builtin.kind() {
            TypeKind::Array(element) => Some(element.oid()),
            _ => None,
        });
        Self {
            name: column.name,
            base: TypeName { oid: column.oid, name: "", class: BASE },
            element: element.map(|oid| TypeName { oid, name: "", class: BASE }),
            modifier: column.modifier,
            required: false,
            default: None,
            key: None,
            streamed: true,
            allowed: None,
        }
    }
}
