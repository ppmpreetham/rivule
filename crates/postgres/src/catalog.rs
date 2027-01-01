use std::borrow::Cow;
use std::error::Error as StdError;
use std::io;

use pg_walstream::{Lsn, PgReplicationConnection};
use postgres_protocol::escape::escape_identifier;
use rivule_core::{
    ColumnDefinition, Description, Form, JavaText, Schema, TableDefinition, Type as Connect,
    java_zone, java_zone_offset, same_name,
};
use rivule_engine::Engine;
use tokio::sync::oneshot;
use tokio_postgres::config::{SslMode, SslNegotiation};
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::types::{Kind as TypeKind, Type};
use tokio_postgres::{Client, Config as ClientConfig, Error as PgError, NoTls, Row, Socket};

use super::config::{Action, Autocreate, Config, Filters, offset_session, session_options};
use super::error::Error;
use super::kind::{DECIMAL, Kind, NUMERIC, VARIABLE_LENGTH};
use super::literal::struct_default;
use super::mapping::{Mapping, truncates};
use super::pgoutput::{Relation, RelationColumn};
use super::table::{Column, Field, Table};
use super::timescale::{self, Hypertables};
use super::tls::{self, Fallback};
use super::value::{Setup, Value};

macro_rules! labels {
    () => {
        "(SELECT string_agg(enumlabel, ',' ORDER BY enumsortorder) FROM pg_enum \
            WHERE enumtypid = COALESCE(e.oid, t.oid))"
    };
}

macro_rules! element {
    () => {
        "LEFT JOIN pg_type e ON e.oid = t.typelem AND t.typcategory = 'A'"
    };
}

const BASE: i8 = b'b'.cast_signed();
const UNSET: i32 = -1;
const ENUM: i8 = b'e'.cast_signed();
const TABLES: &str = "SELECT c.oid, n.nspname, c.relname FROM pg_class c \
    JOIN pg_namespace n ON n.oid = c.relnamespace \
    WHERE c.relkind IN ('r', 'p') AND n.nspname !~ '^pg_' \
    AND n.nspname <> 'information_schema' ORDER BY 2, 3";
const COLUMNS: &str = concat!(
    "WITH RECURSIVE base AS ( \
    SELECT a.attnum, a.attname, a.atttypid AS declared, a.atttypid AS oid, a.atttypmod AS modifier, \
        a.attnotnull AS required, \
        COALESCE(to_jsonb(a) ->> 'attgenerated', '') <> '' AS generated \
    FROM pg_attribute a WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
    UNION ALL \
    SELECT b.attnum, b.attname, b.declared, t.typbasetype, \
        CASE WHEN b.modifier = -1 THEN t.typtypmod ELSE b.modifier END, b.required OR t.typnotnull, \
        b.generated \
    FROM base b JOIN pg_type t ON t.oid = b.oid WHERE t.typtype = 'd') \
    SELECT b.attname, b.declared, b.oid, b.modifier, b.required, t.typname, t.typtype, \
        e.oid, e.typname, e.typtype, pg_get_expr(d.adbin, d.adrelid), \
        array_position((k.indkey::int2[])[0:k.indnkeyatts - 1], b.attnum), \
        ",
    labels!(),
    ", (SELECT typname FROM pg_type WHERE oid = b.declared), col_description($1, b.attnum), \
        b.generated \
    FROM base b JOIN pg_type t ON t.oid = b.oid AND t.typtype <> 'd' \
    ",
    element!(),
    " LEFT JOIN pg_attrdef d ON d.adrelid = $1 AND d.adnum = b.attnum \
    LEFT JOIN (SELECT i.indkey, i.indnkeyatts FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
        WHERE i.indrelid = $1 AND i.indisunique AND i.indexprs IS NULL ORDER BY i.indisprimary DESC, c.relname LIMIT 1) k \
        ON true ORDER BY b.attnum"
);
const TYPES: &str = concat!(
    "WITH RECURSIVE base AS ( \
    SELECT t.oid AS declared, t.oid, -1 AS modifier FROM pg_type t WHERE t.oid = ANY($1) \
    UNION ALL \
    SELECT b.declared, t.typbasetype, CASE WHEN b.modifier = -1 THEN t.typtypmod ELSE b.modifier END \
    FROM base b JOIN pg_type t ON t.oid = b.oid WHERE t.typtype = 'd') \
    SELECT b.declared, t.typname, t.typtype, e.oid, e.typname, e.typtype, ",
    labels!(),
    ", t.oid, b.modifier, (SELECT typname FROM pg_type WHERE oid = b.declared) \
    FROM base b JOIN pg_type t ON t.oid = b.oid AND t.typtype <> 'd' ",
    element!()
);

pub struct Shutdown(Option<oneshot::Receiver<()>>);

impl Shutdown {
    pub async fn happened(&mut self) -> bool {
        match self.0.take() {
            Some(told) => told.await.is_ok(),
            None => false,
        }
    }
}

pub const GENERAL: &str = "Debezium General";
pub const STREAMING: &str = "Debezium Streaming";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Usage {
    General,
    SlotInfo,
    DropSlot,
    Timescale,
    Validate,
}

pub struct Endpoint<'a> {
    pub host: &'a str,
    pub port: u16,
    pub user: &'a str,
    pub password: Option<&'a str>,
    pub database: &'a str,
    pub tls: &'a tls::Settings,
    pub usage: Usage,
}

impl Usage {
    const fn application(self) -> &'static str {
        match self {
            Self::General => GENERAL,
            Self::SlotInfo => "Debezium Slot Info",
            Self::DropSlot => "Debezium Drop Slot",
            Self::Timescale => "Debezium TimescaleDB metadata",
            Self::Validate => "Debezium Validate Connection",
        }
    }

    const fn stopped(self) -> &'static str {
        match self {
            Self::General | Self::SlotInfo | Self::DropSlot | Self::Validate => {
                "the catalog connection stopped"
            }
            Self::Timescale => "the TimescaleDB metadata connection stopped",
        }
    }
}

pub async fn connect(config: &Config, usage: Usage) -> Result<(Client, Shutdown), Error> {
    open(&config.endpoint(usage)).await
}

pub async fn open(to: &Endpoint<'_>) -> Result<(Client, Shutdown), Error> {
    match attempt(to).await {
        Err(Error::Query(error))
            if to.usage != Usage::Timescale
                && error.code() == Some(&SqlState::INVALID_PARAMETER_VALUE)
                && offset_session(true) =>
        {
            tracing::warn!(
                zone = java_zone(),
                session = java_zone_offset(),
                "the server does not know the time zone, so database sessions use its offset rules"
            );
            let retried = attempt(to).await;
            if retried.is_err() {
                offset_session(false);
            }
            retried
        }
        result => result,
    }
}

async fn attempt(to: &Endpoint<'_>) -> Result<(Client, Shutdown), Error> {
    let session = to.tls.load();
    let mut client = ClientConfig::new();
    client
        .host(to.host)
        .port(to.port)
        .user(to.user)
        .dbname(to.database)
        .application_name(to.usage.application())
        .ssl_mode(session.ssl_mode())
        .ssl_negotiation(session.negotiation());
    if let Some(password) = to.password {
        client.password(password);
    }
    if to.usage != Usage::Timescale {
        client.options(session_options());
    }
    let usage = to.usage;
    let fallback = session.fallback();
    let first = match fallback {
        Fallback::Encrypted => start(&client, NoTls, usage).await,
        Fallback::Never | Fallback::Plain => start(&client, session.connector(), usage).await,
    };
    let error = match first {
        Ok(connected) => return Ok(connected),
        Err(error) => error,
    };
    let retried = match fallback {
        Fallback::Encrypted if refused(&error) || failed_io(&error) => {
            upgraded(&mut client, to, usage).await
        }
        Fallback::Plain if refused(&error) => {
            client.ssl_mode(SslMode::Disable).ssl_negotiation(SslNegotiation::Postgres);
            start(&client, NoTls, usage).await.map_err(Error::from)
        }
        _ => return Err(error.into()),
    };
    retried.map_err(|retry| {
        let retry: &dyn StdError = &retry;
        tracing::warn!(error = retry, "the connection failed again with the other TLS mode");
        error.into()
    })
}

async fn upgraded(
    client: &mut ClientConfig,
    to: &Endpoint<'_>,
    usage: Usage,
) -> Result<(Client, Shutdown), Error> {
    let session = to.tls.encrypted();
    client.ssl_mode(SslMode::Require).ssl_negotiation(session.negotiation());
    Ok(start(client, session.connector(), usage).await?)
}

fn refused(error: &PgError) -> bool {
    error.code() == Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
}

fn failed_io(error: &PgError) -> bool {
    error.is_closed() || StdError::source(error).is_some_and(<dyn StdError>::is::<io::Error>)
}

async fn start<T>(
    client: &ClientConfig,
    tls: T,
    usage: Usage,
) -> Result<(Client, Shutdown), PgError>
where
    T: MakeTlsConnect<Socket>,
    T::Stream: Send + 'static,
{
    let (client, connection) = client.connect(tls).await?;
    let (shut, shutdown) = oneshot::channel();
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            if error.code() == Some(&SqlState::ADMIN_SHUTDOWN) {
                shut.send(()).ok();
            }
            tracing::error!(%error, "{}", usage.stopped());
        }
    });
    Ok((client, Shutdown(Some(shutdown))))
}

pub async fn limit(client: &Client, config: &Config) -> Result<(), Error> {
    let limit = config.query_timeout.min(i32::MAX.cast_unsigned());
    Ok(client.batch_execute(&format!("SET statement_timeout = {limit}")).await?)
}

pub async fn reconnect(config: &Config) -> Result<Client, Error> {
    let (client, _) = connect(config, Usage::General).await?;
    limit(&client, config).await?;
    Ok(client)
}

pub async fn captured_tables(client: &Client, filters: &Filters<'_>) -> Result<Vec<Row>, Error> {
    let mut tables = client.query(TABLES, &[]).await?;
    tables.retain(|row| filters.table(row.get(1), row.get(2)));
    tables.sort_by_cached_key(|row| order(filters, table_name(row)));
    Ok(tables)
}

fn order(filters: &Filters<'_>, name: String) -> (usize, JavaText<String>) {
    (filters.rank(&name), JavaText(name))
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

pub async fn row_count(client: &Client, schema: &str, table: &str) -> Result<i64, Error> {
    let query = format!("SELECT COUNT(1) FROM {}", qualified(schema, table));
    Ok(client.query_one(&query, &[]).await?.get(0))
}

pub async fn wal_end(replication: &mut PgReplicationConnection) -> Result<Lsn, Error> {
    let system = replication.identify_system_async().await?;
    Ok(system.get_value(0, 2).ok_or(Error::Malformed)?.parse()?)
}

pub async fn has_messages(client: &Client) -> Result<bool, Error> {
    let query = "SELECT current_setting('server_version_num')::int4 >= 140000";
    Ok(client.query_one(query, &[]).await?.get(0))
}

pub async fn current_lsn(client: &Client) -> Result<Lsn, Error> {
    let query = "SELECT (CASE pg_is_in_recovery() WHEN 't' THEN pg_last_wal_receive_lsn() ELSE pg_current_wal_lsn() END)::text";
    let row = client.query_one(query, &[]).await?;
    Ok(row.get::<_, Option<&str>>(0).ok_or(Error::Malformed)?.parse()?)
}

pub async fn current_xid(client: &Client) -> Result<Option<u64>, Error> {
    let query = "SELECT (CASE pg_is_in_recovery() WHEN 't' THEN 0 ELSE txid_current() END)::int8";
    let xid = client.query_one(query, &[]).await?.get::<_, i64>(0);
    Ok((xid > 0).then_some(xid.cast_unsigned()))
}

pub async fn transaction_micros(client: &Client) -> Result<i64, Error> {
    let row = client
        .query_one("SELECT (EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000000)::int8", &[])
        .await?;
    Ok(row.get(0))
}

pub async fn ensure_publication(
    client: &Client,
    config: &Config,
    filters: &Filters<'_>,
) -> Result<(), Error> {
    tracing::info!("Initializing PgOutput logical decoder publication");
    let name = config.publication.as_str();
    let publication = escape_identifier(name);
    let query = "SELECT puballtables FROM pg_publication WHERE pubname = $1";
    let all = client.query_opt(query, &[&name]).await?.map(|row| row.get::<_, bool>(0));
    let exists = all.is_some();
    if !exists {
        tracing::info!("Creating new publication '{name}' for plugin 'PGOUTPUT'");
    }
    let published = match (config.autocreate, exists) {
        (Autocreate::Filtered, _) if all == Some(true) => {
            return Err(Error::AllTables(name.into(), config.database.as_str().into()));
        }
        (Autocreate::Filtered, _) => {
            let tables = captured_tables(client, filters).await?;
            if exists && tables.is_empty() {
                tracing::warn!("No table filters found for filtered publication {name}");
                return Ok(());
            }
            if exists {
                let query = "SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname = $1";
                match client.query(query, &[&name]).await {
                    Ok(current) => {
                        let mut desired = tables
                            .iter()
                            .map(|row| (row.get::<_, &str>(1), row.get::<_, &str>(2)))
                            .collect::<Vec<_>>();
                        let mut current = current
                            .iter()
                            .map(|row| (row.get::<_, &str>(0), row.get::<_, &str>(1)))
                            .collect::<Vec<_>>();
                        desired.sort_unstable();
                        desired.dedup();
                        current.sort_unstable();
                        if desired == current {
                            tracing::info!(
                                "Publication '{name}' is already up to date with desired tables"
                            );
                            return Ok(());
                        }
                    }
                    Err(error) => tracing::info!(
                        %error,
                        "Unable to determine current publication tables for '{name}', will update publication to ensure synchronization"
                    ),
                }
            }
            let tables = tables
                .iter()
                .map(|row| qualified(row.get(1), row.get(2)))
                .reduce(|list, table| list + ", " + &table)
                .ok_or_else(|| Error::NoTables(name.into()))?;
            if exists { Published::Altered(tables) } else { Published::Listed(tables) }
        }
        (_, true) => return Ok(()),
        (Autocreate::AllTables, _) => Published::All,
        (Autocreate::NoTables, _) => Published::Empty,
        (Autocreate::Disabled, _) => return Err(Error::NoPublication),
    };
    let options = options(config, !matches!(published, Published::Altered(_)));
    let (action, statement) = published.statement(&publication, &options);
    tracing::info!("{action} with statement '{statement}'");
    let limit = config.statement_timeout();
    let timed = format!("SET LOCAL statement_timeout = {limit}; {statement}");
    client.batch_execute(&timed).await.map_err(Error::from).map_err(|error| {
        if error.timed_out() { Error::PublicationTimeout(Box::new(error)) } else { error }
    })
}

enum Published {
    Listed(String),
    Altered(String),
    All,
    Empty,
}

impl Published {
    fn statement(self, publication: &str, options: &str) -> (&'static str, String) {
        match self {
            Self::Listed(tables) => (
                "Creating Publication",
                format!("CREATE PUBLICATION {publication} FOR TABLE {tables}{options};"),
            ),
            Self::Altered(tables) => (
                "Updating Publication",
                format!("ALTER PUBLICATION {publication} SET TABLE {tables}{options};"),
            ),
            Self::All => (
                "Creating Publication",
                format!("CREATE PUBLICATION {publication} FOR ALL TABLES{options};"),
            ),
            Self::Empty => {
                ("Creating publication", format!("CREATE PUBLICATION {publication}{options};"))
            }
        }
    }
}

fn options(config: &Config, created: bool) -> String {
    let root =
        (created && config.via_partition_root).then(|| "publish_via_partition_root = true".into());
    let publish = config
        .published()
        .map(|kinds| format!("publish = '{}'", kinds.collect::<Vec<_>>().join(",")));
    let options = root.into_iter().chain(publish).collect::<Vec<String>>();
    if options.is_empty() { String::new() } else { format!(" WITH ({})", options.join(", ")) }
}

pub fn table_name(row: &Row) -> String {
    format!("{}.{}", row.get::<_, &str>(1), row.get::<_, &str>(2))
}

impl<'c, 'h> Catalog<'c, 'h> {
    pub const fn new(
        client: &'c Client,
        config: &'c Config,
        filters: &'c Filters<'c>,
        engine: &'c mut Engine,
        hypertables: &'c mut [Hypertables<'h>],
    ) -> Self {
        Self { client, config, filters, engine, hypertables }
    }
}

pub fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", escape_identifier(schema), escape_identifier(table))
}

pub struct Catalog<'c, 'h> {
    pub client: &'c Client,
    pub config: &'c Config,
    pub filters: &'c Filters<'c>,
    pub engine: &'c mut Engine,
    pub hypertables: &'c mut [Hypertables<'h>],
}

impl Catalog<'_, '_> {
    pub async fn table(&mut self, id: u32, schema: &str, name: &str) -> Result<Table, Error> {
        self.columns(id, schema, name, true).await
    }

    pub async fn current(&mut self, schema: &str, name: &str) -> Result<Table, Error> {
        let found = relation(self.client, schema, name).await?;
        let id = found.filter(|_| self.filters.table(schema, name)).ok_or(Error::NoTable)?;
        self.columns(id, schema, name, false).await
    }

    async fn columns(
        &mut self,
        id: u32,
        schema: &str,
        name: &str,
        generated: bool,
    ) -> Result<Table, Error> {
        let rows = self.client.query(COLUMNS, &[&id]).await?;
        let comments = self.config.comments;
        let rows = rows.iter().filter(|row| generated || !row.get::<_, bool>(15));
        let of = rows.map(|row| Definition::from(row).noted(comments));
        self.assemble(schema, name, &of.collect::<Vec<_>>()).await
    }

    pub async fn relation(&mut self, relation: &Relation<'_>) -> Result<Table, Error> {
        let Relation { id, schema, name, .. } = *relation;
        let rows = self.client.query(COLUMNS, &[&id]).await?;
        let columns = relation.columns().collect::<Result<Vec<_>, Error>>()?;
        let row = |column: &RelationColumn<'_>| {
            rows.iter().find(|row| row.get::<_, &str>(0) == column.name)
        };
        let uncataloged = columns
            .iter()
            .filter(|column| row(column).is_none_or(|row| row.get::<_, u32>(1) != column.oid));
        let types = self.types(uncataloged.map(|column| column.oid)).await?;
        let of = columns.iter().map(|&column| {
            let catalog = |row| Definition::from(row).noted(self.config.comments);
            match row(&column) {
                Some(row) if row.get::<_, u32>(1) == column.oid => {
                    catalog(row).streamed(column.modifier)
                }
                Some(row) => catalog(row).retyped(column, &types),
                None => Definition::related(column, &types),
            }
        });
        self.assemble(schema, name, &of.collect::<Vec<_>>()).await
    }

    async fn types(&self, oids: impl Iterator<Item = u32>) -> Result<Vec<Row>, Error> {
        let oids = oids.filter(|&oid| Type::from_oid(oid).is_none()).collect::<Vec<u32>>();
        Ok(if oids.is_empty() { Vec::new() } else { self.client.query(TYPES, &[&oids]).await? })
    }

    pub async fn listed(
        &mut self,
        schema: &str,
        name: &str,
        table: &TableDefinition<'_>,
    ) -> Result<Table, Error> {
        let columns = table.columns.iter();
        let oids = columns.filter_map(|column| column.native_type?.try_into().ok());
        let types = self.types(oids).await?;
        let columns = table.columns.iter().enumerate();
        let of = columns.map(|(at, column)| Definition::listed(column, table.key(at), &types));
        let of = of.collect::<Vec<_>>();
        let custom =
            !self.filters.key_columns(schema, name, of.iter().map(|of| of.name)).is_empty();
        let repeated =
            repeated_key(table).filter(|&at| !custom && of[at].kind(self.config).is_some());
        if let Some(at) = repeated {
            return Err(Error::Duplicate(self.engine.field_name(of[at].name)?.into()));
        }
        self.assemble(schema, name, &of).await
    }

    async fn assemble(
        &mut self,
        schema: &str,
        name: &str,
        of: &[Definition<'_>],
    ) -> Result<Table, Error> {
        let visible = |column: &str| self.filters.column(schema, name, column);
        let mut columns = of
            .iter()
            .map(|of| of.column(self.config, (schema, name), visible))
            .collect::<Box<[_]>>();
        let keys = self.filters.key_columns(schema, name, of.iter().map(|of| of.name));
        let keys = if keys.is_empty() { Definition::keys(of) } else { keys };
        if let Some(twice) = keys.iter().enumerate().find(|&(at, key)| keys[..at].contains(key)) {
            return Err(Error::Duplicate(of[*twice.1].name.into()));
        }
        let actions = of
            .iter()
            .map(|of| self.filters.action(schema, name, of.name, of.matched_type()))
            .collect::<Box<[_]>>();
        for (at, column) in columns.iter_mut().enumerate() {
            if let Some(action) = actions[at].filter(|_| column.visible) {
                column.mapping = Mapping::new(action, of[at].is_string(), of[at].length())?;
            }
            if !column.visible && !keys.contains(&at) {
                continue;
            }
            if let Cow::Owned(adjusted) = self.engine.field_name(&column.name)? {
                column.label = Some(adjusted.into());
            }
        }
        let describe = |shape: Schema<'static>, at: usize, value: bool| match &columns[at].field {
            Some(field) => {
                let column = field.schema(of[at].allowed, self.config)?;
                let column = match actions[at].filter(|_| value) {
                    Some(action) => of[at].altered(column, action)?,
                    None => column,
                };
                let column = match (of[at].comment, &column.doc) {
                    (Some(_), Some(_)) => return Err(Error::Documented(of[at].name.into())),
                    (Some(comment), None) => column.doc(comment.to_owned()),
                    (None, _) => column,
                };
                Ok(shape.field(columns[at].label().to_owned(), column))
            }
            None if of[at].unscaled() => Err(Error::Unscaled(of[at].name.into())),
            None => Ok::<_, Error>(shape),
        };
        let mut shown = (0..of.len()).filter(|&at| columns[at].visible);
        let row = Schema::from(Connect::Struct).optional();
        let row = shown.try_fold(row, |shape, at| describe(shape, at, true))?;
        let mut key = keys.iter().copied();
        let key = key.try_fold(Connect::Struct.into(), |shape, at| describe(shape, at, false))?;
        let chunk = timescale::chunk(self.hypertables, schema, name);
        let description = Description {
            topic: &self.engine.data_topic(schema, name),
            database: Some(&self.config.database),
            table: Some(name),
            key: (!keys.is_empty()).then_some(key),
            row,
            chunk,
        };
        let channel = self.engine.define(description).await?;
        let signals = self.config.signals.reads_source() && self.filters.is_signal(schema, name);
        let id = format!("{schema}.{name}").into();
        Ok(Table { id, dot: schema.len(), columns, keys, signals, channel })
    }
}

struct TypeName<'a> {
    oid: u32,
    name: &'a str,
    class: i8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Typing {
    Native,
    Jdbc(i32),
    Fallback(i32),
}

struct Definition<'a> {
    name: &'a str,
    typing: Typing,
    base: TypeName<'a>,
    element: Option<TypeName<'a>>,
    modifier: i32,
    required: bool,
    default: Option<&'a str>,
    key: Option<i32>,
    streamed: bool,
    allowed: Option<&'a str>,
    declared: Cow<'a, str>,
    comment: Option<&'a str>,
    measure: Option<(i32, Option<i32>)>,
    untyped: bool,
}

impl Definition<'_> {
    fn keys(columns: &[Self]) -> Box<[usize]> {
        let mut keys =
            (0..columns.len()).filter(|&at| columns[at].key.is_some()).collect::<Box<[_]>>();
        keys.sort_unstable_by_key(|&at| columns[at].key);
        keys
    }

    fn column(
        &self,
        config: &Config,
        (schema, table): (&str, &str),
        visible: impl Fn(&str) -> bool,
    ) -> Column {
        let kind = self.kind(config);
        let aliased = self.base.class == ENUM && *self.declared != *self.base.name;
        let optional = (!self.required, self.default.filter(|_| !aliased));
        let field = kind.map(|kind| Field::new(kind, optional, self.type_name(), config));
        if field.is_none() && !self.unscaled() {
            tracing::warn!(column = self.name, "the type is not supported, the column is omitted");
        }
        let setup = Setup { config, form: Form::TEXT };
        let declared = |(kind, array): (Kind, bool), expression| {
            let structured = !array && kind.is_struct(config.decimal);
            let text = structured.then(|| struct_default(kind, self.type_name(), expression))??;
            Value::declared(kind, false, &text, setup).map(|_| ())
        };
        if kind.zip(self.default).and_then(|(kind, default)| declared(kind, default)).is_some() {
            tracing::warn!(
                "Struct can't be used as default value for column '{schema}.{table}.{}', will use null instead.",
                self.name
            );
        }
        let visible = visible(self.name);
        Column { name: self.name.into(), label: None, visible, field, mapping: None }
    }

    fn unscaled(&self) -> bool {
        let numeric = |code| matches!(code, NUMERIC | DECIMAL);
        let scale = self.measure.is_some_and(|(_, scale)| scale.is_none());
        scale
            && self.element.is_none()
            && matches!(self.typing, Typing::Jdbc(code) | Typing::Fallback(code) if numeric(code))
    }

    fn is_string(&self) -> bool {
        let strings = [Type::CHAR, Type::BPCHAR, Type::VARCHAR, Type::TEXT, Type::NAME];
        self.element.is_none()
            && (self.base.class == ENUM || strings.iter().any(|kind| kind.oid() == self.base.oid))
    }

    fn altered(
        &self,
        schema: Schema<'static>,
        action: Action<'_>,
    ) -> Result<Schema<'static>, Error> {
        Ok(match action {
            Action::Propagate if self.untyped => return Err(Error::Untyped),
            Action::Propagate => self.propagated(schema),
            Action::Truncate(limit) if truncates(limit, self.length()) => {
                schema.parameter("truncateLength", limit.to_string())
            }
            Action::Truncate(_) => schema,
            Action::Mask(_) | Action::Hash(_) => schema.parameter("masked", "true"),
        })
    }

    fn matched_type(&self) -> &str {
        if self.untyped { "null" } else { self.type_name() }
    }

    fn unbounded(&self) -> bool {
        self.streamed || self.element.is_none() && *self.declared != *self.base.name
    }

    fn type_name(&self) -> &str {
        &self.declared
    }

    fn oid(&self) -> u32 {
        self.element.as_ref().map_or(self.base.oid, |element| element.oid)
    }

    fn length(&self) -> i32 {
        if let Some((length, _)) = self.measure {
            return length;
        }
        let (oid, modifier) = (self.oid(), self.modifier);
        if self.element.is_none() && matches!(&*self.declared, "vector" | "halfvec" | "sparsevec") {
            return if modifier == -1 { UNSET } else { modifier };
        }
        let seconds = match modifier {
            -1 => 7,
            0 => 0,
            1 => 3,
            digits => digits + 1,
        };
        let known = |kind: &Type| oid == kind.oid();
        match () {
            () if known(&Type::INT2) => 5,
            () if known(&Type::INT4) || known(&Type::OID) => 10,
            () if known(&Type::INT8) => 19,
            () if known(&Type::FLOAT4) => 8,
            () if known(&Type::FLOAT8) => 17,
            () if known(&Type::NUMERIC) && modifier == -1 && self.unbounded() => 131_089,
            () if known(&Type::NUMERIC) && modifier == -1 => 0,
            () if known(&Type::NUMERIC) => ((modifier - 4) >> 16) & 0xffff,
            () if known(&Type::CHAR) || known(&Type::BOOL) => 1,
            () if known(&Type::BPCHAR) || known(&Type::VARCHAR) || known(&Type::VARBIT) => {
                if modifier == -1 {
                    i32::MAX
                } else if known(&Type::VARBIT) {
                    modifier
                } else {
                    modifier - 4
                }
            }
            () if known(&Type::BIT) => modifier,
            () if known(&Type::DATE) => 13,
            () if known(&Type::TIME) => 8 + seconds,
            () if known(&Type::TIMETZ) => 14 + seconds,
            () if known(&Type::TIMESTAMP) => 22 + seconds,
            () if known(&Type::TIMESTAMPTZ) => 28 + seconds,
            () if known(&Type::INTERVAL) => 49,
            () => i32::MAX,
        }
    }

    fn scale(&self) -> Option<i32> {
        if let Some((_, scale)) = self.measure {
            return scale;
        }
        let (oid, modifier) = (self.oid(), self.modifier);
        let known = |kind: &Type| oid == kind.oid();
        Some(match () {
            () if known(&Type::FLOAT4) => 8,
            () if known(&Type::FLOAT8) => 17,
            () if known(&Type::NUMERIC) && modifier == -1 && self.unbounded() => 0,
            () if known(&Type::NUMERIC) && modifier == -1 => return None,
            () if known(&Type::NUMERIC) => (modifier - 4) & 0xffff,
            () if known(&Type::TIME)
                || known(&Type::TIMETZ)
                || known(&Type::TIMESTAMP)
                || known(&Type::TIMESTAMPTZ) =>
            {
                if modifier == -1 {
                    6
                } else {
                    modifier
                }
            }
            () if known(&Type::INTERVAL) => {
                if modifier == -1 {
                    6
                } else {
                    modifier & 0xffff
                }
            }
            () => 0,
        })
    }

    fn propagated(&self, schema: Schema<'static>) -> Schema<'static> {
        let (length, scale) = (self.length(), self.scale());
        let schema =
            schema.parameter("__debezium.source.column.type", self.type_name().to_uppercase());
        let schema = if length == UNSET {
            schema
        } else {
            schema.parameter("__debezium.source.column.length", length.to_string())
        };
        let schema = match scale {
            Some(scale) => schema.parameter("__debezium.source.column.scale", scale.to_string()),
            None => schema,
        };
        let schema = match self.comment.filter(|comment| !comment.is_empty()) {
            Some(comment) => {
                schema.parameter("__debezium.source.column.comment", comment.to_owned())
            }
            None => schema,
        };
        schema.parameter("__debezium.source.column.name", self.name.to_owned())
    }

    fn noted(self, comments: bool) -> Self {
        Self { comment: self.comment.filter(|_| comments), ..self }
    }

    fn streamed(self, modifier: i32) -> Self {
        let modifier = if modifier == -1 { self.modifier } else { modifier };
        Self { modifier, streamed: true, ..self }
    }

    fn kind(&self, config: &Config) -> Option<(Kind, bool)> {
        if self.streamed && self.base.oid == Type::NAME.oid() {
            return Some((Kind::Unstreamed, false));
        }
        let (of, array) = self.element.as_ref().map_or((&self.base, false), |of| (of, true));
        let resolve = if array { Kind::resolve_element } else { Kind::resolve };
        let opaque = || config.unknown_types && Kind::opaque(of.oid, array);
        let (length, scale) = self.measure.unwrap_or((UNSET, None));
        let jdbc = |jdbc| Kind::from_jdbc(jdbc, length, scale, config.time);
        let (kind, array) = match self.typing {
            Typing::Jdbc(code) => (jdbc(code), false),
            Typing::Native => {
                (resolve(of.oid, of.name, of.class, self.modifier, config.time), array)
            }
            Typing::Fallback(code) => {
                match resolve(of.oid, of.name, of.class, self.modifier, config.time) {
                    Some(kind) => (Some(kind.measured(length, scale)), array),
                    None if array => (None, array),
                    None => (jdbc(code), false),
                }
            }
        };
        let opaque = || opaque() && !self.unscaled();
        kind.or_else(|| opaque().then_some(Kind::Unknown)).map(|kind| (kind, array))
    }
}

impl<'a> Definition<'a> {
    fn retyped(self, column: RelationColumn<'a>, types: &'a [Row]) -> Self {
        let Self { required, default, key, declared, comment, .. } = self;
        Self { required, default, key, declared, comment, ..Self::related(column, types) }
    }

    fn related(column: RelationColumn<'a>, types: &'a [Row]) -> Self {
        let streamed = Self::from(column);
        let Some(row) = registered(types, column.oid) else { return streamed };
        let (base, element, allowed) = described(row);
        let modifier = if column.modifier == UNSET { row.get(8) } else { column.modifier };
        let declared = Cow::Borrowed(row.get(9));
        Self { base, element, modifier, allowed, declared, ..streamed }
    }

    fn listed(column: &'a ColumnDefinition<'a>, key: Option<usize>, types: &'a [Row]) -> Self {
        let oid = column.native_type.and_then(|oid| u32::try_from(oid).ok()).unwrap_or_default();
        let builtin = Type::from_oid(oid);
        let found = registered(types, oid).filter(|_| builtin.is_none());
        let (base, element, allowed) = match (&builtin, found) {
            (Some(builtin), _) => (TypeName { oid, name: "", class: BASE }, element(builtin), None),
            (None, Some(row)) => described(row),
            (None, None) => (TypeName { oid, name: "", class: BASE }, None, None),
        };
        let (length, scale) = (column.length.unwrap_or(UNSET), column.scale);
        let measured = element.as_ref().map_or(oid, |element| element.oid);
        let domain = found.is_some_and(|row| row.get::<_, u32>(0) != row.get::<_, u32>(7));
        let typing = if domain || Kind::jdbc_typed(oid) || builtin.is_none() && found.is_none() {
            Typing::Jdbc(column.jdbc_type)
        } else {
            Typing::Fallback(column.jdbc_type)
        };
        Self {
            name: &column.name,
            typing,
            base,
            element,
            modifier: modifier(measured, length, column.scale),
            required: !column.optional,
            default: column.default_value_expression.as_deref(),
            key: key.and_then(|key| i32::try_from(key).ok()),
            streamed: true,
            allowed,
            declared: Cow::Borrowed(column.type_name.as_deref().unwrap_or_default()),
            comment: column.comment.as_deref(),
            measure: Some((length, scale)),
            untyped: column.type_name.is_none(),
        }
    }
}

impl<'a> From<&'a Row> for Definition<'a> {
    fn from(row: &'a Row) -> Self {
        Self {
            name: row.get(0),
            typing: Typing::Native,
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
            declared: serial(Cow::Borrowed(row.get(13)), row.get(10)),
            comment: row.get(14),
            measure: None,
            untyped: false,
        }
    }
}

impl<'a> From<RelationColumn<'a>> for Definition<'a> {
    fn from(column: RelationColumn<'a>) -> Self {
        Self {
            name: column.name,
            typing: Typing::Native,
            base: TypeName { oid: column.oid, name: "", class: BASE },
            element: Type::from_oid(column.oid).as_ref().and_then(element),
            modifier: column.modifier,
            required: false,
            default: None,
            key: None,
            streamed: true,
            allowed: None,
            comment: None,
            measure: None,
            untyped: false,
            declared: Type::from_oid(column.oid)
                .map_or(Cow::Borrowed(""), |builtin| builtin.name().to_owned().into()),
        }
    }
}

fn repeated_key(table: &TableDefinition<'_>) -> Option<usize> {
    let mut keys = table.keys.iter().enumerate();
    let repeated = |&(at, key): &(usize, &Cow<'_, str>)| {
        table.keys[..at].iter().any(|seen| same_name(seen, key))
    };
    keys.find_map(|pair| repeated(&pair).then(|| table.column(pair.1)).flatten())
}

fn registered(types: &[Row], oid: u32) -> Option<&Row> {
    types.iter().find(|row| row.get::<_, u32>(0) == oid)
}

fn described(row: &Row) -> (TypeName<'_>, Option<TypeName<'_>>, Option<&str>) {
    let base = TypeName { oid: row.get(7), name: row.get(1), class: row.get(2) };
    let element = row.get::<_, Option<u32>>(3).map(|oid| TypeName {
        oid,
        name: row.get(4),
        class: row.get(5),
    });
    (base, element, row.get(6))
}

fn element(builtin: &Type) -> Option<TypeName<'static>> {
    match builtin.kind() {
        TypeKind::Array(element) => Some(TypeName { oid: element.oid(), name: "", class: BASE }),
        _ => None,
    }
}

fn serial<'a>(declared: Cow<'a, str>, default: Option<&str>) -> Cow<'a, str> {
    let serial = default.is_some_and(|default| default.contains("nextval("));
    match &*declared {
        "int2" if serial => Cow::Borrowed("smallserial"),
        "int4" if serial => Cow::Borrowed("serial"),
        "int8" if serial => Cow::Borrowed("bigserial"),
        _ => declared,
    }
}

fn modifier(oid: u32, length: i32, scale: Option<i32>) -> i32 {
    let known = |kind: &Type| oid == kind.oid();
    let variable = matches!(length, 0 | VARIABLE_LENGTH) && scale.unwrap_or_default() == 0;
    match () {
        () if known(&Type::NUMERIC) && variable => UNSET,
        () if known(&Type::NUMERIC) => {
            ((length.max(0) << 16) | (scale.unwrap_or_default() & 0xffff)).saturating_add(4)
        }
        () if known(&Type::BIT) => length.max(1),
        () if known(&Type::VARBIT) => length,
        () if known(&Type::INTERVAL) => scale.unwrap_or(UNSET),
        () if known(&Type::TIME)
            || known(&Type::TIMETZ)
            || known(&Type::TIMESTAMP)
            || known(&Type::TIMESTAMPTZ) =>
        {
            scale.unwrap_or_default()
        }
        () => UNSET,
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::TableChange;
    use tokio_postgres::types::Type;

    use super::super::config::sample;
    use super::super::kind::{Kind, Text, Width};
    use rivule_core::{JavaText, Structure};

    use std::borrow::Cow;

    use super::super::config::Action;
    use super::{
        BASE, COLUMNS, Definition, Published, RelationColumn, TypeName, Typing, options, order,
        repeated_key,
    };

    const WIDE: &str = include_str!("testdata/wide.json");

    #[test]
    fn a_column_retyped_since_its_relation_message_keeps_the_catalog_type_name() {
        let catalog = Definition {
            name: "id",
            typing: Typing::Native,
            base: TypeName { oid: 23, name: "int4", class: BASE },
            element: None,
            modifier: -1,
            required: true,
            default: Some("nextval('t_id_seq'::regclass)"),
            key: Some(0),
            streamed: false,
            allowed: None,
            declared: Cow::Borrowed("serial"),
            comment: Some("note"),
            measure: None,
            untyped: false,
        };
        let column = RelationColumn { name: "id", oid: 20, modifier: -1 };
        let retyped = catalog.retyped(column, &[]);
        assert_eq!((retyped.type_name(), retyped.base.oid), ("serial", 20));
        assert_eq!((retyped.required, retyped.key, retyped.comment), (true, Some(0), Some("note")));
        assert!(retyped.streamed);
    }

    #[test]
    fn generated_columns_are_read_without_naming_a_column_missing_before_postgres_12() {
        assert!(!COLUMNS.contains("a.attgenerated"));
        assert!(
            COLUMNS.contains("COALESCE(to_jsonb(a) ->> 'attgenerated', '') <> '' AS generated")
        );
        assert!(COLUMNS.contains("b.required OR t.typnotnull, b.generated FROM base b"));
        assert!(COLUMNS.contains("col_description($1, b.attnum), b.generated FROM base b"));
    }

    #[test]
    fn publication_statements_and_log_texts_follow_java() {
        let statement = |published: Published| published.statement("\"p\"", " WITH (x)");
        let tables = || "\"s\".\"t\"".to_owned();
        assert_eq!(
            statement(Published::Listed(tables())),
            (
                "Creating Publication",
                "CREATE PUBLICATION \"p\" FOR TABLE \"s\".\"t\" WITH (x);".into()
            )
        );
        assert_eq!(
            statement(Published::Altered(tables())),
            (
                "Updating Publication",
                "ALTER PUBLICATION \"p\" SET TABLE \"s\".\"t\" WITH (x);".into()
            )
        );
        assert_eq!(
            statement(Published::All),
            ("Creating Publication", "CREATE PUBLICATION \"p\" FOR ALL TABLES WITH (x);".into())
        );
        assert_eq!(
            statement(Published::Empty),
            ("Creating publication", "CREATE PUBLICATION \"p\" WITH (x);".into())
        );
    }

    #[test]
    fn altered_publications_only_reapply_the_publish_operations() {
        let config = sample(
            "debezium.source.publish.via.partition.root=true\n\
             debezium.source.skipped.operations=t,d",
        );
        let created = "publish_via_partition_root = true, publish = 'insert,update'";
        assert_eq!(options(&config, true), format!(" WITH ({created})"));
        assert_eq!(options(&config, false), " WITH (publish = 'insert,update')");
        assert_eq!(options(&sample("debezium.source.publish.via.partition.root=true"), false), "");
    }

    #[test]
    fn tables_sort_by_include_rank_then_java_table_ids() {
        let config = sample(r"debezium.source.table.include.list=s\\.z,s.*");
        let filters = config.filters().expect("filters");
        let names = ["s_x.t", "s.a", "s.B", "S.z", "s.\u{10000}", "s.\u{ffff}", "s.z"];
        let mut names = names.map(|name| order(&filters, name.into()));
        names.sort();
        let names = names.map(|(_, JavaText(name))| name);
        let expected = ["S.z", "s.z", "s.B", "s.a", "s.\u{10000}", "s.\u{ffff}", "s_x.t"];
        assert_eq!(names, expected);
    }

    #[test]
    fn listed_columns_resolve_like_catalog_columns() {
        let changes =
            serde_json::from_str::<Vec<&serde_json::value::RawValue>>(WIDE).expect("changes");
        let change = TableChange::read(changes[0].get()).expect("a change");
        let table = change.table.expect("a table");
        let modifiers =
            [-1, 655_366, -1, 24, 7, 3, -1, 0, -1, 4, 1, 7, -1, -1, -1, -1, -1, -1, -1, -1, -1];
        for options in ["", "debezium.source.time.precision.mode=structured"] {
            let config = sample(options);
            for (at, column) in table.columns.iter().enumerate() {
                let listed = Definition::listed(column, table.key(at), &[]);
                let element = Type::from_oid(listed.oid()).map(|of| of.oid());
                let (oid, array) = (listed.oid(), listed.element.is_some());
                let resolve = if array { Kind::resolve_element } else { Kind::resolve };
                let expected = element
                    .and_then(|_| resolve(oid, "", BASE, modifiers[at], config.time))
                    .map(|kind| (kind, array))
                    .or_else(|| (column.name == "m").then_some((Kind::Text(Text::Plain), false)));
                assert_eq!(listed.kind(&config), expected, "{}", column.name);
            }
        }
        let listed = table
            .columns
            .iter()
            .enumerate()
            .map(|(at, column)| Definition::listed(column, table.key(at), &[]));
        let described = listed
            .map(|of| (of.type_name().to_owned(), of.length(), of.scale(), of.required, of.key));
        let described = described.collect::<Vec<_>>();
        assert_eq!(described[0], ("serial".into(), 10, Some(0), true, Some(0)));
        assert_eq!(described[2], ("numeric".into(), 0, None, false, None));
        assert_eq!(described[5], ("timestamp".into(), 26, Some(3), false, None));
        assert_eq!(described[18], ("posint".into(), 10, Some(0), false, None));
    }

    #[test]
    fn listed_types_fall_back_to_the_jdbc_type_as_java() {
        let column = |name: &str, jdbc: i32, native: &str, extra: &str| {
            format!(
                r#"{{"name":"{name}","jdbcType":{jdbc}{native},"typeName":"t"{extra},"position":1,
                "optional":true,"autoIncremented":false,"generated":false}}"#
            )
        };
        let columns = [
            column("a", 12, r#","nativeType":23"#, ""),
            column("b", 4, "", ""),
            column("c", 2, r#","nativeType":1700"#, r#","scale":2"#),
            column("d", 2014, r#","nativeType":1184"#, ""),
            column("e", -3, r#","nativeType":1562"#, ""),
            column("f", 1111, r#","nativeType":1186"#, ""),
            column("g", 92, r#","nativeType":1083"#, ""),
            column("h", 4, r#","nativeType":1083"#, r#","scale":3"#),
            column("i", 4, r#","nativeType":1007"#, ""),
            column("j", -6, r#","nativeType":23"#, ""),
            column("k", -8, r#","nativeType":25"#, ""),
            column("l", 2, r#","nativeType":25"#, ""),
            column("m", 3, "", r#","scale":1"#),
            column("n", 2, r#","nativeType":1700"#, r#","length":5,"scale":-2"#),
            column("o", 3, "", r#","length":5,"scale":-2"#),
        ];
        let text = format!(
            r#"{{"type":"ALTER","id":"s.t","table":{{"primaryKeyColumnNames":[],"columns":[{}]}}}}"#,
            columns.join(",")
        );
        let table = TableChange::read(&text).expect("a change").table.expect("a table");
        let kinds = |options: &str| {
            let config = sample(options);
            let listed = table.columns.iter().map(|column| Definition::listed(column, None, &[]));
            listed.map(|listed| listed.kind(&config)).collect::<Vec<_>>()
        };
        let adaptive = kinds("");
        assert_eq!(adaptive[0], Some((Kind::Text(Text::Plain), false)));
        assert_eq!(adaptive[1], Some((Kind::Int(Width::Int), false)));
        assert_eq!(adaptive[2], Some((Kind::Numeric { precision: -1, scale: Some(2) }, false)));
        assert_eq!(adaptive[4], Some((Kind::Bits { length: -1 }, false)));
        assert_eq!(adaptive[7], Some((Kind::Int(Width::Int), false)));
        assert_eq!(adaptive[8], Some((Kind::Int(Width::Int), true)));
        assert_eq!(adaptive[9], Some((Kind::Int(Width::Tiny), false)));
        assert_eq!(adaptive[10], Some((Kind::RowId, false)));
        assert_eq!(adaptive[11], None);
        let negative = Some((Kind::Numeric { precision: 5, scale: Some(-2) }, false));
        let loose = Some((Kind::Loose { precision: 5, scale: -2, padded: false }, false));
        assert_eq!((adaptive[13], adaptive[14]), (negative, loose));
        let unscaled = table.columns.iter().map(|column| Definition::listed(column, None, &[]));
        let unscaled = unscaled.map(|listed| listed.unscaled()).collect::<Vec<_>>();
        assert_eq!(unscaled.iter().filter(|&&unscaled| unscaled).count(), 1);
        assert!(unscaled[11]);
        let opaque = kinds("debezium.source.include.unknown.datatypes=true");
        assert_eq!(opaque[11], None);
        let structured = kinds("debezium.source.time.precision.mode=structured");
        let structure = |at: usize| match structured[at] {
            Some((Kind::Structured(structure), false)) => Some(structure),
            _ => None,
        };
        assert_eq!(structure(3), Some(Structure::ZonedTimestamp(-1)));
        assert_eq!(structure(5), Some(Structure::Duration(-1)));
        assert_eq!(structure(6), Some(Structure::Time(-1)));
    }

    #[test]
    fn vectors_propagate_their_dimension_and_no_length_without_one() {
        let vector = |modifier| Definition {
            name: "v",
            typing: Typing::Native,
            base: TypeName { oid: 90_000, name: "vector", class: BASE },
            element: None,
            modifier,
            required: false,
            default: None,
            key: None,
            streamed: false,
            allowed: None,
            declared: Cow::Borrowed("vector"),
            comment: None,
            measure: None,
            untyped: false,
        };
        assert_eq!((vector(3).length(), vector(3).scale()), (3, Some(0)));
        assert_eq!((vector(-1).length(), vector(-1).scale()), (-1, Some(0)));
    }

    #[test]
    fn a_domain_over_an_enum_has_no_default_as_java_finds_no_mapper() {
        let config = sample("");
        let column = |declared| Definition {
            name: "m",
            typing: Typing::Native,
            base: TypeName { oid: 90_001, name: "mood", class: super::ENUM },
            element: None,
            modifier: -1,
            required: false,
            default: Some("'ok'::mood"),
            key: None,
            streamed: false,
            allowed: Some("sad,ok"),
            declared: Cow::Borrowed(declared),
            comment: None,
            measure: None,
            untyped: false,
        };
        let default = |declared| {
            let field =
                column(declared).column(&config, ("s", "t"), |_| true).field.expect("a field");
            field.schema(Some("sad,ok"), &config).expect("a schema").default.is_some()
        };
        assert!(default("mood"));
        assert!(!default("d_mood"));
    }

    #[test]
    fn a_listed_name_column_is_not_streamed() {
        let text = r#"{"type":"ALTER","id":"s.t","table":{"primaryKeyColumnNames":[],"columns":[
            {"name":"n","jdbcType":12,"nativeType":19,"typeName":"name","length":64,"position":1,
            "optional":true,"autoIncremented":false,"generated":false}]}}"#;
        let table = TableChange::read(text).expect("a change").table.expect("a table");
        let listed = Definition::listed(&table.columns[0], None, &[]);
        assert_eq!(listed.kind(&sample("")), Some((Kind::Unstreamed, false)));
        assert_eq!((listed.length(), listed.scale()), (64, None));
    }

    #[test]
    fn payload_edge_cases_fail_where_java_fails() {
        let text = r#"{"type":"ALTER","id":"s.t","table":{"primaryKeyColumnNames":["A","b","a"],"columns":[
            {"name":"a","jdbcType":4,"nativeType":23,"position":1,
            "optional":false,"autoIncremented":false,"generated":false},
            {"name":"b","jdbcType":4,"nativeType":23,"typeName":"int4","position":2,
            "optional":false,"autoIncremented":false,"generated":false}]}}"#;
        let table = TableChange::read(text).expect("a change").table.expect("a table");
        assert_eq!(repeated_key(&table), Some(0));
        let untyped = Definition::listed(&table.columns[0], table.key(0), &[]);
        let typed = Definition::listed(&table.columns[1], table.key(1), &[]);
        assert_eq!((untyped.matched_type(), typed.matched_type()), ("null", "int4"));
        let schema = || rivule_core::Schema::from(rivule_core::Type::Int32);
        let failed =
            untyped.altered(schema(), Action::Propagate).map_err(|error| error.to_string());
        assert!(failed.is_err_and(|error| error.contains("Column.typeName()\" is null")));
        assert!(untyped.altered(schema(), Action::Mask(3)).is_ok());
        assert!(typed.altered(schema(), Action::Propagate).is_ok());
        let unique = text.replace(r#","a"]"#, "]");
        let unique = TableChange::read(&unique).expect("a change").table.expect("a table");
        assert_eq!(repeated_key(&unique), None);
    }
}
