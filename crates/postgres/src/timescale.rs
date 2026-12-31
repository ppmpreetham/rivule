use std::iter::once;
use std::mem::replace;

use hashbrown::{Equivalent, HashMap};
use rivule_config::{Properties, java_trim};
use rivule_core::{Chunk, Description, Link, Parent, TableName, Type};
use rivule_engine::{Channel, Engine, TIMESCALE_SECTIONS, timescale_option, timescale_sections};
use serde::Deserialize;
use tokio_postgres::{Client, Row};

use super::catalog::{self, Endpoint, Usage};
use super::error::Error;
use super::tls::{self, Raw, keys};

const DEFAULT_SCHEMA: &str = "_timescaledb_internal";
const SERVER: [&str; 5] = ["hostname", "port", "user", "password", "dbname"];
const VERSION: &str = "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'";
const LEGACY_CHUNKS: &str = "SELECT c.schema_name, c.table_name, ht.schema_name, ht.table_name \
    FROM _timescaledb_catalog.chunk c \
    LEFT JOIN _timescaledb_catalog.hypertable ht ON c.hypertable_id = ht.id";
const CHUNKS: &str = "SELECT n.nspname, ch.relname, ht.schema_name, ht.table_name \
    FROM _timescaledb_catalog.chunk c \
    JOIN pg_class ch ON ch.oid = c.relid \
    JOIN pg_namespace n ON n.oid = ch.relnamespace \
    LEFT JOIN _timescaledb_catalog.hypertable ht ON c.hypertable_id = ht.id";
const HYPERTABLES: &str = "SELECT id, schema_name, table_name FROM _timescaledb_catalog.hypertable";
const AGGREGATES: &str = "SELECT ht.schema_name, ht.table_name, agg.user_view_schema, agg.user_view_name \
    FROM _timescaledb_catalog.continuous_agg agg \
    LEFT JOIN _timescaledb_catalog.hypertable ht ON agg.mat_hypertable_id = ht.id";
const VERSION_FAILED: &str = "Failed to determine TimescaleDB version";
const READ_FAILED: &str = "Failed to read TimescaleDB metadata";
const NO_SCHEMA: &str =
    "Invalid value: null used for required field: \"schema\", schema type: STRING";
const NO_ID: &str = "java.lang.NullPointerException: Cannot invoke \"String.hashCode()\" because \"this.id\" is null";

#[derive(Debug, Deserialize)]
struct Server {
    #[serde(default = "unset_host")]
    hostname: String,
    #[serde(default = "port")]
    port: u16,
    #[serde(default = "system_user")]
    user: String,
    password: Option<String>,
    #[serde(default = "unset_database")]
    dbname: String,
}

#[derive(Debug)]
pub struct Settings {
    schemas: Box<[Box<str>]>,
    server: Server,
    tls: tls::Settings,
}

pub struct Hypertables<'s> {
    settings: &'s Settings,
    client: Client,
    chunks: &'static str,
    links: Links,
}

#[derive(Default)]
struct Links {
    parents: HashMap<TableName, Option<TableName>>,
    aggregates: HashMap<TableName, TableName>,
    numbered: HashMap<i32, TableName>,
}

#[derive(Hash)]
struct Named<'a> {
    schema: &'a str,
    table: &'a str,
}

impl Equivalent<TableName> for Named<'_> {
    fn equivalent(&self, key: &TableName) -> bool {
        *key.schema == *self.schema && *key.table == *self.table
    }
}

const fn port() -> u16 {
    5432
}

fn unset_host() -> String {
    "${hostname}".into()
}

fn unset_database() -> String {
    "${dbname}".into()
}

fn system_user() -> String {
    whoami::username().unwrap_or_else(|_| if cfg!(windows) { "unknown" } else { "?" }.into())
}

fn schemas(text: Option<&str>) -> Box<[Box<str>]> {
    let text = text.filter(|text| !java_trim(text).is_empty()).unwrap_or(DEFAULT_SCHEMA);
    let body = text.trim_end_matches(',');
    let items = body.split(',').take(if body.is_empty() { 0 } else { usize::MAX });
    let schemas = items.map(|item| java_trim(item).into()).collect::<Box<[Box<str>]>>();
    if schemas.is_empty() { [DEFAULT_SCHEMA.into()].into() } else { schemas }
}

fn known(key: &str) -> bool {
    if timescale_option(key) {
        return true;
    }
    let Some(rest) = TIMESCALE_SECTIONS.iter().find_map(|prefix| key.strip_prefix(prefix)) else {
        return false;
    };
    SERVER.contains(&rest) || keys().any(|known| known.eq_ignore_ascii_case(key))
}

fn modern(version: &str) -> Result<bool, Error> {
    let invalid = || Error::TimescaleVersion(version.into());
    let mut parts = version.trim_end_matches('.').split('.');
    let (Some(major), Some(minor)) = (parts.next(), parts.next()) else { return Err(invalid()) };
    let major = major.parse::<i32>().map_err(|_| invalid())?;
    let minor = minor.parse::<i32>().map_err(|_| invalid())?;
    Ok(major > 2 || major == 2 && minor >= 29)
}

fn dropped(table: &str) -> Option<i32> {
    let numbers = table.strip_prefix("_hyper_")?.strip_suffix("_chunk")?;
    let (id, chunk) = numbers.split_once('_')?;
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    (digits(id) && id.len() <= 9 && digits(chunk)).then(|| id.parse().ok()).flatten()
}

fn failed(message: &'static str) -> impl Fn(Error) -> Error {
    move |error| Error::Timescale(message, Box::new(error))
}

fn names(row: &Row, at: usize) -> Result<Option<TableName>, tokio_postgres::Error> {
    let schema = row.try_get::<_, Option<&str>>(at)?;
    let table = row.try_get::<_, Option<&str>>(at + 1)?;
    Ok(schema.zip(table).map(|(schema, table)| TableName::new(schema, table)))
}

fn rows<'r, T>(
    rows: &'r [Row],
    query: &'r str,
    read: impl Fn(&Row) -> Result<Option<T>, tokio_postgres::Error> + 'r,
) -> impl Iterator<Item = Result<T, Error>> + 'r {
    rows.iter().filter_map(move |row| match read(row) {
        Ok(Some(item)) => Some(Ok(item)),
        Ok(None) => {
            tracing::warn!(query, "a TimescaleDB catalog row without names is skipped");
            None
        }
        Err(error) => Some(Err(failed(READ_FAILED)(error.into()))),
    })
}

impl Settings {
    pub fn all(properties: &Properties) -> Result<Box<[Self]>, Error> {
        timescale_sections(properties).map(|section| Self::new(properties, &section)).collect()
    }

    fn new(properties: &Properties, section: &str) -> Result<Self, Error> {
        for (key, _) in properties.pairs(section).filter(|(key, _)| !known(key)) {
            tracing::warn!("TimescaleDb ignores the unknown option {key}");
        }
        let [database, driver] = TIMESCALE_SECTIONS.map(|prefix| format!("{section}{prefix}"));
        let server = properties.layered::<Server>(&driver, &database, &[])?;
        let tls = properties.layered::<Raw>(&driver, &database, &[])?.try_into()?;
        let schemas = schemas(properties.get(&format!("{section}schema.list")));
        Ok(Self { schemas, server, tls })
    }

    fn holds(&self, schema: &str) -> bool {
        self.schemas.iter().any(|known| **known == *schema)
    }

    fn endpoint(&self) -> Endpoint<'_> {
        let Server { hostname, port, user, password, dbname } = &self.server;
        Endpoint {
            host: hostname,
            port: *port,
            user,
            password: password.as_deref(),
            database: dbname,
            tls: &self.tls,
            usage: Usage::Timescale,
        }
    }
}

impl<'s> Hypertables<'s> {
    pub async fn open(settings: &'s Settings) -> Result<Self, Error> {
        let (client, _) =
            catalog::open(&settings.endpoint()).await.map_err(failed(VERSION_FAILED))?;
        let rows = client
            .query(VERSION, &[])
            .await
            .map_err(|error| failed(VERSION_FAILED)(error.into()))?;
        let version = rows.first().map(|row| row.try_get::<_, Option<&str>>(0)).transpose();
        let version = version.map_err(|error| failed(VERSION_FAILED)(error.into()))?;
        let version = version.flatten().ok_or(Error::NoTimescale)?;
        tracing::debug!("Detected TimescaleDB version '{version}'");
        let chunks = if modern(version)? { CHUNKS } else { LEGACY_CHUNKS };
        Ok(Self { settings, client, chunks, links: Links::default() })
    }

    async fn parent(&mut self, schema: &str, table: &str) -> Result<Option<Parent>, Error> {
        if !self.links.parents.contains_key(&Named { schema, table }) {
            tracing::debug!("Chunk '{schema}.{table}' not found, querying the catalog");
            self.load().await?;
            self.links.dropped(schema, table);
        }
        self.links.resolved(&Named { schema, table })
    }

    async fn load(&mut self) -> Result<(), Error> {
        let read = |error: tokio_postgres::Error| failed(READ_FAILED)(error.into());
        let links = &mut self.links;
        links.parents.clear();
        let found = self.client.query(self.chunks, &[]).await.map_err(read)?;
        let chunk = |row: &Row| Ok(names(row, 0)?.map(|chunk| (chunk, names(row, 2))));
        for chunk in rows(&found, self.chunks, chunk) {
            let (chunk, hypertable) = chunk?;
            links.parents.insert(chunk, hypertable.map_err(read)?);
        }
        links.numbered.clear();
        let found = self.client.query(HYPERTABLES, &[]).await.map_err(read)?;
        let numbered = |row: &Row| Ok(names(row, 1)?.map(|name| (row.try_get(0), name)));
        for numbered in rows(&found, HYPERTABLES, numbered) {
            let (id, name) = numbered?;
            links.numbered.insert(id.map_err(read)?, name);
        }
        links.aggregates.clear();
        let found = self.client.query(AGGREGATES, &[]).await.map_err(read)?;
        let aggregate = |row: &Row| Ok(names(row, 2)?.map(|view| (names(row, 0), view)));
        for aggregate in rows(&found, AGGREGATES, aggregate) {
            let (hypertable, aggregate) = aggregate?;
            links.aggregate(hypertable.map_err(read)?, aggregate)?;
        }
        Ok(())
    }
}

impl Links {
    fn known(&self, id: &Named<'_>) -> Option<Parent> {
        let copy = |name: &TableName| TableName::new(&name.schema, &name.table);
        self.parents.get(id)?.as_ref().map(|hypertable| Parent {
            hypertable: copy(hypertable),
            aggregate: self.aggregates.get(hypertable).map(copy),
        })
    }

    fn dropped(&mut self, schema: &str, table: &str) {
        let found = dropped(table).filter(|_| !self.parents.contains_key(&Named { schema, table }));
        if let Some(parent) = found.and_then(|number| self.numbered.get(&number)) {
            let parent = TableName::new(&parent.schema, &parent.table);
            self.parents.insert(TableName::new(schema, table), Some(parent));
        }
    }

    fn resolved(&self, id: &Named<'_>) -> Result<Option<Parent>, Error> {
        match self.parents.get(id) {
            Some(None) if self.aggregates.capacity() > 0 => Err(Error::Converting(NO_ID.into())),
            Some(None) => Err(Error::Converting(NO_SCHEMA.into())),
            _ => Ok(self.known(id)),
        }
    }

    fn aggregate(&mut self, hypertable: Option<TableName>, view: TableName) -> Result<(), Error> {
        let hypertable = hypertable.ok_or(Error::Converting(NO_ID.into()))?;
        self.aggregates.insert(hypertable, view);
        Ok(())
    }
}

fn links(hypertables: &[Hypertables<'_>], name: &TableName) -> Box<[Link]> {
    let mut links = Vec::<Link>::new();
    for (transform, hypertables) in hypertables.iter().enumerate() {
        let known = links.len();
        let candidates = || once(None).chain((0..known).map(Some));
        for from in candidates() {
            let Some(names) = Chunk::followed(name, &links, from) else { continue };
            let mut earlier = candidates().take_while(|&at| at != from);
            let repeated = earlier.any(|at| Chunk::followed(name, &links, at) == Some(names));
            if repeated || !hypertables.settings.holds(&names.schema) {
                continue;
            }
            let parent =
                hypertables.links.known(&Named { schema: &names.schema, table: &names.table });
            links.push(Link { transform, from, parent });
        }
    }
    links.into()
}

fn reached(chunk: &Chunk, transforms: usize, after: usize) -> Option<(usize, Option<usize>)> {
    let mut via = None;
    for transform in 0..transforms {
        let Some((at, link)) = chunk.link(transform, via) else { continue };
        match link.parent {
            Some(_) => via = Some(at),
            None if transform >= after => return Some((transform, link.from)),
            None => {}
        }
    }
    None
}

pub fn chunk(hypertables: &[Hypertables<'_>], schema: &str, table: &str) -> Option<Chunk> {
    let name = TableName::new(schema, table);
    let links = links(hypertables, &name);
    (!links.is_empty()).then_some(Chunk { name, links })
}

pub async fn refresh(
    hypertables: &mut [Hypertables<'_>],
    engine: &mut Engine,
    channel: &mut Channel,
) -> Result<(), Error> {
    let Some(known) = &channel.chunk else { return Ok(()) };
    let mut fresh = None::<Chunk>;
    let mut after = 0;
    while let Some((transform, from)) =
        reached(fresh.as_ref().unwrap_or(known), hypertables.len(), after)
    {
        let current = fresh.as_ref().unwrap_or(known);
        let names = current.names(from);
        let names = TableName::new(&names.schema, &names.table);
        hypertables[transform].parent(&names.schema, &names.table).await?;
        let name = TableName::new(&known.name.schema, &known.name.table);
        let links = links(hypertables, &name);
        fresh = Some(Chunk { name, links });
        after = transform + 1;
    }
    let Some(chunk) = fresh.filter(|fresh| fresh.links != known.links) else { return Ok(()) };
    let chunk = Some(chunk);
    let (key, row) = (channel.key.take(), replace(&mut channel.row, Type::Struct.into()));
    let topic = &channel.topic;
    let (database, table) = (channel.database.as_deref(), channel.table.as_deref());
    let defined = engine.define(Description { topic, database, table, key, row, chunk }).await?;
    *channel = defined;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rivule_config::Properties;

    use rivule_core::{Chunk, Link, Parent, TableName};

    use super::{
        DEFAULT_SCHEMA, Links, NO_ID, NO_SCHEMA, Named, Settings, dropped, modern, reached, schemas,
    };
    use crate::error::Error;

    #[test]
    fn orphan_catalog_rows_fail_like_javas_null_table_ids() {
        let mut links = Links::default();
        let name = |table| TableName::new("_timescaledb_internal", table);
        links.parents.insert(name("_hyper_1_1_chunk"), None);
        links.parents.insert(name("_hyper_2_1_chunk"), Some(TableName::new("public", "h")));
        links.numbered.insert(3, TableName::new("public", "g"));
        let id = |table| Named { schema: "_timescaledb_internal", table };
        let failed = |links: &Links| {
            links.resolved(&id("_hyper_1_1_chunk")).map(|_| ()).map_err(|e| e.to_string())
        };
        assert_eq!(failed(&links), Err(NO_SCHEMA.to_owned()));
        let found = links.resolved(&id("_hyper_2_1_chunk")).ok().flatten();
        assert_eq!(found.map(|parent| parent.hypertable.table.to_string()), Some("h".into()));
        links.dropped("_timescaledb_internal", "_hyper_3_9_chunk");
        let adopted = links.resolved(&id("_hyper_3_9_chunk")).ok().flatten();
        assert_eq!(adopted.map(|parent| parent.hypertable.table.to_string()), Some("g".into()));
        assert!(links.resolved(&id("_hyper_4_1_chunk")).is_ok_and(|parent| parent.is_none()));
        links.aggregate(Some(TableName::new("public", "h")), TableName::new("public", "v")).ok();
        let refused =
            links.aggregate(None, TableName::new("public", "w")).map_err(|e| e.to_string());
        assert_eq!(refused, Err(NO_ID.to_owned()));
        assert_eq!(links.aggregates.len(), 1);
        assert_eq!(failed(&links), Err(NO_ID.to_owned()));
        links.aggregates.clear();
        assert_eq!(failed(&links), Err(NO_ID.to_owned()));
    }

    #[test]
    fn only_lost_links_in_step_order_are_read_again() {
        let parent = || Some(Parent { hypertable: TableName::new("public", "h"), aggregate: None });
        let link = |transform, from, parent| Link { transform, from, parent };
        let chunk =
            |links: Vec<Link>| Chunk { name: TableName::new("i", "c"), links: links.into() };
        let skipped = chunk(vec![link(0, None, parent()), link(1, None, None)]);
        assert_eq!(reached(&skipped, 2, 0), None);
        let lost = chunk(vec![link(0, None, None), link(1, None, None)]);
        assert_eq!(reached(&lost, 2, 0), Some((0, None)));
        assert_eq!(reached(&lost, 2, 1), Some((1, None)));
        assert_eq!(reached(&lost, 2, 2), None);
        let chained = chunk(vec![link(0, None, parent()), link(1, Some(0), None)]);
        assert_eq!(reached(&chained, 2, 0), Some((1, Some(0))));
    }

    #[test]
    fn schema_lists_split_like_java() {
        let listed = |text| schemas(text).iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(listed(None), [DEFAULT_SCHEMA]);
        assert_eq!(listed(Some(" ")), [DEFAULT_SCHEMA]);
        assert_eq!(listed(Some(",,")), [DEFAULT_SCHEMA]);
        assert_eq!(listed(Some("a, b,,")), ["a", "b"]);
        assert_eq!(listed(Some(",a, ,b")), ["", "a", "", "b"]);
    }

    #[test]
    fn versions_choose_the_chunk_query() {
        assert!(modern("2.29.0").is_ok_and(|modern| modern));
        assert!(modern("3.0").is_ok_and(|modern| modern));
        assert!(modern("+2.29-dev.1").is_err());
        assert!(modern("2.28.1").is_ok_and(|modern| !modern));
        assert!(modern("1.99.").is_ok_and(|modern| !modern));
        for bad in ["2", "2.", "", ".", "2..1", "x.1", "2.29-dev"] {
            let error = modern(bad).err().map(|error| error.to_string());
            assert_eq!(error, Some(format!("Unable to parse TimescaleDB version '{bad}'")));
        }
    }

    #[test]
    fn dropped_chunks_name_their_hypertable() {
        assert_eq!(dropped("_hyper_12_345_chunk"), Some(12));
        assert_eq!(dropped("_hyper_123456789_1_chunk"), Some(123_456_789));
        for other in [
            "_hyper_1234567890_1_chunk",
            "_hyper_1__chunk",
            "_hyper_1_2_3_chunk",
            "compress_hyper_1_2_chunk",
            "_hyper_+1_2_chunk",
        ] {
            assert_eq!(dropped(other), None, "{other}");
        }
    }

    #[test]
    fn settings_come_from_the_transform() -> Result<(), Error> {
        let text = "debezium.transforms=t\n\
            debezium.transforms.t.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.t.database.hostname=db\n\
            debezium.transforms.t.database.user=u\n\
            debezium.transforms.t.database.dbname=d\n\
            debezium.transforms.t.driver.port=6543\n\
            debezium.transforms.t.schema.list=x,y\n";
        let all = Settings::all(&Properties::parse(text)?)?;
        let [settings] = &*all else { return Err(Error::NoTimescale) };
        assert!(settings.holds("x") && settings.holds("y") && !settings.holds(DEFAULT_SCHEMA));
        assert_eq!((&*settings.server.hostname, settings.server.port), ("db", 6543));
        let twice = format!(
            "{text}debezium.transforms=u,t\ndebezium.transforms.u.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n"
        );
        let all = Settings::all(&Properties::parse(&twice)?)?;
        let [first, second] = &*all else { return Err(Error::NoTimescale) };
        assert!(first.holds(DEFAULT_SCHEMA) && first.server.hostname == "${hostname}");
        assert!(second.holds("x") && second.server.hostname == "db");
        Ok(())
    }
}
