mod driver;

use std::fmt::Write;
use std::time::Duration;

use chrono::{Local, SubsecRound};
use rivule_core::{java_concurrent_order, java_hash};
use serde::Deserialize;
use tokio::time::sleep;
use tokio_postgres::{Client, Config, NoTls};
use uuid::Uuid;

pub use driver::Failure;
use driver::{Driver, Insert, Target};

use super::Error;

const POSTGRES: &str = "jdbc:postgresql:";

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(rename = "connection.url", alias = "url")]
    url: String,
    #[serde(rename = "connection.user", alias = "user")]
    user: Option<String>,
    #[serde(rename = "connection.password", alias = "password")]
    password: Option<String>,
    #[serde(rename = "table.name", alias = "offset.table.name", default = "default_table")]
    table: String,
    #[serde(rename = "table.ddl", alias = "offset.table.ddl", default = "default_create")]
    create: String,
    #[serde(rename = "table.select", alias = "offset.table.select", default = "default_select")]
    select: String,
    #[serde(rename = "table.delete", alias = "offset.table.delete", default = "default_delete")]
    delete: String,
    #[serde(rename = "table.insert", alias = "offset.table.insert", default = "default_insert")]
    insert: String,
    #[serde(
        rename = "connection.wait.retry.delay.ms",
        alias = "wait.retry.delay.ms",
        default = "default_delay"
    )]
    delay: u64,
    #[serde(
        rename = "connection.retry.max.attempts",
        alias = "retry.max.attempts",
        default = "default_attempts"
    )]
    attempts: u32,
}

const fn default_delay() -> u64 {
    3000
}

const fn default_attempts() -> u32 {
    5
}

fn default_table() -> String {
    "debezium_offset_storage".into()
}

fn default_create() -> String {
    "CREATE TABLE %s (id VARCHAR(36) NOT NULL, offset_key VARCHAR(1255), offset_val VARCHAR(1255),\
     record_insert_ts TIMESTAMP NOT NULL,record_insert_seq INTEGER NOT NULL,PRIMARY KEY (id))"
        .into()
}

fn default_select() -> String {
    "SELECT id, offset_key, offset_val FROM %s ORDER BY record_insert_ts, record_insert_seq".into()
}

fn default_delete() -> String {
    "DELETE FROM %s".into()
}

fn default_insert() -> String {
    "INSERT INTO %s(id, offset_key, offset_val, record_insert_ts, record_insert_seq) VALUES ( ?, ?, ?, ?, ? )"
        .into()
}

pub(crate) fn postgres(
    url: &str,
    user: Option<&str>,
    password: Option<&str>,
) -> Result<Config, Error> {
    let address = url.strip_prefix(POSTGRES).ok_or_else(|| unsupported(url))?;
    let mut config = format!("postgresql:{address}").parse::<Config>()?;
    user.map(|user| config.user(user));
    password.map(|password| config.password(password));
    Ok(config)
}

pub(crate) fn unsupported(url: &str) -> Error {
    Error::Url(
        format!("{} is not supported", url.splitn(3, ':').take(2).collect::<Vec<_>>().join(":"))
            .into(),
    )
}

pub(crate) async fn connect(config: &Config) -> Result<Client, tokio_postgres::Error> {
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!(%error, "the storage connection stopped");
        }
    });
    Ok(client)
}

pub(crate) fn statement(template: &str, table: &str) -> Box<str> {
    let mut out = String::with_capacity(template.len() + table.len());
    let mut parts = template.split("%%").peekable();
    while let Some(part) = parts.next() {
        out.push_str(&part.replace("%s", table));
        if parts.peek().is_some() {
            out.push('%');
        }
    }
    out.into_boxed_str()
}

pub(crate) fn numbered(statement: &str, prefix: Option<&str>) -> Box<str> {
    let Some(prefix) = prefix else { return statement.into() };
    let mut out = String::with_capacity(statement.len() + 8);
    let (mut quote, mut number) = (None, 0);
    for char in statement.chars() {
        match (quote, char) {
            (None, '?') => {
                number += 1;
                let _ = write!(out, "{prefix}{number}");
                continue;
            }
            (None, '\'' | '"') => quote = Some(char),
            (Some(open), _) if open == char => quote = None,
            _ => {}
        }
        out.push(char);
    }
    out.into_boxed_str()
}

struct Link {
    target: Target,
    driver: Option<Driver>,
    delay: Duration,
    attempts: u32,
}

impl Link {
    async fn retried<T>(
        &mut self,
        mut work: impl AsyncFnMut(&mut Driver) -> Result<T, Failure>,
    ) -> Result<T, Error> {
        let mut attempt = 1;
        loop {
            let driver = match self.driver.take() {
                Some(driver) => Ok(driver),
                None => self.target.connect().await,
            };
            let error = match driver {
                Ok(driver) => match work(self.driver.insert(driver)).await {
                    Ok(value) => return Ok(value),
                    Err(error) => error,
                },
                Err(error) => error,
            };
            self.driver = None;
            if attempt >= self.attempts {
                return Err(Error::Exhausted(attempt, Box::new(error)));
            }
            tracing::warn!(%error, attempt, "the offset table cannot be used, trying again");
            attempt += 1;
            sleep(self.delay).await;
        }
    }
}

pub struct Jdbc {
    link: Link,
    select: Box<str>,
    delete: Box<str>,
    insert: Box<str>,
    data: Vec<(String, String)>,
    sequence: i32,
}

impl Jdbc {
    pub async fn open(settings: Settings) -> Result<Self, Error> {
        let Settings {
            url,
            user,
            password,
            table,
            create,
            select,
            delete,
            insert,
            delay,
            attempts,
        } = settings;
        let target = Target::parse(&url, user.as_deref(), password.as_deref())?;
        let insert = numbered(&statement(&insert, &table), target.placeholder());
        let delay = Duration::from_millis(delay);
        let link = Link { target, driver: None, delay, attempts };
        let (select, delete) = (statement(&select, &table), statement(&delete, &table));
        let mut jdbc = Self { link, select, delete, insert, data: Vec::new(), sequence: 0 };
        tracing::info!(%url, "Starting JdbcOffsetBackingStore");
        let create = statement(&create, &table);
        let created = async |driver: &mut Driver| {
            if !driver.exists(&table).await? {
                tracing::info!(%table, "Creating table to store offset");
                driver.run(&create).await?;
            }
            Ok(())
        };
        jdbc.link.retried(created).await?;
        let select = &*jdbc.select;
        let rows = jdbc.link.retried(async |driver| driver.rows(select).await).await?;
        for (key, value) in rows {
            let (Some(key), Some(value)) = (key, value) else {
                let cause = "java.lang.NullPointerException";
                return Err(Error::Failed(
                    "the offset table holds a null key or value".into(),
                    cause.into(),
                ));
            };
            match jdbc.data.iter_mut().find(|(known, _)| *known == key) {
                Some((_, old)) => *old = value,
                None => jdbc.data.push((key, value)),
            }
        }
        Ok(jdbc)
    }

    pub fn load(&self, key: &str) -> Option<Vec<u8>> {
        self.data.iter().find(|(known, _)| known == key).map(|(_, value)| value.as_bytes().into())
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        match self.data.iter_mut().find(|(known, _)| known == key) {
            Some((_, old)) => {
                old.clear();
                old.push_str(value);
            }
            None => self.data.push((key.into(), value.into())),
        }
        let Self { link, delete, insert, data, sequence, .. } = self;
        let hashes: Vec<i32> =
            data.iter().map(|(key, _)| java_hash(key).unwrap_or_default()).collect();
        let order = java_concurrent_order(&hashes);
        let written = async |driver: &mut Driver| {
            driver.begin().await?;
            driver.run(delete).await?;
            for (key, value) in order.iter().map(|&at| &data[at]) {
                let at = Local::now().naive_local().trunc_subsecs(3);
                *sequence = sequence.wrapping_add(1);
                let id = Uuid::new_v4().to_string();
                let row = Insert { id: &id, key, value, at, sequence: *sequence };
                driver.insert(insert, &row).await?;
            }
            driver.commit().await?;
            Ok(())
        };
        link.retried(written).await
    }
}

#[cfg(test)]
mod tests {
    use super::{Jdbc, Settings, numbered, statement};

    fn sqlite(path: &str) -> Settings {
        let text = format!("connection.url=jdbc:sqlite:{path}\ntable.name=offsets\n");
        let properties = rivule_config::Properties::parse(&text).expect("properties");
        properties.section("").expect("settings")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_named_in_the_environment_keeps_offsets() {
        let Ok(url) = std::env::var("RIVULE_JDBC_URL") else { return };
        let user = std::env::var("RIVULE_JDBC_USER").unwrap_or_default();
        let password = std::env::var("RIVULE_JDBC_PASSWORD").unwrap_or_default();
        let table = format!("offsets_{}", uuid::Uuid::new_v4().simple());
        let text = format!(
            "connection.url={url}\nconnection.user={user}\nconnection.password={password}\ntable.name={table}\n"
        );
        let settings = || {
            let properties = rivule_config::Properties::parse(&text).expect("properties");
            properties.section::<Settings>("").expect("settings")
        };
        let mut store = Jdbc::open(settings()).await.expect("opened");
        store.save("a", "1").await.expect("saved");
        store.save("a", "2").await.expect("saved");
        drop(store);
        let store = Jdbc::open(settings()).await.expect("reopened");
        assert_eq!(store.load("a").as_deref(), Some(&b"2"[..]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sqlite_offsets_are_kept_like_the_java_store() {
        let path = std::env::temp_dir().join(format!("rivule-{}.db", uuid::Uuid::new_v4()));
        let path = path.to_string_lossy().replace('\\', "/");
        let mut store = Jdbc::open(sqlite(&path)).await.expect("opened");
        assert_eq!(store.load("a"), None);
        store.save("a", "1").await.expect("saved");
        store.save("b", "2").await.expect("saved");
        store.save("a", "3").await.expect("saved");
        drop(store);
        let store = Jdbc::open(sqlite(&path)).await.expect("reopened");
        assert_eq!(store.load("a").as_deref(), Some(&b"3"[..]));
        assert_eq!(store.load("b").as_deref(), Some(&b"2"[..]));
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_row_takes_the_next_sequence_number_even_after_a_failed_attempt_like_java() {
        let path = std::env::temp_dir().join(format!("rivule-{}.db", uuid::Uuid::new_v4()));
        let path = path.to_string_lossy().replace('\\', "/");
        let text = format!(
            "connection.url=jdbc:sqlite:{path}\ntable.name=offsets\n\
             connection.wait.retry.delay.ms=1\n\
             table.ddl=CREATE TABLE %s (id VARCHAR(36), offset_key VARCHAR(1255), \
             offset_val VARCHAR(1255), record_insert_ts TIMESTAMP NOT NULL, \
             record_insert_seq INTEGER NOT NULL CHECK (record_insert_seq > 1))\n"
        );
        let properties = rivule_config::Properties::parse(&text).expect("properties");
        let mut store =
            Jdbc::open(properties.section("").expect("settings")).await.expect("opened");
        store.save("a", "1").await.expect("saved on the second attempt");
        store.save("b", "2").await.expect("saved");
        drop(store);
        let mut seen = sqlite(&path);
        seen.select = "SELECT CAST(record_insert_seq AS TEXT) AS offset_key, \
            CAST(record_insert_ts AS TEXT) AS offset_val FROM %s"
            .into();
        let rows = Jdbc::open(seen).await.expect("reopened");
        assert_eq!(rows.load("2"), None);
        for sequence in ["3", "4"] {
            let at = rows.load(sequence).expect("a row");
            let at = String::from_utf8_lossy(&at).into_owned();
            let fraction = at.rsplit_once('.').map_or(0, |(_, fraction)| fraction.len());
            assert!(fraction <= 3, "{at}");
        }
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_row_without_a_value_fails_the_start_like_java() {
        let path = std::env::temp_dir().join(format!("rivule-{}.db", uuid::Uuid::new_v4()));
        let path = path.to_string_lossy().replace('\\', "/");
        let mut store = Jdbc::open(sqlite(&path)).await.expect("opened");
        store.save("a", "1").await.expect("saved");
        drop(store);
        let mut seen = sqlite(&path);
        seen.select = "SELECT offset_key, NULL AS offset_val FROM %s".into();
        let Err(error) = Jdbc::open(seen).await else { panic!("refused") };
        let cause = std::error::Error::source(&error).expect("a cause").to_string();
        assert_eq!(cause, "java.lang.NullPointerException");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn placeholders_follow_each_driver() {
        let insert = statement("INSERT INTO %s VALUES ( ?, '?', ? ) -- 100%%", "t");
        assert_eq!(&*numbered(&insert, Some("$")), "INSERT INTO t VALUES ( $1, '?', $2 ) -- 100%");
        assert_eq!(
            &*numbered(&insert, Some("@P")),
            "INSERT INTO t VALUES ( @P1, '?', @P2 ) -- 100%"
        );
        assert_eq!(&*numbered(&insert, None), "INSERT INTO t VALUES ( ?, '?', ? ) -- 100%");
    }
}
