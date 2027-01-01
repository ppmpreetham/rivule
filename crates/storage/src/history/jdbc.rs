use std::borrow::Cow;
use std::pin::pin;
use std::time::Duration;

use chrono::{Local, SubsecRound};
use futures_util::TryStreamExt;
use serde::Deserialize;
use tokio::time::sleep;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, Error as Failure};
use uuid::Uuid;

use super::{Error, Record, Store, jackson_text};
use crate::jdbc::{connect, numbered, postgres, statement};

const CHUNK: usize = 65_000;
const TYPES: [Type; 5] = [Type::TEXT, Type::TEXT, Type::INT4, Type::TIMESTAMP, Type::INT4];

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(rename = "connection.url", alias = "url")]
    url: Box<str>,
    #[serde(rename = "connection.user", alias = "user")]
    user: Option<Box<str>>,
    #[serde(rename = "connection.password", alias = "password")]
    password: Option<Box<str>>,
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
    #[serde(rename = "table.name", alias = "schema.history.table.name", default = "default_table")]
    table: Box<str>,
    #[serde(rename = "table.ddl", alias = "schema.history.table.ddl", default = "default_create")]
    create: Box<str>,
    #[serde(
        rename = "table.select",
        alias = "schema.history.table.select",
        default = "default_select"
    )]
    select: Box<str>,
    #[serde(
        rename = "table.exists",
        alias = "schema.history.table.exists",
        default = "default_any"
    )]
    any: Box<str>,
    #[serde(
        rename = "table.insert",
        alias = "schema.history.table.insert",
        default = "default_insert"
    )]
    insert: Box<str>,
}

const fn default_delay() -> u64 {
    3000
}

const fn default_attempts() -> u32 {
    5
}

fn default_table() -> Box<str> {
    "debezium_database_history".into()
}

fn default_create() -> Box<str> {
    "CREATE TABLE %s(id VARCHAR(36) NOT NULL,history_data VARCHAR(65000),history_data_seq INTEGER,\
     record_insert_ts TIMESTAMP NOT NULL,record_insert_seq INTEGER NOT NULL,PRIMARY KEY (id, history_data_seq))"
        .into()
}

fn default_select() -> Box<str> {
    "SELECT id, history_data FROM %s ORDER BY record_insert_ts, record_insert_seq, id, history_data_seq".into()
}

fn default_any() -> Box<str> {
    "SELECT * FROM %s LIMIT 1".into()
}

fn default_insert() -> Box<str> {
    "INSERT INTO %s(id, history_data, history_data_seq, record_insert_ts, record_insert_seq) VALUES ( ?, ?, ?, ?, ? )"
        .into()
}

fn table_name(name: &str) -> &str {
    let mut parts = name.trim_end_matches('.').split('.');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(_), Some(table), None) => table,
        _ => name,
    }
}

fn chunks(text: &str) -> impl Iterator<Item = Cow<'_, str>> {
    let (mut rest, mut halved) = (text, false);
    std::iter::from_fn(move || {
        let lead = std::mem::take(&mut halved);
        if rest.is_empty() && !lead {
            return None;
        }
        let mut units = usize::from(lead);
        let (mut end, mut resume) = (rest.len(), rest.len());
        for (at, char) in rest.char_indices() {
            if units + char.len_utf16() > CHUNK {
                halved = units < CHUNK;
                (end, resume) = (at, if halved { at + char.len_utf8() } else { at });
                break;
            }
            units += char.len_utf16();
        }
        let body = &rest[..end];
        rest = &rest[resume..];
        Some(match (lead, halved) {
            (false, false) => Cow::Borrowed(body),
            (lead, halved) => Cow::Owned(format!(
                "{}{body}{}",
                if lead { "?" } else { "" },
                if halved { "?" } else { "" }
            )),
        })
    })
}

struct Link {
    config: Config,
    client: Option<Client>,
    attempts: u32,
    delay: Duration,
}

impl Link {
    async fn run<T>(
        &mut self,
        name: &str,
        mut work: impl AsyncFnMut(&mut Client) -> Result<T, Failure>,
    ) -> Result<T, Error> {
        let mut attempt = 1;
        loop {
            let failure = match self.client.take() {
                Some(client) if !client.is_closed() => {
                    let client = self.client.insert(client);
                    match work(client).await {
                        Ok(value) => return Ok(value),
                        Err(error) => {
                            tracing::warn!(%error, attempt, name, "the schema history statement failed");
                            self.client = None;
                            error
                        }
                    }
                }
                _ => match connect(&self.config).await {
                    Ok(client) => {
                        self.client = Some(client);
                        continue;
                    }
                    Err(error) => {
                        tracing::error!(%error, attempt, "cannot connect to the schema history database");
                        error
                    }
                },
            };
            if attempt >= self.attempts {
                return Err(Error::Jdbc(failure));
            }
            attempt += 1;
            sleep(self.delay).await;
        }
    }
}

pub struct Jdbc {
    link: Link,
    table: Box<str>,
    create: Box<str>,
    select: Box<str>,
    any: Box<str>,
    insert: Box<str>,
    sequence: i32,
    line: Vec<u8>,
    pending: String,
}

impl Jdbc {
    pub async fn start(settings: Settings) -> Result<Self, Error> {
        let Settings { url, user, password, delay, attempts, table, create, select, any, insert } =
            settings;
        let table = table_name(&table);
        let config = postgres(&url, user.as_deref(), password.as_deref())?;
        let client = connect(&config).await.map_err(|error| {
            tracing::error!(%error, "Unable to create connection");
            Error::Store("Database connection must be set before it is started".into())
        })?;
        let delay = Duration::from_millis(delay);
        let link = Link { config, client: Some(client), attempts, delay };
        let mut jdbc = Self {
            link,
            create: statement(&create, table),
            select: statement(&select, table),
            any: statement(&any, table),
            insert: numbered(&statement(&insert, table), Some("$")),
            table: table.into(),
            sequence: 0,
            line: Vec::new(),
            pending: String::new(),
        };
        if !jdbc.storage_exists().await? {
            jdbc.initialize().await?;
        }
        Ok(jdbc)
    }
}

async fn has_table(client: &Client, table: &str) -> Result<bool, Failure> {
    let found = client
        .query_opt("SELECT 1 FROM pg_catalog.pg_class WHERE relname LIKE $1 LIMIT 1", &[&table])
        .await?;
    Ok(found.is_some())
}

impl Store for Jdbc {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.compact(&mut self.line);
        let line =
            str::from_utf8(&self.line).map_err(|_| Error::Store("a record is not UTF-8".into()))?;
        let mut id = [0; 36];
        let id = &*Uuid::new_v4().hyphenated().encode_lower(&mut id);
        let written = Local::now().naive_local().trunc_subsecs(3);
        self.sequence = self.sequence.wrapping_add(1);
        let (insert, sequence) = (&*self.insert, self.sequence);
        self.link
            .run("store history record", async |client| {
                let transaction = client.transaction().await?;
                let insert = transaction.prepare_typed(insert, &TYPES).await?;
                for (part, chunk) in (0_i32..).zip(chunks(line)) {
                    let chunk = &*chunk;
                    transaction
                        .execute(&insert, &[&id, &chunk, &part, &written, &sequence])
                        .await?;
                }
                transaction.commit().await
            })
            .await
    }

    async fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        if !self.exists().await? {
            tracing::error!("Storage does not exist when recovering records");
            return Ok(());
        }
        let (select, pending) = (&*self.select, &mut self.pending);
        let mut current = String::new();
        let mut known = false;
        let mut outcome = Ok(());
        self.link
            .run("recover history records", async |client| {
                pending.clear();
                current.clear();
                known = false;
                outcome = Ok(());
                let mut rows = pin!(client.query_raw(select, std::iter::empty::<&str>()).await?);
                while let Some(row) = rows.try_next().await? {
                    let (id, data) =
                        (row.try_get::<_, Option<&str>>(0)?, row.try_get::<_, Option<&str>>(1)?);
                    if known && Some(&*current) != id && !pending.is_empty() {
                        outcome = deliver(pending, known.then_some(&*current), each);
                        if outcome.is_err() {
                            return Ok(());
                        }
                        pending.clear();
                    }
                    pending.push_str(data.unwrap_or("null"));
                    current.clear();
                    current.push_str(id.unwrap_or_default());
                    known = id.is_some();
                }
                if !pending.is_empty() {
                    outcome = deliver(pending, known.then_some(&*current), each);
                }
                Ok(())
            })
            .await?;
        outcome
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        if !self.storage_exists().await? {
            return Ok(false);
        }
        let any = &*self.any;
        self.link
            .run("history records exist check", async |client| {
                let rows = client.query_raw(any, std::iter::empty::<&str>()).await?;
                Ok(pin!(rows).try_next().await?.is_some())
            })
            .await
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        let table = &*self.table;
        self.link.run("history storage exists", async |client| has_table(client, table).await).await
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        let (table, create) = (&*self.table, &*self.create);
        self.link
            .run("initialize storage", async |client| {
                if !has_table(client, table).await? {
                    tracing::info!(table, "creating the table that stores the schema history");
                    client.batch_execute(create).await?;
                }
                Ok(())
            })
            .await
    }
}

fn deliver<E: From<Error>>(
    text: &str,
    id: Option<&str>,
    each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
) -> Result<(), E> {
    let text = jackson_text(text.as_bytes());
    let record = Record::parse(&text).map_err(|_| {
        let id = id.unwrap_or("null");
        Error::Store(format!("cannot read schema history record {id}").into())
    })?;
    each(record)
}

#[cfg(test)]
mod tests {
    use super::{CHUNK, chunks, numbered, statement, table_name};

    #[test]
    fn statements_name_the_table_and_number_their_parameters() {
        let insert = numbered(
            &statement("INSERT INTO \"%s\" VALUES ( ?, '?', \"a?\", ? ) -- 100%%s", "h"),
            Some("$"),
        );
        assert_eq!(&*insert, "INSERT INTO \"h\" VALUES ( $1, '?', \"a?\", $2 ) -- 100%s");
    }

    #[test]
    fn database_and_table_are_split_like_java() {
        for (name, table) in [
            ("db.t", "t"),
            ("t", "t"),
            ("a.", "a."),
            ("a.b.", "b"),
            ("a.b..", "b"),
            ("a.b.c", "a.b.c"),
        ] {
            assert_eq!(table_name(name), table, "{name}");
        }
    }

    #[test]
    fn long_records_are_split_by_utf16_units_like_java() {
        let text = format!("{}😀{}", "a".repeat(CHUNK - 1), "b".repeat(CHUNK));
        let parts = chunks(&text).collect::<Vec<_>>();
        assert_eq!(parts.iter().map(|part| part.len()).collect::<Vec<_>>(), [CHUNK, CHUNK, 1]);
        assert_eq!(parts.concat(), format!("{}??{}", "a".repeat(CHUNK - 1), "b".repeat(CHUNK)));
        let whole = format!("{}😀", "a".repeat(CHUNK - 2));
        assert_eq!(chunks(&whole).collect::<Vec<_>>(), [whole.as_str()]);
        let last = format!("{}😀", "a".repeat(CHUNK - 1));
        assert_eq!(chunks(&last).map(|part| part.len()).collect::<Vec<_>>(), [CHUNK, 1]);
        let next = format!("{}😀", "a".repeat(CHUNK));
        assert_eq!(chunks(&next).collect::<Vec<_>>(), ["a".repeat(CHUNK).as_str(), "😀"]);
        assert_eq!(chunks("").count(), 0);
    }
}
