use std::time::Duration;

use serde::Deserialize;
use tokio::time::sleep;
use tokio_postgres::{Client, Config, Error as Failure, NoTls};

use super::Error;

const POSTGRES: &str = "jdbc:postgresql:";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "connection.url", alias = "url")]
    url: String,
    #[serde(rename = "connection.user", alias = "user")]
    user: Option<String>,
    #[serde(rename = "connection.password", alias = "password")]
    password: Option<String>,
    #[serde(rename = "table.name", alias = "offset.table.name", default = "default_table")]
    table: String,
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

pub struct Jdbc {
    config: Config,
    table: Box<str>,
    client: Option<Client>,
    delay: Duration,
    attempts: u32,
}

pub(crate) fn postgres(
    url: &str,
    user: Option<&str>,
    password: Option<&str>,
) -> Result<Config, Error> {
    let address = url.strip_prefix(POSTGRES).ok_or_else(|| {
        Error::Url(url.splitn(3, ':').take(2).collect::<Vec<_>>().join(":").into())
    })?;
    let mut config = format!("postgresql:{address}").parse::<Config>()?;
    user.map(|user| config.user(user));
    password.map(|password| config.password(password));
    Ok(config)
}

pub(crate) async fn connect(config: &Config) -> Result<Client, Failure> {
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::error!(%error, "the storage connection stopped");
        }
    });
    Ok(client)
}

async fn open(config: &Config, table: &str) -> Result<Client, Failure> {
    let client = connect(config).await?;
    let create = format!(
        "CREATE TABLE IF NOT EXISTS {table} (id VARCHAR(36) NOT NULL, \
         offset_key VARCHAR(1255), offset_val VARCHAR(1255), \
         record_insert_ts TIMESTAMP NOT NULL, record_insert_seq INTEGER NOT NULL, \
         PRIMARY KEY (id))"
    );
    client.batch_execute(&create).await?;
    Ok(client)
}

impl Jdbc {
    pub fn open(settings: Settings) -> Result<Self, Error> {
        let Settings { url, user, password, table, delay, attempts } = settings;
        let config = postgres(&url, user.as_deref(), password.as_deref())?;
        let delay = Duration::from_millis(delay);
        Ok(Self { config, table: table.into(), client: None, delay, attempts })
    }

    async fn retried<T>(
        &mut self,
        mut work: impl AsyncFnMut(&Client) -> Result<T, Failure>,
    ) -> Result<T, Error> {
        let mut attempt = 1;
        loop {
            let done = match self.client().await {
                Ok(client) => work(client).await,
                Err(error) => Err(error),
            };
            let error = match done {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            self.client = None;
            if attempt >= self.attempts {
                return Err(Error::Exhausted(attempt, error));
            }
            tracing::warn!(%error, attempt, "the offset table cannot be used, trying again");
            attempt += 1;
            sleep(self.delay).await;
        }
    }

    async fn client(&mut self) -> Result<&Client, Failure> {
        let client = match self.client.take().filter(|client| !client.is_closed()) {
            Some(client) => client,
            None => open(&self.config, &self.table).await?,
        };
        Ok(self.client.insert(client))
    }

    pub async fn load(&mut self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let query = format!(
            "SELECT offset_val FROM {} WHERE offset_key = $1 \
             ORDER BY record_insert_ts DESC, record_insert_seq DESC LIMIT 1",
            self.table
        );
        let row = self.retried(async |client| client.query_opt(&query, &[&key]).await).await?;
        Ok(row.map(|row| row.get::<_, &str>(0).into()))
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        let statement = format!(
            "WITH old AS (DELETE FROM {0} WHERE offset_key = $1) \
             INSERT INTO {0} VALUES (gen_random_uuid()::text, $1, $2, localtimestamp, 1)",
            self.table
        );
        self.retried(async |client| client.execute(&statement, &[&key, &value]).await).await?;
        Ok(())
    }
}
