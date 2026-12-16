use serde::Deserialize;
use tokio_postgres::{Client, Config, NoTls};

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
}

fn default_table() -> String {
    "debezium_offset_storage".into()
}

pub struct Jdbc {
    client: Client,
    table: Box<str>,
}

impl Jdbc {
    pub async fn open(settings: Settings) -> Result<Self, Error> {
        let Settings { url, user, password, table } = settings;
        let address = url.strip_prefix(POSTGRES).ok_or_else(|| {
            Error::Url(url.splitn(3, ':').take(2).collect::<Vec<_>>().join(":").into())
        })?;
        let mut config = format!("postgresql:{address}").parse::<Config>()?;
        user.map(|user| config.user(user));
        password.map(|password| config.password(password));
        let (client, connection) = config.connect(NoTls).await?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::error!(%error, "the offset store connection stopped");
            }
        });
        client
            .batch_execute(&format!(
                "CREATE TABLE IF NOT EXISTS {table} (id VARCHAR(36) NOT NULL, \
                 offset_key VARCHAR(1255), offset_val VARCHAR(1255), \
                 record_insert_ts TIMESTAMP NOT NULL, record_insert_seq INTEGER NOT NULL, \
                 PRIMARY KEY (id))"
            ))
            .await?;
        Ok(Self { client, table: table.into() })
    }

    pub async fn load(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let query = format!(
            "SELECT offset_val FROM {} WHERE offset_key = $1 \
             ORDER BY record_insert_ts DESC, record_insert_seq DESC LIMIT 1",
            self.table
        );
        let row = self.client.query_opt(&query, &[&key]).await?;
        Ok(row.map(|row| row.get::<_, &str>(0).into()))
    }

    pub async fn save(&self, key: &str, value: &str) -> Result<(), Error> {
        let statement = format!(
            "WITH old AS (DELETE FROM {0} WHERE offset_key = $1) \
             INSERT INTO {0} VALUES (gen_random_uuid()::text, $1, $2, localtimestamp, 1)",
            self.table
        );
        self.client.execute(&statement, &[&key, &value]).await?;
        Ok(())
    }
}
