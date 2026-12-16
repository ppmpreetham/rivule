use std::time::Duration;

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{
    Client, ConnectionAddr, ErrorKind, FromRedisValue, IntoConnectionInfo, Pipeline,
    RedisConnectionInfo, RedisError, RedisResult,
};
use serde::Deserialize;
use tokio::time::sleep;

const PORT: u16 = 6379;
const TRANSIENT: [&str; 4] = ["OOM", "LOADING", "BUSY", "TRYAGAIN"];

#[derive(Debug, Deserialize)]
pub struct RedisSettings {
    address: String,
    #[serde(rename = "db.index", default)]
    database: i64,
    user: Option<String>,
    password: Option<String>,
    #[serde(rename = "connection.timeout.ms", default = "default_timeout")]
    connection_timeout: u64,
    #[serde(rename = "socket.timeout.ms", default = "default_timeout")]
    socket_timeout: u64,
    #[serde(rename = "retry.initial.delay.ms", default = "default_initial_delay")]
    initial_delay: u64,
    #[serde(rename = "retry.max.delay.ms", default = "default_max_delay")]
    max_delay: u64,
}

const fn default_timeout() -> u64 {
    2000
}

const fn default_initial_delay() -> u64 {
    300
}

const fn default_max_delay() -> u64 {
    10_000
}

pub struct RedisClient {
    connection: ConnectionManager,
    initial_delay: Duration,
    max_delay: Duration,
}

impl RedisSettings {
    pub const KEYS: [&'static str; 8] = [
        "address",
        "db.index",
        "user",
        "password",
        "connection.timeout.ms",
        "socket.timeout.ms",
        "retry.initial.delay.ms",
        "retry.max.delay.ms",
    ];

    fn address(&self) -> RedisResult<ConnectionAddr> {
        let Some((host, port)) = self.address.rsplit_once(':') else {
            return Ok(ConnectionAddr::Tcp(self.address.as_str().into(), PORT));
        };
        let port = port.parse().map_err(|_| {
            RedisError::from((ErrorKind::InvalidClientConfig, "the port is not a number"))
        })?;
        Ok(ConnectionAddr::Tcp(host.into(), port))
    }

    pub async fn connect(&self) -> RedisResult<RedisClient> {
        let login = RedisConnectionInfo::default().set_db(self.database);
        let login = self.user.iter().fold(login, RedisConnectionInfo::set_username);
        let login = self.password.iter().fold(login, RedisConnectionInfo::set_password);
        let options = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(Duration::from_millis(self.connection_timeout)))
            .set_response_timeout(Some(Duration::from_millis(self.socket_timeout)));
        let connection =
            Client::open(self.address()?.into_connection_info()?.set_redis_settings(login))?
                .get_connection_manager_with_config(options)
                .await?;
        Ok(RedisClient {
            connection,
            initial_delay: Duration::from_millis(self.initial_delay),
            max_delay: Duration::from_millis(self.max_delay),
        })
    }
}

impl RedisClient {
    pub async fn run<T: FromRedisValue>(&mut self, pipeline: &Pipeline) -> RedisResult<T> {
        let mut delay = self.initial_delay;
        loop {
            match pipeline.query_async(&mut self.connection).await {
                Ok(value) => return Ok(value),
                Err(error) => wait_if_transient(error, delay).await?,
            }
            delay = (delay * 2).min(self.max_delay);
        }
    }
}

async fn wait_if_transient(error: RedisError, delay: Duration) -> RedisResult<()> {
    let text = error.to_string();
    if !error.is_io_error() && !TRANSIENT.iter().any(|code| text.contains(code)) {
        return Err(error);
    }
    tracing::warn!(%error, "Redis is not available, the command is sent again");
    sleep(delay).await;
    Ok(())
}
