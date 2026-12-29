use std::time::Duration;

use redis::aio::MultiplexedConnection;
use redis::cluster::{ClusterClient, ClusterClientBuilder};
use redis::cluster_async::ClusterConnection;
use redis::cluster_routing::{RoutingInfo, SingleNodeRoutingInfo};
use redis::{
    AsyncConnectionConfig, Client, ClientTlsConfig, Cmd, ConnectionAddr, ConnectionInfo, ErrorKind,
    FromRedisValue, IntoConnectionInfo, Pipeline, RedisConnectionInfo, RedisError, RedisResult,
    TlsCertificates, Value, cmd, from_redis_value,
};
use rivule_config::flag;
use serde::Deserialize;
use tokio::time::sleep;

use super::keystore::{Keystore, KeystoreError};

const ATTEMPTS: u32 = 5;
const TRANSIENT: [&str; 5] = ["OOM", "LOADING", "BUSY", "TRYAGAIN", "CLUSTERDOWN"];

#[derive(Deserialize)]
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
    #[serde(rename = "cluster.enabled", default, deserialize_with = "flag")]
    cluster: bool,
    #[serde(rename = "ssl.enabled", default, deserialize_with = "flag")]
    tls: bool,
    #[serde(rename = "ssl.hostname.verification.enabled", default, deserialize_with = "flag")]
    verify: bool,
    #[serde(rename = "ssl.truststore.path", default)]
    truststore: String,
    #[serde(rename = "ssl.truststore.password", default)]
    truststore_password: String,
    #[serde(rename = "ssl.keystore.path", default)]
    keystore: String,
    #[serde(rename = "ssl.keystore.password", default)]
    keystore_password: String,
    #[serde(rename = "wait.enabled", default, deserialize_with = "flag")]
    wait: bool,
    #[serde(rename = "wait.timeout.ms", default = "default_wait")]
    wait_timeout: u64,
    #[serde(rename = "wait.retry.enabled", default, deserialize_with = "flag")]
    wait_retry: bool,
    #[serde(rename = "wait.retry.delay.ms", default = "default_wait")]
    wait_delay: u64,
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

const fn default_wait() -> u64 {
    1000
}

enum Connection {
    Single(Box<Single>),
    Cluster(ClusterConnection),
}

struct Single {
    client: Client,
    config: AsyncConnectionConfig,
    name: &'static str,
    open: Option<MultiplexedConnection>,
}

pub struct RedisClient {
    connection: Connection,
    initial_delay: Duration,
    max_delay: Duration,
    wait: Option<Wait>,
    pub wait_delay: Duration,
}

struct Wait {
    command: Pipeline,
    timeout: u64,
    retry: bool,
}

fn invalid(text: &'static str) -> RedisError {
    (ErrorKind::InvalidClientConfig, text).into()
}

impl RedisSettings {
    pub const KEYS: [&'static str; 20] = [
        "address",
        "db.index",
        "user",
        "password",
        "connection.timeout.ms",
        "socket.timeout.ms",
        "retry.initial.delay.ms",
        "retry.max.delay.ms",
        "cluster.enabled",
        "ssl.enabled",
        "ssl.hostname.verification.enabled",
        "ssl.truststore.path",
        "ssl.truststore.password",
        "ssl.truststore.type",
        "ssl.keystore.path",
        "ssl.keystore.password",
        "ssl.keystore.type",
        "wait.enabled",
        "wait.timeout.ms",
        "wait.retry",
    ];

    fn node(&self, address: &str) -> RedisResult<ConnectionInfo> {
        let (host, port) = address
            .trim()
            .rsplit_once(':')
            .ok_or_else(|| invalid("the address must be host:port"))?;
        let port = port.parse().map_err(|_| invalid("the port is not a number"))?;
        let host = host.to_owned();
        let address = if self.tls {
            ConnectionAddr::TcpTls { host, port, insecure: false, tls_params: None }
        } else {
            ConnectionAddr::Tcp(host, port)
        };
        let login = RedisConnectionInfo::default().set_db(self.database);
        let login = self.user.iter().fold(login, RedisConnectionInfo::set_username);
        let login = self.password.iter().fold(login, RedisConnectionInfo::set_password);
        Ok(address.into_connection_info()?.set_redis_settings(login))
    }

    fn certificates(&self) -> RedisResult<TlsCertificates> {
        let failed = |error: KeystoreError| {
            let text = "cannot read a keystore";
            RedisError::from((ErrorKind::InvalidClientConfig, text, error.to_string()))
        };
        if self.truststore.is_empty() && self.keystore.is_empty() {
            return Ok(TlsCertificates { root_cert: None, client_tls: None });
        }
        let keys = match &*self.keystore_password {
            "" => Keystore::read_without_password(&self.keystore),
            password => Keystore::read(&self.keystore, password, password),
        };
        let keys = keys.map_err(failed)?;
        let trusted = match &*self.truststore_password {
            "" => Keystore::read_without_password(&self.truststore),
            password => Keystore::read(&self.truststore, password, password),
        };
        let trusted = trusted.map_err(failed)?;
        Ok(TlsCertificates {
            root_cert: Some(trusted.trusted.into()),
            client_tls: (!keys.key.is_empty()).then(|| ClientTlsConfig {
                client_cert: keys.chain.into(),
                client_key: keys.key.into(),
            }),
        })
    }

    const fn answer(&self) -> Duration {
        let wait = if self.wait { self.wait_timeout } else { 0 };
        Duration::from_millis(self.socket_timeout + wait)
    }

    async fn single(&self, name: &'static str) -> RedisResult<Connection> {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_millis(self.connection_timeout)))
            .set_response_timeout(Some(self.answer()));
        let node = self.node(self.address.split(',').next().unwrap_or_default())?;
        let client = if self.tls {
            let client = Client::build_with_tls(node, self.certificates()?)?;
            let node = client.get_connection_info();
            let mut address = node.addr().to_owned();
            address.set_danger_accept_invalid_hostnames(!self.verify);
            Client::open(node.to_owned().set_addr(address))?
        } else {
            Client::open(node)?
        };
        let mut single = Single { client, config, name, open: None };
        single.opened().await?;
        Ok(Connection::Single(Box::new(single)))
    }

    async fn cluster(&self) -> RedisResult<Connection> {
        let nodes = self.address.split(',').map(|address| self.node(address));
        let builder = ClusterClient::builder(nodes.collect::<RedisResult<Vec<_>>>()?)
            .connection_timeout(Duration::from_millis(self.connection_timeout))
            .response_timeout(Duration::from_millis(self.socket_timeout))
            .overall_response_timeout(Some(Duration::from_millis(self.socket_timeout) * ATTEMPTS))
            .retries(ATTEMPTS - 1);
        let builder = self.user.iter().fold(builder, ClusterClientBuilder::username);
        let builder = self.password.iter().fold(builder, ClusterClientBuilder::password);
        let builder = if self.tls {
            builder.certs(self.certificates()?).danger_accept_invalid_hostnames(!self.verify)
        } else {
            builder
        };
        Ok(Connection::Cluster(builder.build()?.get_async_connection().await?))
    }

    #[must_use]
    pub const fn delay_error(&self) -> Option<&'static str> {
        if self.initial_delay == 0 {
            Some("Initial delay must be positive")
        } else if self.initial_delay >= self.max_delay {
            Some("Maximum delay must be greater than initial delay")
        } else {
            None
        }
    }

    pub async fn connect_within(
        &self,
        name: &'static str,
        attempts: u32,
    ) -> RedisResult<RedisClient> {
        let delays =
            (Duration::from_millis(self.initial_delay), Duration::from_millis(self.max_delay));
        within(attempts, delays, "Connection to Redis", async || self.connect(name).await).await
    }

    pub async fn connect(&self, name: &'static str) -> RedisResult<RedisClient> {
        if self.wait && self.wait_timeout == 0 {
            return Err(invalid("wait.timeout.ms must be positive"));
        }
        let mut wait = Pipeline::with_capacity(1);
        wait.cmd("WAIT").arg(1).arg(self.wait_timeout);
        Ok(RedisClient {
            connection: if self.cluster {
                self.cluster().await?
            } else {
                self.single(name).await?
            },
            initial_delay: Duration::from_millis(self.initial_delay),
            max_delay: Duration::from_millis(self.max_delay),
            wait: (self.wait && !self.cluster).then_some(Wait {
                command: wait,
                timeout: self.wait_timeout,
                retry: self.wait_retry,
            }),
            wait_delay: Duration::from_millis(self.wait_delay),
        })
    }
}

impl Single {
    async fn opened(&mut self) -> RedisResult<&mut MultiplexedConnection> {
        let connection = match self.open.take() {
            Some(connection) => connection,
            None => self.named().await?,
        };
        Ok(self.open.insert(connection))
    }

    async fn named(&self) -> RedisResult<MultiplexedConnection> {
        let mut connection =
            self.client.get_multiplexed_async_connection_with_config(&self.config).await?;
        let named: RedisResult<()> =
            cmd("CLIENT").arg("SETNAME").arg(self.name).query_async(&mut connection).await;
        match named {
            Err(error) if error.code().is_some() => {
                tracing::warn!(%error, "Failed to set client name");
            }
            Err(error) => return Err(error),
            Ok(()) => {}
        }
        Ok(connection)
    }

    async fn run<T>(
        &mut self,
        work: impl AsyncFnOnce(&mut MultiplexedConnection) -> RedisResult<T>,
    ) -> RedisResult<T> {
        let done = work(self.opened().await?).await;
        let lost = |error: &RedisError| {
            error.is_io_error() || error.is_connection_dropped() || error.is_unrecoverable_error()
        };
        if done.as_ref().is_err_and(lost) {
            self.open = None;
        }
        done
    }
}

impl Connection {
    async fn query<T: FromRedisValue>(&mut self, pipeline: &Pipeline) -> RedisResult<T> {
        match self {
            Self::Single(single) => {
                single.run(async |connection| pipeline.query_async(connection).await).await
            }
            Self::Cluster(connection) => pipeline.query_async(connection).await,
        }
    }

    async fn send(&mut self, command: &Cmd) -> RedisResult<Value> {
        match self {
            Self::Single(single) => {
                single.run(async |connection| command.query_async(connection).await).await
            }
            Self::Cluster(connection) => command.query_async(connection).await,
        }
    }

    async fn memory(&mut self) -> RedisResult<String> {
        let mut info = cmd("INFO");
        info.arg("memory");
        match self {
            Self::Single(single) => {
                single.run(async |connection| info.query_async(connection).await).await
            }
            Self::Cluster(connection) => {
                let node = RoutingInfo::SingleNode(SingleNodeRoutingInfo::RandomPrimary);
                Ok(from_redis_value(connection.route_command(info, node).await?)?)
            }
        }
    }
}

impl RedisClient {
    #[must_use]
    pub const fn is_cluster(&self) -> bool {
        matches!(self.connection, Connection::Cluster(_))
    }

    pub async fn run<T: FromRedisValue>(&mut self, pipeline: &Pipeline) -> RedisResult<T> {
        let mut delay = self.initial_delay;
        loop {
            match self.connection.query(pipeline).await {
                Ok(value) => return Ok(value),
                Err(error) => wait_if_transient(error, delay).await?,
            }
            delay = (delay * 2).min(self.max_delay);
        }
    }

    pub async fn send(&mut self, command: &Cmd) -> RedisResult<Value> {
        self.connection.send(command).await
    }

    pub async fn run_within<T: FromRedisValue>(
        &mut self,
        pipeline: &Pipeline,
        (attempts, description): (u32, &str),
    ) -> RedisResult<T> {
        let connection = &mut self.connection;
        within(attempts, (self.initial_delay, self.max_delay), description, async || {
            connection.query(pipeline).await
        })
        .await
    }

    pub async fn write_within(
        &mut self,
        pipeline: &mut Pipeline,
        attempts: (u32, &str),
    ) -> RedisResult<()> {
        let Some((timeout, retry)) = self.wait.as_ref().map(|wait| (wait.timeout, wait.retry))
        else {
            return self.run_within(pipeline, attempts).await;
        };
        pipeline.cmd("WAIT").arg(1).arg(timeout);
        loop {
            let (replicas,): (i64,) = self.run_within(pipeline, attempts).await?;
            if confirmed(replicas, timeout, retry, self.wait_delay) {
                return Ok(());
            }
            sleep(self.wait_delay).await;
        }
    }

    pub async fn write<T: FromRedisValue>(&mut self, pipeline: &Pipeline) -> RedisResult<T> {
        loop {
            let value = self.run(pipeline).await?;
            if self.replicated().await? {
                return Ok(value);
            }
        }
    }

    async fn replicated(&mut self) -> RedisResult<bool> {
        let Some(Wait { command, timeout, retry }) = &self.wait else { return Ok(true) };
        let replicas = match self.connection.query::<(i64,)>(command).await {
            Ok((replicas,)) => replicas,
            Err(error) => {
                wait_if_transient(error, self.wait_delay).await?;
                return Ok(false);
            }
        };
        if confirmed(replicas, *timeout, *retry, self.wait_delay) {
            return Ok(true);
        }
        sleep(self.wait_delay).await;
        Ok(false)
    }

    #[must_use]
    pub const fn delays(&self) -> (Duration, Duration) {
        (self.initial_delay, self.max_delay)
    }

    pub async fn memory(&mut self) -> RedisResult<String> {
        let mut delay = self.initial_delay;
        loop {
            match self.connection.memory().await {
                Ok(info) => return Ok(info),
                Err(error) => wait_if_transient(error, delay).await?,
            }
            delay = (delay * 2).min(self.max_delay);
        }
    }
}

fn confirmed(replicas: i64, timeout: u64, retry: bool, delay: Duration) -> bool {
    if replicas == 1 {
        return true;
    }
    if retry {
        let delay = delay.as_millis();
        tracing::error!(
            "Failed to update 1 replica(s) in {timeout} millis. Retrying in {delay} millis..."
        );
    } else {
        tracing::warn!("Failed to update 1 replica(s) in {timeout} millis.");
    }
    !retry
}

async fn within<T>(
    attempts: u32,
    (mut delay, longest): (Duration, Duration),
    description: &str,
    mut work: impl AsyncFnMut() -> RedisResult<T>,
) -> RedisResult<T> {
    let mut failure = invalid("retry.max.attempts must be positive");
    for attempt in 1..=attempts {
        match work().await {
            Ok(value) => return Ok(value),
            Err(error) if error.is_io_error() || error.is_connection_dropped() => {
                tracing::warn!(%error, "Connection to Redis failed, will try to reconnect [attempt {attempt} of {attempts}]");
                failure = error;
            }
            Err(error) => {
                tracing::warn!(%error, "{description} failed, will retry");
                failure = error;
            }
        }
        sleep(delay).await;
        delay = (delay * 2).min(longest);
    }
    Err(failure)
}

fn is_transient(error: &RedisError) -> bool {
    let known = |code: &str| TRANSIENT.contains(&code);
    let aborted = || {
        let causes = error.to_owned().into_server_errors();
        causes.is_some_and(|causes| causes.iter().any(|(_, cause)| known(cause.code())))
    };
    error.is_io_error() || error.is_cluster_error() || error.code().is_some_and(known) || aborted()
}

async fn wait_if_transient(error: RedisError, delay: Duration) -> RedisResult<()> {
    if !is_transient(&error) {
        return Err(error);
    }
    tracing::warn!(%error, "Redis is not available, the command is sent again");
    sleep(delay).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::time::Duration;

    use redis::{Pipeline, parse_redis_value};
    use rivule_config::Properties;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufStream};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{RedisSettings, confirmed, is_transient};

    async fn command(socket: &mut BufStream<TcpStream>) -> std::io::Result<Option<String>> {
        let mut line = String::new();
        if socket.read_line(&mut line).await? == 0 {
            return Ok(None);
        }
        let count = line.trim_start_matches('*').trim().parse().unwrap_or(0);
        let mut words = Vec::with_capacity(count);
        for _ in 0..count * 2 {
            line.clear();
            socket.read_line(&mut line).await?;
            words.push(line.trim_end().to_owned());
        }
        let words = words.into_iter().skip(1).step_by(2).collect::<Vec<_>>();
        Ok(Some(words.join(" ")))
    }

    #[tokio::test]
    async fn a_new_connection_after_a_lost_one_is_named_again() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let mut named = Vec::new();
            for connection in 0..2 {
                let (socket, _) = listener.accept().await?;
                let mut socket = BufStream::new(socket);
                while let Some(command) = command(&mut socket).await? {
                    if command.starts_with("CLIENT SETNAME") {
                        named.push(connection);
                    }
                    if command == "PING" && connection == 0 {
                        break;
                    }
                    socket.write_all(b"+OK\r\n").await?;
                    socket.flush().await?;
                    if command == "PING" {
                        return Ok::<_, std::io::Error>(named);
                    }
                }
            }
            Ok(named)
        });
        let options = format!("address={address}\nretry.initial.delay.ms=10");
        let settings: RedisSettings = Properties::parse(&options)?.section("")?;
        let mut client = settings.connect("debezium:offsets").await?;
        let mut ping = Pipeline::new();
        ping.cmd("PING").ignore();
        timeout(Duration::from_secs(5), client.run::<()>(&ping)).await??;
        assert_eq!(server.await??, [0, 1]);
        Ok(())
    }

    #[test]
    fn a_truststore_alone_also_opens_the_empty_keystore_path_like_jedis()
    -> Result<(), Box<dyn StdError>> {
        let settings = |options: &str| -> Result<RedisSettings, Box<dyn StdError>> {
            Ok(Properties::parse(&format!("address=localhost:6379\nssl.enabled=true\n{options}"))?
                .section("")?)
        };
        let plain = settings("")?.certificates()?;
        assert!(plain.root_cert.is_none() && plain.client_tls.is_none());
        let truststore = concat!(env!("CARGO_MANIFEST_DIR"), "/src/testdata/ca.crt");
        let failed = settings(&format!("ssl.truststore.path={truststore}"))?.certificates();
        assert!(failed.is_err_and(|error| error.to_string().contains("cannot read a keystore")));
        Ok(())
    }

    #[test]
    fn exactly_one_replica_confirms_a_write_like_jedis_wait() {
        let delay = Duration::from_secs(1);
        assert!(confirmed(1, 1000, true, delay));
        assert!(!confirmed(0, 1000, true, delay));
        assert!(!confirmed(2, 1000, true, delay));
        assert!(confirmed(2, 1000, false, delay));
        assert!(confirmed(0, 1000, false, delay));
    }

    #[test]
    fn a_server_that_is_not_ready_is_waited_for() {
        let transient = |answer: &str| {
            let answer = parse_redis_value(answer.as_bytes()).and_then(redis::Value::extract_error);
            is_transient(&answer.expect_err("an error"))
        };
        for code in ["LOADING", "OOM", "BUSY", "TRYAGAIN", "CLUSTERDOWN"] {
            assert!(transient(&format!("-{code} some text\r\n")), "{code}");
        }
        for code in ["WRONGTYPE", "READONLY", "NOAUTH", "ERR"] {
            assert!(!transient(&format!("-{code} LOADING text\r\n")), "{code}");
        }
    }
}
