use std::borrow::Cow;

use chrono::NaiveDateTime;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{
    AssertSqlSafe, Column, ColumnIndex, ConnectOptions, Database, Decode, Encode, Executor,
    IntoArguments, Row as _, Type,
};
use tiberius::{AuthMethod, Client as SqlServerClient, Config as SqlServerConfig};
use tokio::net::TcpStream;
use tokio_postgres::Client;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use super::{Error, connect, postgres, unsupported};

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error(transparent)]
    SqlServer(#[from] tiberius::error::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[cfg(feature = "oracle")]
    #[error(transparent)]
    Oracle(#[from] oracle::Error),
}

pub enum Target {
    Postgres(tokio_postgres::Config),
    MySql(MySqlConnectOptions),
    Sqlite(SqliteConnectOptions),
    SqlServer {
        url: Box<str>,
        user: Option<Box<str>>,
        password: Box<str>,
    },
    #[cfg(feature = "oracle")]
    Oracle {
        address: Box<str>,
        user: Box<str>,
        password: Box<str>,
    },
}

pub enum Driver {
    Postgres(Client),
    MySql(Box<MySqlConnection>),
    Sqlite(Box<SqliteConnection>),
    SqlServer(Box<SqlServerClient<Compat<TcpStream>>>),
    #[cfg(feature = "oracle")]
    Oracle(Box<oracle::Connection>),
}

pub struct Insert<'a> {
    pub id: &'a str,
    pub key: &'a str,
    pub value: &'a str,
    pub at: NaiveDateTime,
    pub sequence: i32,
}

fn mysql(rest: &str, user: Option<&str>, password: Option<&str>) -> Result<Target, Error> {
    let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (hosts, database) = address.split_once('/').unwrap_or((address, ""));
    let host = hosts.split(',').next().unwrap_or_default();
    let (host, port) = match host.rsplit_once(':') {
        Some((host, port)) => {
            (host, port.parse().map_err(|_| Error::Url("the MySQL port is not a number".into()))?)
        }
        None => (host, 3306),
    };
    let mut options = MySqlConnectOptions::new()
        .host(if host.is_empty() { "localhost" } else { host })
        .port(port);
    if !database.is_empty() {
        options = options.database(database);
    }
    let mut user = user.map(Cow::Borrowed);
    let mut password = password.map(Cow::Borrowed);
    for (name, value) in form_urlencoded::parse(query.as_bytes()) {
        match &*name {
            "user" => user = user.or(Some(value)),
            "password" => password = password.or(Some(value)),
            _ => tracing::warn!(option = %name, "this JDBC URL option is not used"),
        }
    }
    if let Some(user) = user {
        options = options.username(&user);
    }
    if let Some(password) = password {
        options = options.password(&password);
    }
    Ok(Target::MySql(options))
}

impl Target {
    pub fn parse(url: &str, user: Option<&str>, password: Option<&str>) -> Result<Self, Error> {
        if url.starts_with("jdbc:postgresql:") {
            return Ok(Self::Postgres(postgres(url, user, password)?));
        }
        if let Some(rest) =
            url.strip_prefix("jdbc:mysql://").or_else(|| url.strip_prefix("jdbc:mariadb://"))
        {
            return mysql(rest, user, password);
        }
        if let Some(path) = url.strip_prefix("jdbc:sqlite:") {
            let path = path.split('?').next().unwrap_or_default();
            let options = SqliteConnectOptions::new().filename(path).create_if_missing(true);
            return Ok(Self::Sqlite(options));
        }
        if url.starts_with("jdbc:sqlserver://") {
            SqlServerConfig::from_jdbc_string(url)
                .map_err(|_| Error::Url("the SQL Server URL cannot be read".into()))?;
            return Ok(Self::SqlServer {
                url: url.into(),
                user: user.map(Into::into),
                password: password.unwrap_or_default().into(),
            });
        }
        #[cfg(feature = "oracle")]
        if let Some(rest) = url.strip_prefix("jdbc:oracle:thin:@") {
            let address = match rest.trim_start_matches("//").split(':').collect::<Vec<_>>()[..] {
                [host, port, sid] if !sid.contains('/') && !rest.starts_with("//") => format!(
                    "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={host})(PORT={port}))(CONNECT_DATA=(SID={sid})))"
                ),
                _ => rest.into(),
            };
            let (user, password) = (user.unwrap_or_default(), password.unwrap_or_default());
            return Ok(Self::Oracle {
                address: address.into(),
                user: user.into(),
                password: password.into(),
            });
        }
        Err(unsupported(url))
    }

    pub async fn connect(&self) -> Result<Driver, Failure> {
        Ok(match self {
            Self::Postgres(config) => Driver::Postgres(connect(config).await?),
            Self::MySql(options) => Driver::MySql(Box::new(options.connect().await?)),
            Self::Sqlite(options) => Driver::Sqlite(Box::new(options.connect().await?)),
            Self::SqlServer { url, user, password } => {
                let mut config = SqlServerConfig::from_jdbc_string(url)?;
                if let Some(user) = user {
                    config.authentication(AuthMethod::sql_server(user, password));
                }
                let stream = TcpStream::connect(config.get_addr()).await?;
                stream.set_nodelay(true)?;
                Driver::SqlServer(Box::new(
                    Box::pin(SqlServerClient::connect(config, stream.compat_write())).await?,
                ))
            }
            #[cfg(feature = "oracle")]
            Self::Oracle { address, user, password } => {
                Driver::Oracle(Box::new(tokio::task::block_in_place(|| {
                    oracle::Connection::connect(user, password, address)
                })?))
            }
        })
    }
}

impl Driver {
    pub async fn exists(&mut self, table: &str) -> Result<bool, Failure> {
        Ok(match self {
            Self::Postgres(client) => {
                let query = "SELECT 1 FROM pg_catalog.pg_class WHERE relname = $1 \
                    AND relkind IN ('r', 'p', 'v', 'm', 'f') LIMIT 1";
                client.query_opt(query, &[&table]).await?.is_some()
            }
            Self::MySql(connection) => found(&mut **connection, MYSQL_TABLE, table).await?,
            Self::Sqlite(connection) => found(&mut **connection, SQLITE_TABLE, table).await?,
            Self::SqlServer(client) => {
                let query = "SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = @P1";
                client.query(query, &[&table]).await?.into_row().await?.is_some()
            }
            #[cfg(feature = "oracle")]
            Self::Oracle(connection) => tokio::task::block_in_place(|| {
                let query = "SELECT 1 FROM ALL_OBJECTS WHERE OBJECT_NAME = :1 \
                    AND OBJECT_TYPE IN ('TABLE', 'VIEW')";
                Ok::<_, Failure>(connection.query(query, &[&table])?.next().is_some())
            })?,
        })
    }

    pub async fn run(&mut self, statement: &str) -> Result<(), Failure> {
        match self {
            Self::Postgres(client) => client.batch_execute(statement).await?,
            Self::MySql(connection) => ran(&mut **connection, statement).await?,
            Self::Sqlite(connection) => ran(&mut **connection, statement).await?,
            Self::SqlServer(client) => {
                client.simple_query(statement).await?.into_results().await.map(drop)?;
            }
            #[cfg(feature = "oracle")]
            Self::Oracle(connection) => {
                tokio::task::block_in_place(|| connection.execute(statement, &[]).map(drop))?;
            }
        }
        Ok(())
    }

    pub async fn begin(&mut self) -> Result<(), Failure> {
        match self {
            Self::SqlServer(_) => self.run("BEGIN TRANSACTION").await,
            #[cfg(feature = "oracle")]
            Self::Oracle(_) => Ok(()),
            _ => self.run("BEGIN").await,
        }
    }

    pub async fn commit(&mut self) -> Result<(), Failure> {
        match self {
            Self::SqlServer(_) => self.run("COMMIT TRANSACTION").await,
            #[cfg(feature = "oracle")]
            Self::Oracle(connection) => Ok(tokio::task::block_in_place(|| connection.commit())?),
            _ => self.run("COMMIT").await,
        }
    }

    pub async fn rows(
        &mut self,
        query: &str,
    ) -> Result<Vec<(Option<String>, Option<String>)>, Failure> {
        Ok(match self {
            Self::Postgres(client) => client
                .query(query, &[])
                .await?
                .iter()
                .map(|row| Ok((row.try_get(KEY)?, row.try_get(VALUE)?)))
                .collect::<Result<_, tokio_postgres::Error>>()?,
            Self::MySql(connection) => listed(&mut **connection, query).await?,
            Self::Sqlite(connection) => listed(&mut **connection, query).await?,
            Self::SqlServer(client) => client
                .simple_query(query)
                .await?
                .into_first_result()
                .await?
                .iter()
                .map(|row| {
                    let get = |name| {
                        let at = named(row.columns().iter().map(tiberius::Column::name), name);
                        at.map_or(Ok(None), |at| {
                            row.try_get::<&str, _>(at).map(|text| text.map(Into::into))
                        })
                    };
                    Ok((get(KEY)?, get(VALUE)?))
                })
                .collect::<Result<_, tiberius::error::Error>>()?,
            #[cfg(feature = "oracle")]
            Self::Oracle(connection) => tokio::task::block_in_place(|| {
                connection
                    .query(query, &[])?
                    .map(|row| {
                        let row = row?;
                        let at = |name: &str| {
                            row.column_info()
                                .iter()
                                .position(|column| column.name().eq_ignore_ascii_case(name))
                        };
                        let get =
                            |name| at(name).map_or(Ok(None), |at| row.get::<_, Option<String>>(at));
                        Ok((get(KEY)?, get(VALUE)?))
                    })
                    .collect::<Result<Vec<_>, oracle::Error>>()
            })?,
        })
    }

    pub async fn insert(&mut self, statement: &str, insert: &Insert<'_>) -> Result<(), Failure> {
        let Insert { id, key, value, at, sequence } = *insert;
        match self {
            Self::Postgres(client) => {
                client.execute(statement, &[&id, &key, &value, &at, &sequence]).await.map(drop)?;
            }
            Self::MySql(connection) => inserted(&mut **connection, statement, insert).await?,
            Self::Sqlite(connection) => inserted(&mut **connection, statement, insert).await?,
            Self::SqlServer(client) => {
                client.execute(statement, &[&id, &key, &value, &at, &sequence]).await.map(drop)?;
            }
            #[cfg(feature = "oracle")]
            Self::Oracle(connection) => tokio::task::block_in_place(|| {
                connection.execute(statement, &[&id, &key, &value, &at, &sequence]).map(drop)
            })?,
        }
        Ok(())
    }
}

impl Target {
    pub const fn placeholder(&self) -> Option<&'static str> {
        match self {
            Self::Postgres(_) => Some("$"),
            Self::SqlServer { .. } => Some("@P"),
            #[cfg(feature = "oracle")]
            Self::Oracle { .. } => Some(":"),
            Self::MySql(_) | Self::Sqlite(_) => None,
        }
    }
}

const MYSQL_TABLE: &str = "SELECT 1 FROM information_schema.tables \
    WHERE table_schema = DATABASE() AND table_name = ? LIMIT 1";
const SQLITE_TABLE: &str =
    "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?";
const KEY: &str = "offset_key";
const VALUE: &str = "offset_val";

type Pairs = Vec<(Option<String>, Option<String>)>;

fn named(columns: impl Iterator<Item = impl AsRef<str>>, name: &str) -> Option<usize> {
    columns.into_iter().position(|column| column.as_ref().eq_ignore_ascii_case(name))
}

async fn found<'c, E: Executor<'c>>(
    executor: E,
    query: &'static str,
    table: &str,
) -> Result<bool, sqlx::Error>
where
    for<'q> &'q str: Encode<'q, E::Database> + Type<E::Database>,
    <E::Database as Database>::Arguments: IntoArguments<E::Database>,
{
    Ok(sqlx::query(query).bind(table).fetch_optional(executor).await?.is_some())
}

async fn ran<'c, E: Executor<'c>>(executor: E, statement: &str) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(statement)).execute(executor).await.map(drop)
}

async fn listed<'c, E: Executor<'c>>(executor: E, query: &str) -> Result<Pairs, sqlx::Error>
where
    String: for<'r> Decode<'r, E::Database> + Type<E::Database>,
    usize: ColumnIndex<<E::Database as Database>::Row>,
    <E::Database as Database>::Arguments: IntoArguments<E::Database>,
{
    let rows = sqlx::query(AssertSqlSafe(query)).fetch_all(executor).await?;
    rows.iter()
        .map(|row| {
            let get = |name| {
                let at = named(row.columns().iter().map(Column::name), name);
                at.map_or(Ok(None), |at| row.try_get::<Option<String>, _>(at))
            };
            Ok((get(KEY)?, get(VALUE)?))
        })
        .collect()
}

async fn inserted<'c, E: Executor<'c>>(
    executor: E,
    statement: &str,
    insert: &Insert<'_>,
) -> Result<(), sqlx::Error>
where
    for<'q> &'q str: Encode<'q, E::Database> + Type<E::Database>,
    NaiveDateTime: for<'q> Encode<'q, E::Database> + Type<E::Database>,
    i32: for<'q> Encode<'q, E::Database> + Type<E::Database>,
    <E::Database as Database>::Arguments: IntoArguments<E::Database>,
{
    let Insert { id, key, value, at, sequence } = *insert;
    let query = sqlx::query(AssertSqlSafe(statement))
        .bind(id)
        .bind(key)
        .bind(value)
        .bind(at)
        .bind(sequence);
    query.execute(executor).await.map(drop)
}
