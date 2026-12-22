use pg_walstream::{Lsn, PgReplicationConnection};
use rivule_engine::{Engine, Transaction};
use tokio::time::Instant;
use tokio_postgres::Client;

use super::catalog::{self, Catalog};
use super::config::{Config, Filters, SESSION_OPTIONS};
use super::error::Error;
use super::offset::{Offset, Saved};

pub struct Connector<'c, S> {
    pub(super) config: &'c Config,
    pub(super) filters: Filters<'c>,
    pub(super) client: Client,
    pub(super) engine: &'c mut Engine,
    pub(super) state: S,
}

pub struct Connected(pub(super) ());

pub struct Link {
    pub(super) connection: PgReplicationConnection,
    pub(super) reported: Instant,
}

impl Link {
    pub async fn report(&mut self, Lsn(lsn): Lsn) -> Result<(), Error> {
        self.reported = Instant::now();
        Ok(self.connection.send_standby_status_update(lsn, lsn, lsn, false).await?)
    }
}

pub struct Positioned<'c> {
    pub(super) offset: Offset,
    pub(super) transaction: Transaction,
    pub(super) saved: &'c mut Saved,
    pub(super) link: Link,
    pub(super) isolated: bool,
}

impl<'c> Positioned<'c> {
    pub(super) fn new(saved: &'c mut Saved, link: Link, isolated: bool) -> Self {
        let mut transaction = Transaction::default();
        transaction.assign(&saved.transaction);
        Self { offset: saved.offset, transaction, saved, link, isolated }
    }
}

impl<'c> Connector<'c, Connected> {
    pub async fn connect(config: &'c Config, engine: &'c mut Engine) -> Result<Self, Error> {
        let filters = config.filters()?;
        let client = catalog::connect(config).await?;
        Ok(Self { config, filters, client, engine, state: Connected(()) })
    }

    pub(super) async fn replicate(&self) -> Result<PgReplicationConnection, Error> {
        let prepared = catalog::ensure_publication(&self.client, self.config, &self.filters);
        prepared.await.map_err(Error::setup)?;
        Ok(PgReplicationConnection::connect_async(&conninfo(self.config)).await?)
    }
}

impl<S> Connector<'_, S> {
    pub(super) const fn catalog(&mut self) -> Catalog<'_> {
        Catalog {
            client: &self.client,
            config: self.config,
            filters: &self.filters,
            engine: self.engine,
        }
    }
}

fn conninfo(config: &Config) -> String {
    let quote = |value: &str| value.replace('\'', "''");
    let files = [
        ("sslrootcert", &config.root_certificate),
        ("sslcert", &config.certificate),
        ("sslkey", &config.private_key),
    ];
    let files = files.into_iter().filter_map(|(name, path)| Some((name, path.as_deref()?)));
    let start = format!(
        "host='{}' port={} user='{}' password='{}' dbname='{}' sslmode={} \
         replication=database options='{SESSION_OPTIONS}'",
        quote(&config.host),
        config.port,
        quote(&config.user),
        quote(&config.password),
        quote(&config.database),
        config.tls.name(),
    );
    files.fold(start, |text, (name, path)| format!("{text} {name}='{}'", quote(path)))
}
