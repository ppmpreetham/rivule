use pg_walstream::{Lsn, PgReplicationConnection};
use rivule_engine::{Engine, Transaction};
use tokio::time::Instant;
use tokio_postgres::Client;

use super::catalog::{self, Catalog, STREAMING, Shutdown, Usage};
use super::config::{Config, Filters, SESSION_OPTIONS};
use super::error::Error;
use super::offset::{Offset, Saved};
use super::slot::{Feedback, Flush, Start};
use super::timescale::Hypertables;
use super::tls::Files;

pub struct Connector<'c, S> {
    pub(super) config: &'c Config,
    pub(super) filters: Filters<'c>,
    pub(super) client: Client,
    pub(super) engine: &'c mut Engine,
    pub(super) hypertables: Box<[Hypertables<'c>]>,
    pub(super) state: S,
}

pub struct Connected(pub(super) Shutdown);

pub struct Link {
    pub(super) connection: PgReplicationConnection,
    pub(super) reported: Instant,
    pub(super) feedback: Feedback,
}

impl Link {
    pub(super) fn new(connection: PgReplicationConnection, flush: Flush, start: Lsn) -> Self {
        Self { connection, reported: Instant::now(), feedback: Feedback::new(flush, start) }
    }

    pub async fn report(&mut self) -> Result<(), Error> {
        self.reported = Instant::now();
        let [received, flushed, applied] = self.feedback.status().map(|Lsn(lsn)| lsn);
        Ok(self.connection.send_standby_status_update(received, flushed, applied, false).await?)
    }
}

pub struct Positioned<'c> {
    pub(super) offset: Offset,
    pub(super) held: Option<Offset>,
    pub(super) transaction: Transaction,
    pub(super) saved: &'c mut Saved,
    pub(super) link: Link,
    pub(super) isolated: bool,
    pub(super) start: Start,
    pub(super) shutdown: Shutdown,
}

impl<'c> Positioned<'c> {
    pub(super) fn new(
        saved: &'c mut Saved,
        link: Link,
        (isolated, start): (bool, Start),
        shutdown: Shutdown,
    ) -> Self {
        let mut transaction = Transaction::default();
        transaction.assign(&saved.transaction);
        let offset = saved.offset;
        Self { offset, held: None, transaction, saved, link, isolated, start, shutdown }
    }
}

impl<'c> Connector<'c, Connected> {
    pub async fn connect(config: &'c Config, engine: &'c mut Engine) -> Result<Self, Error> {
        let filters = config.filters()?;
        let (client, shutdown) = catalog::connect(config, Usage::General).await?;
        let mut hypertables = Vec::with_capacity(config.timescale.len());
        for settings in &config.timescale {
            hypertables.push(Hypertables::open(settings).await?);
        }
        let hypertables = hypertables.into();
        Ok(Self { config, filters, client, engine, hypertables, state: Connected(shutdown) })
    }

    pub(super) async fn replicate(&self, existing: bool) -> Result<PgReplicationConnection, Error> {
        if self.config.drop_slot {
            tracing::warn!(
                "Connector has enabled automated replication slot removal upon restart (slot.drop.on.stop = true). This setting is not recommended for production environments, as a new replication slot will be created after a connector restart, resulting in missed data change events."
            );
        }
        let prepared = catalog::ensure_publication(&self.client, self.config, &self.filters);
        prepared.await.map_err(|error| error.setup(existing))?;
        let files = self.config.tls.load().files()?;
        let connection =
            PgReplicationConnection::connect_async(&conninfo(self.config, &files)).await;
        files.close();
        connection.map_err(|error| {
            let error = Error::from(error);
            if existing { error } else { error.slot_failed() }
        })
    }
}

impl<'c, S> Connector<'c, S> {
    pub(super) fn catalog(&mut self) -> Catalog<'_, 'c> {
        Catalog::new(&self.client, self.config, &self.filters, self.engine, &mut self.hypertables)
    }
}

fn conninfo(config: &Config, files: &Files) -> String {
    let quote = |value: &str| value.replace('\'', "''");
    let start = format!(
        "host='{}' port={} user='{}' password='{}' dbname='{}' sslmode={} \
         replication=database application_name='{STREAMING}' options='{}'",
        quote(&config.host),
        config.port,
        quote(&config.user),
        quote(&config.password),
        quote(&config.database),
        files.mode,
        SESSION_OPTIONS.as_str(),
    );
    let start = if files.direct { start + " sslnegotiation=direct" } else { start };
    files.paths().fold(start, |text, (name, path)| {
        format!("{text} {name}='{}'", quote(&path.to_string_lossy()))
    })
}
