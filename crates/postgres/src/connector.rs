use pg_walstream::Lsn;
use rivule_engine::{Engine, Transaction};
use tokio::time::Instant;
use tokio_postgres::Client;

use super::catalog::{self, Catalog, Shutdown, Usage};
use super::config::{Config, Filters};
use super::error::Error;
use super::offset::{Offset, Saved};
use super::replication::Replication;
use super::slot::{Feedback, Flush, Plan};
use super::timescale::Hypertables;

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
    pub(super) connection: Replication,
    pub(super) reported: Instant,
    pub(super) feedback: Feedback,
}

impl Link {
    pub(super) fn new(connection: Replication, flush: Flush) -> Self {
        Self { connection, reported: Instant::now(), feedback: Feedback::new(flush, Lsn::ZERO) }
    }

    pub async fn report(&mut self, reply: bool) -> Result<(), Error> {
        self.reported = Instant::now();
        let status = self.feedback.status().map(|Lsn(lsn)| lsn);
        Ok(self.connection.report(status, reply).await?)
    }
}

pub struct Positioned<'c> {
    pub(super) offset: Offset,
    pub(super) held: Option<Offset>,
    pub(super) transaction: Transaction,
    pub(super) saved: &'c mut Saved,
    pub(super) link: Link,
    pub(super) isolated: bool,
    pub(super) plan: Plan,
    pub(super) shutdown: Shutdown,
}

impl<'c> Positioned<'c> {
    pub(super) fn new(
        saved: &'c mut Saved,
        link: Link,
        (isolated, plan): (bool, Plan),
        shutdown: Shutdown,
    ) -> Self {
        let mut transaction = Transaction::default();
        transaction.assign(&saved.transaction);
        let offset = saved.offset;
        Self { offset, held: None, transaction, saved, link, isolated, plan, shutdown }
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

    pub(super) async fn replicate(&self, existing: bool) -> Result<Replication, Error> {
        if self.config.drop_slot {
            tracing::warn!(
                "Connector has enabled automated replication slot removal upon restart (slot.drop.on.stop = true). This setting is not recommended for production environments, as a new replication slot will be created after a connector restart, resulting in missed data change events."
            );
        }
        let prepared = catalog::ensure_publication(&self.client, self.config, &self.filters);
        prepared.await.map_err(|error| error.setup(existing))?;
        Replication::connect(self.config).await.map_err(|error| {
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
