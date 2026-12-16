use std::collections::HashMap;
use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::poll_immediate;
use pg_walstream::{CancellationToken, Lsn, PgReplicationConnection, Result as Reply};
use rivule_core::{Change, Operation};
use rivule_engine::Error as EngineError;
use tokio::time::{sleep, timeout};

use super::config::Config;
use super::connector::{Connector, Positioned};
use super::error::Error;
use super::offset::{Offset, Resume};
use super::pgoutput::{Frame, Message, Relation, Tuple};
use super::source::Source;
use super::table::{Row, Table};

type Received = Reply<Bytes>;

const GRACE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Origin {
    name: String,
    lsn: Lsn,
}

struct Progress<'s> {
    stop: &'s CancellationToken,
    tables: HashMap<u32, Table>,
    origin: Origin,
    resume: Resume,
    open: bool,
}

#[derive(Clone, Copy)]
enum RowChange<'a> {
    Insert(Tuple<'a>),
    Update(Option<Tuple<'a>>, Tuple<'a>),
    Delete(Tuple<'a>),
    Truncate,
}

struct Attendance<'r> {
    replication: &'r mut PgReplicationConnection,
    confirmed: Lsn,
    interval: Duration,
    stop: &'r CancellationToken,
}

impl Attendance<'_> {
    async fn during<T>(
        self,
        work: impl Future<Output = Result<T, EngineError>>,
    ) -> Result<T, Error> {
        let mut work = pin!(work);
        let mut stopped = pin!(async {
            self.stop.cancelled().await;
            sleep(GRACE).await;
        });
        loop {
            tokio::select! {
                biased;
                result = &mut work => return Ok(result?),
                () = &mut stopped => return Err(Error::Stopped),
                () = sleep(self.interval) => {
                    let Lsn(lsn) = self.confirmed;
                    self.replication.send_standby_status_update(lsn, lsn, lsn, false).await?;
                }
            }
        }
    }
}

impl Connector<'_, Positioned> {
    pub async fn stream(mut self, stop: &CancellationToken) -> Result<(), Error> {
        match self.run(stop).await {
            Err(Error::Stopped) => {
                tracing::warn!(
                    "the sink did not finish, its last batch is sent again after a restart"
                );
                Ok(())
            }
            result => result,
        }
    }

    const fn attend<'r>(
        config: &Config,
        replication: &'r mut PgReplicationConnection,
        saved: &Offset,
        stop: &'r CancellationToken,
    ) -> Attendance<'r> {
        let interval = Duration::from_millis(config.status_interval);
        Attendance { replication, confirmed: saved.processed, interval, stop }
    }

    async fn run(&mut self, stop: &CancellationToken) -> Result<(), Error> {
        let start = self.state.offset.processed.0;
        let options =
            [("proto_version", "1"), ("publication_names", self.config.publication.as_str())];
        self.replication.start_replication_async(&self.config.slot, start, &options).await?;
        let mut progress = Progress {
            stop,
            tables: HashMap::new(),
            origin: Origin::default(),
            resume: Resume::Live,
            open: false,
        };
        loop {
            let Some(received) = self.receive(stop).await? else {
                self.checkpoint(stop, true).await?;
                continue;
            };
            let bytes = match received {
                Ok(bytes) => bytes,
                Err(error) if error.is_cancelled() => break,
                Err(error) => return Err(error.into()),
            };
            match Frame::try_from(&*bytes)? {
                Frame::Wal { lsn, message } => self.apply(&mut progress, lsn, message).await?,
                Frame::Keepalive { end, reply } => {
                    if !progress.open {
                        self.state.offset.catch_up(end);
                    }
                    self.checkpoint(stop, reply).await?;
                    if self.client.is_closed() {
                        return Err(Error::Disconnected);
                    }
                }
            }
        }
        self.checkpoint(stop, true).await
    }

    async fn receive(&mut self, stop: &CancellationToken) -> Result<Option<Received>, Error> {
        if let Some(received) = poll_immediate(self.replication.get_copy_data_async(stop)).await {
            return Ok(Some(received));
        }
        let Self { config, replication, engine, state, .. } = self;
        Self::attend(config, replication, &state.saved, stop).during(engine.flush()).await?;
        let next = self.replication.get_copy_data_async(stop);
        if self.state.saved == self.state.offset {
            return Ok(Some(next.await));
        }
        Ok(timeout(self.engine.until_due(), next).await.ok())
    }

    async fn apply(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        message: Message<'_>,
    ) -> Result<(), Error> {
        match message {
            Message::Begin { commit, micros, xid } => {
                progress.open = true;
                progress.origin.name.clear();
                progress.resume = self.state.offset.begin(commit, xid, micros);
                Ok(())
            }
            Message::Commit if progress.resume == Resume::Transaction => {
                progress.open = false;
                Ok(())
            }
            Message::Commit => {
                progress.open = false;
                self.state.offset.commit(lsn);
                self.checkpoint(progress.stop, false).await
            }
            Message::Origin { lsn, name } => {
                progress.origin.name.clear();
                progress.origin.name.push_str(name);
                progress.origin.lsn = lsn;
                Ok(())
            }
            Message::Relation(relation) => self.define(progress, &relation).await,
            Message::Insert { relation, new } => {
                self.change(progress, lsn, relation, RowChange::Insert(new)).await
            }
            Message::Update { relation, old, new } => {
                self.change(progress, lsn, relation, RowChange::Update(old, new)).await
            }
            Message::Delete { relation, old } => {
                self.change(progress, lsn, relation, RowChange::Delete(old)).await
            }
            Message::Truncate(relations) if !self.config.skips(Operation::Truncate) => {
                for relation in relations.ids() {
                    self.change(progress, lsn, relation, RowChange::Truncate).await?;
                }
                Ok(())
            }
            Message::Truncate(_) | Message::Other => Ok(()),
        }
    }

    async fn define(
        &mut self,
        progress: &mut Progress<'_>,
        relation: &Relation<'_>,
    ) -> Result<(), Error> {
        if self.filters.table(relation.schema, relation.name) {
            let table = self.catalog().relation(relation).await?;
            progress.tables.insert(relation.id, table);
        } else {
            progress.tables.remove(&relation.id);
        }
        Ok(())
    }

    async fn change(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        relation: u32,
        change: RowChange<'_>,
    ) -> Result<(), Error> {
        let Some(table) = progress.tables.get(&relation) else { return Ok(()) };
        if !progress.resume.accepts(lsn) {
            return Ok(());
        }
        self.state.offset.advance(lsn);
        let config = self.config;
        let row = |tuple, old| Row { table, config, tuple, old };
        let (operation, change) = match change {
            RowChange::Insert(new) => (Operation::Create, Change::Create(row(new, None))),
            RowChange::Update(old, new) => {
                (Operation::Update, Change::Update(old.map(|old| row(old, None)), row(new, old)))
            }
            RowChange::Delete(old) => (Operation::Delete, Change::Delete(row(old, None))),
            RowChange::Truncate => (Operation::Truncate, Change::Truncate),
        };
        if config.skips(operation) {
            return Ok(());
        }
        let source = Source::new(config, table, &self.state.offset)
            .with_origin(&progress.origin.name, progress.origin.lsn);
        let Self { replication, engine, state, .. } = self;
        let emitted = engine.emit(&table.channel, change, source);
        let attendance = Self::attend(config, replication, &state.saved, progress.stop);
        if attendance.during(emitted).await? {
            self.checkpoint(progress.stop, false).await?;
        }
        Ok(())
    }

    async fn checkpoint(&mut self, stop: &CancellationToken, force: bool) -> Result<(), Error> {
        if !force && !self.engine.until_due().is_zero() {
            return Ok(());
        }
        let Self { config, replication, engine, state, .. } = self;
        let committed = engine.commit(&state.offset);
        Self::attend(config, replication, &state.saved, stop).during(committed).await?;
        state.saved = state.offset;
        let Lsn(lsn) = state.saved.processed;
        Ok(replication.send_standby_status_update(lsn, lsn, lsn, false).await?)
    }
}
