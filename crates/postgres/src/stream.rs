use std::collections::HashMap;
use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::future::poll_immediate;
use pg_walstream::{CancellationToken, Lsn, PgReplicationConnection, Result as Reply};
use rivule_core::{Change, Operation};
use rivule_engine::Notice;
use tokio::time::{sleep, timeout};
use tokio_postgres::error::SqlState;

use super::catalog::has_messages;
use super::config::Config;
use super::connector::{Connector, Positioned};
use super::error::Error;
use super::message::{Body, Logical, Prefix, define};
use super::offset::{Offset, Resume};
use super::pgoutput::{Frame, Message, Relation, Tuple};
use super::source::Source;
use super::table::{Row, Table};

type Received = Reply<Bytes>;

const GRACE: Duration = Duration::from_secs(5);
const FATAL: [SqlState; 3] =
    [SqlState::ADMIN_SHUTDOWN, SqlState::CANNOT_CONNECT_NOW, SqlState::UNDEFINED_TABLE];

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
    messages: Option<Notice>,
}

#[derive(Clone, Copy)]
enum RowChange<'a> {
    Insert(Tuple<'a>),
    Update(Option<Tuple<'a>>, Tuple<'a>),
    Delete(Tuple<'a>),
    Truncate,
}

async fn expired(stop: &CancellationToken) {
    stop.cancelled().await;
    sleep(GRACE).await;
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
        work: impl Future<Output = Result<T, impl Into<Error>>>,
    ) -> Result<T, Error> {
        let mut work = pin!(work);
        let mut stopped = pin!(expired(self.stop));
        let mut lost = None;
        loop {
            tokio::select! {
                biased;
                result = &mut work => {
                    let done = result.map_err(Into::into)?;
                    return lost.map_or(Ok(done), Err);
                }
                () = &mut stopped => return Err(Error::Stopped),
                () = sleep(self.interval), if lost.is_none() => {
                    let Lsn(lsn) = self.confirmed;
                    let sent = self.replication.send_standby_status_update(lsn, lsn, lsn, false);
                    lost = sent.await.err().map(Error::from);
                }
            }
        }
    }
}

impl Connector<'_, Positioned> {
    pub async fn stream(
        mut self,
        stop: &CancellationToken,
        last: &mut Option<Offset>,
    ) -> Result<(), Error> {
        *last = Some(self.state.offset);
        let result = self.run(stop).await;
        let Self { engine, client, state: Positioned { offset, replication, .. }, .. } = self;
        drop((client, replication));
        let result = match result {
            Err(error) if error.is_retriable() => {
                tokio::select! {
                    flushed = engine.flush() => {
                        flushed?;
                        *last = Some(offset);
                        Err(error)
                    }
                    () = expired(stop) => Err(Error::Stopped),
                }
            }
            result => result,
        };
        if let Err(Error::Stopped) = result {
            tracing::warn!("the sink did not finish, its last batch is sent again after a restart");
            return Ok(());
        }
        result
    }

    const fn attend<'r>(
        config: &Config,
        state: &'r mut Positioned,
        stop: &'r CancellationToken,
    ) -> Attendance<'r> {
        let interval = Duration::from_millis(config.status_interval);
        let Positioned { replication, saved, .. } = state;
        Attendance { replication, confirmed: saved.processed, interval, stop }
    }

    async fn begin(&mut self) -> Result<(), Error> {
        self.engine.commit(&self.state.offset).await?;
        let options = [
            ("proto_version", "1"),
            ("publication_names", self.config.publication.as_str()),
            ("messages", "true"),
        ];
        let options = &options[..if has_messages(&self.client).await? { 3 } else { 2 }];
        let limit = self.config.query_timeout.min(i32::MAX.cast_unsigned());
        self.client.batch_execute(&format!("SET statement_timeout = {limit}")).await?;
        let Positioned { replication, offset, .. } = &mut self.state;
        replication.start_replication_async(&self.config.slot, offset.processed.0, options).await?;
        self.engine.restart();
        Ok(())
    }

    async fn run(&mut self, stop: &CancellationToken) -> Result<(), Error> {
        tokio::select! {
            begun = self.begin() => begun?,
            () = stop.cancelled() => {
                let saved = timeout(GRACE, self.engine.commit(&self.state.offset)).await;
                return Ok(saved.unwrap_or(Ok(()))?);
            }
        }
        let mut progress = Progress {
            stop,
            tables: HashMap::new(),
            origin: Origin::default(),
            resume: Resume::Live,
            open: false,
            messages: None,
        };
        loop {
            self.beat(stop).await?;
            if stop.is_cancelled() {
                break;
            }
            let Some(received) = self.receive(stop).await? else {
                self.checkpoint(stop, false).await?;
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
        let next = self.state.replication.get_copy_data_async(stop);
        if let Some(received) = poll_immediate(next).await {
            return Ok(Some(received));
        }
        let Self { config, engine, state, .. } = self;
        Self::attend(config, state, stop).during(engine.flush()).await?;
        let due = (state.saved != state.offset).then(|| engine.until_due());
        let due = due.into_iter().chain(engine.until_beat()).min();
        let next = state.replication.get_copy_data_async(stop);
        match due {
            Some(due) => Ok(timeout(due, next).await.ok()),
            None => Ok(Some(next.await)),
        }
    }

    async fn beat(&mut self, stop: &CancellationToken) -> Result<(), Error> {
        if self.engine.until_beat().is_none_or(|due| !due.is_zero()) {
            return Ok(());
        }
        let Self { config, client, engine, state, .. } = self;
        Self::attend(config, state, stop).during(engine.beat()).await?;
        let Some(query) = &config.heartbeat_query else { return Ok(()) };
        let result = tokio::select! {
            result = Self::attend(config, state, stop).during(client.batch_execute(query)) => result,
            () = stop.cancelled() => return Ok(()),
        };
        engine.rest();
        match result {
            Err(Error::Query(error)) if !error.code().is_some_and(|code| FATAL.contains(code)) => {
                let cause: &dyn std::error::Error = &error;
                tracing::error!(error = cause, "the heartbeat query failed");
                Ok(())
            }
            result => result,
        }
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
            Message::Logical(message) => self.notify(progress, lsn, message).await,
            Message::Truncate(_) | Message::Other => Ok(()),
        }
    }

    async fn notify(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        message: Logical<'_>,
    ) -> Result<(), Error> {
        let offset = &mut self.state.offset;
        let is_new = if message.transactional {
            progress.resume.accepts(lsn)
        } else {
            lsn >= offset.processed
        };
        if !is_new {
            return Ok(());
        }
        if message.transactional {
            offset.advance(lsn);
        } else {
            offset.pass(lsn);
        }
        if !self.filters.message(message.prefix) {
            return Ok(());
        }
        let notice = match &mut progress.messages {
            Some(notice) => notice,
            none => none.insert(define(self.engine, self.config).await?),
        };
        let Self { config, engine, state, .. } = self;
        let source = Source::new(config, ("", ""), &state.offset)
            .with_origin(&progress.origin.name, progress.origin.lsn);
        let xid = source.xid.filter(|_| message.transactional);
        let (source, binary) = (Source { xid, ..source }, config.binary);
        let body = Body { message, source, binary, ts_ms: Utc::now().timestamp_millis() };
        let key = Prefix(message.prefix);
        let sent = engine.notify(notice, &key, &body);
        if Self::attend(config, state, progress.stop).during(sent).await? {
            self.checkpoint(progress.stop, false).await?;
        }
        Ok(())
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
        let source = Source::new(config, table.names(), &self.state.offset)
            .with_origin(&progress.origin.name, progress.origin.lsn);
        let Self { engine, state, .. } = self;
        let emitted = engine.emit(&table.channel, change, source);
        if Self::attend(config, state, progress.stop).during(emitted).await? {
            self.checkpoint(progress.stop, false).await?;
        }
        Ok(())
    }

    async fn checkpoint(&mut self, stop: &CancellationToken, force: bool) -> Result<(), Error> {
        if !force && !self.engine.until_due().is_zero() {
            return Ok(());
        }
        let Self { config, engine, state, .. } = self;
        let offset = state.offset;
        Self::attend(config, state, stop).during(engine.commit(&offset)).await?;
        state.saved = offset;
        let Lsn(lsn) = offset.processed;
        Ok(state.replication.send_standby_status_update(lsn, lsn, lsn, false).await?)
    }
}
