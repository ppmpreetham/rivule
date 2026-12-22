use std::collections::HashMap;
use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::future::poll_immediate;
use pg_walstream::{CancellationToken, Lsn, Result as Reply};
use rivule_core::{Change, Operation};
use rivule_engine::{Channel, Collection, Transaction};
use rivule_signal::{Inbox, Signal};
use tokio::time::{sleep, sleep_until, timeout};
use tokio_postgres::error::SqlState;

use super::catalog::has_messages;
use super::config::Config;
use super::connector::{Connector, Link, Positioned};
use super::error::Error;
use super::incremental::{Incremental, signal};
use super::message::{Body, Logical, Prefix, define};
use super::offset::{Mark, Offset, Resume};
use super::pgoutput::{Frame, Message, Relation, Tuple};
use super::source::Source;
use super::table::{Row, Table};

type Received = Reply<Bytes>;

const GRACE: Duration = Duration::from_secs(5);
const MESSAGE_ID: &str =
    "io.debezium.connector.postgresql.LogicalDecodingMessageMonitor$LogicalDecodingMessageId";
const FATAL: [SqlState; 3] =
    [SqlState::ADMIN_SHUTDOWN, SqlState::CANNOT_CONNECT_NOW, SqlState::UNDEFINED_TABLE];

#[derive(Default)]
pub struct Origin {
    name: String,
    lsn: Lsn,
}

impl Origin {
    pub const fn mark<'a>(&'a self, source: Source<'a>) -> Source<'a> {
        source.with_origin(self.name.as_str(), self.lsn)
    }
}

pub struct Progress<'s> {
    pub stop: &'s CancellationToken,
    pub origin: Origin,
    pub incremental: Incremental,
    inbox: Inbox<'s>,
    tables: HashMap<u32, Table>,
    resume: Resume,
    open: bool,
    messages: Option<Channel>,
}

#[derive(Clone, Copy)]
pub enum RowChange<'a> {
    Insert(Tuple<'a>),
    Update(Option<Tuple<'a>>, Tuple<'a>),
    Delete(Tuple<'a>),
    Truncate,
}

async fn expired(stop: &CancellationToken) {
    stop.cancelled().await;
    sleep(GRACE).await;
}

pub struct Attendance<'r> {
    link: &'r mut Link,
    confirmed: Lsn,
    interval: Duration,
    stop: &'r CancellationToken,
}

impl<'r> Attendance<'r> {
    pub const fn new(
        config: &Config,
        link: &'r mut Link,
        confirmed: Lsn,
        stop: &'r CancellationToken,
    ) -> Self {
        let interval = Duration::from_millis(config.status_interval);
        Self { link, confirmed, interval, stop }
    }

    pub async fn unless_stopped<T>(
        self,
        work: impl Future<Output = Result<T, impl Into<Error>>>,
    ) -> Result<Option<T>, Error> {
        let stop = self.stop;
        tokio::select! {
            result = self.during(work) => result.map(Some),
            () = stop.cancelled() => Ok(None),
        }
    }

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
                () = sleep_until(self.link.reported + self.interval), if lost.is_none() => {
                    lost = self.link.report(self.confirmed).await.err();
                }
            }
        }
    }
}

impl Connector<'_, Positioned<'_>> {
    pub async fn stream(mut self, stop: &CancellationToken) -> Result<(), Error> {
        let result = self.run(stop).await;
        let Self { engine, client, state: Positioned { offset, transaction, saved, link }, .. } =
            self;
        drop((client, link));
        let result = match result {
            Err(error) if error.is_retriable() => {
                tokio::select! {
                    flushed = engine.flush() => {
                        flushed?;
                        saved.settle(offset, &transaction);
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

    pub(super) const fn attend<'r>(
        config: &Config,
        state: &'r mut Positioned<'_>,
        stop: &'r CancellationToken,
    ) -> Attendance<'r> {
        Self::split(config, state, stop).2
    }

    const fn split<'r>(
        config: &Config,
        state: &'r mut Positioned<'_>,
        stop: &'r CancellationToken,
    ) -> (&'r Offset, &'r mut Transaction, Attendance<'r>) {
        let Positioned { offset, transaction, saved, link } = state;
        (offset, transaction, Attendance::new(config, link, saved.offset.processed, stop))
    }

    async fn begin(&mut self) -> Result<(), Error> {
        self.engine.commit(&*self.state.saved).await?;
        let options = [
            ("proto_version", "1"),
            ("publication_names", self.config.publication.as_str()),
            ("messages", "true"),
        ];
        let options = &options[..if has_messages(&self.client).await? { 3 } else { 2 }];
        let limit = self.config.query_timeout.min(i32::MAX.cast_unsigned());
        self.client.batch_execute(&format!("SET statement_timeout = {limit}")).await?;
        let Positioned { link, offset, .. } = &mut self.state;
        let delay = Duration::from_millis(self.config.slot_delay);
        for tries in 1.. {
            let started = link.connection.start_replication_async(
                &self.config.slot,
                offset.processed.0,
                options,
            );
            let error = match started.await {
                Ok(()) => break,
                Err(error) => Error::from(error),
            };
            if !error.is_retriable() || error.code().is_none() {
                return Err(error);
            }
            if tries > self.config.slot_retries {
                return Err(Error::NotStarted(offset.processed, Box::new(error)));
            }
            tracing::warn!(
                %error,
                tries,
                most = self.config.slot_retries,
                "Failed to start replication stream at {}, waiting for {} ms and retrying",
                offset.processed,
                self.config.slot_delay
            );
            sleep(delay).await;
        }
        self.engine.restart();
        Ok(())
    }

    async fn run(&mut self, stop: &CancellationToken) -> Result<(), Error> {
        tokio::select! {
            begun = self.begin() => begun?,
            () = stop.cancelled() => {
                let saved = timeout(GRACE, self.engine.commit(&*self.state.saved)).await;
                return Ok(saved.unwrap_or(Ok(()))?);
            }
        }
        let mut progress = Progress {
            stop,
            origin: Origin::default(),
            incremental: Incremental::default(),
            inbox: Inbox::open(&self.config.signals, &self.config.topic_prefix)?,
            tables: HashMap::new(),
            resume: Resume::Live,
            open: false,
            messages: None,
        };
        loop {
            self.beat(stop).await?;
            self.collect(&mut progress).await?;
            self.obey(&mut progress).await?;
            if progress.incremental.is_ready(&self.state.saved.queue) {
                self.read_chunk(&mut progress).await?;
            }
            if stop.is_cancelled() {
                break;
            }
            let Some(received) = self.receive(&progress).await? else {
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
                        self.reach(&mut progress, end).await?;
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

    async fn receive(&mut self, progress: &Progress<'_>) -> Result<Option<Received>, Error> {
        let stop = progress.stop;
        let next = self.state.link.connection.get_copy_data_async(stop);
        if let Some(received) = poll_immediate(next).await {
            return Ok(Some(received));
        }
        let Self { config, engine, state, .. } = self;
        Self::attend(config, state, stop).during(engine.flush()).await?;
        let unsaved = state.saved.queue.changed || state.saved.offset != state.offset;
        let due = [
            unsaved.then(|| engine.until_due()),
            engine.until_beat(),
            progress.inbox.until_due(),
            progress.incremental.is_ready(&state.saved.queue).then_some(Duration::ZERO),
        ];
        let due = due.into_iter().flatten().min();
        let next = state.link.connection.get_copy_data_async(stop);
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
        let beat = Self::attend(config, state, stop).unless_stopped(client.batch_execute(query));
        let result = beat.await;
        engine.rest();
        match result {
            Err(Error::Query(error)) if !error.code().is_some_and(|code| FATAL.contains(code)) => {
                let cause: &dyn std::error::Error = &error;
                tracing::error!(error = cause, "the heartbeat query failed");
                Ok(())
            }
            result => result.map(drop),
        }
    }

    async fn collect(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        if progress.inbox.until_due().is_none_or(|due| !due.is_zero()) {
            return Ok(());
        }
        let offset = self.state.offset;
        for text in progress.inbox.read() {
            match serde_json::from_str::<Signal>(&text) {
                Ok(signal) => drop(self.signal(progress, &offset, signal).await?),
                Err(error) => tracing::warn!(%error, "a signal cannot be read"),
            }
        }
        let changed = self.state.saved.queue.changed;
        if changed { self.checkpoint(progress.stop, true).await } else { Ok(()) }
    }

    async fn apply(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        message: Message<'_>,
    ) -> Result<(), Error> {
        match message {
            Message::Begin { commit, micros, xid } => {
                self.reach(progress, commit).await?;
                progress.open = true;
                progress.origin.name.clear();
                progress.resume = self.state.offset.begin(commit, xid, micros);
                if progress.resume == Resume::Transaction {
                    return Ok(());
                }
                let Self { config, engine, state, .. } = self;
                let (offset, transaction, attendance) = Self::split(config, state, progress.stop);
                let mark = Mark::new(offset, lsn);
                if attendance.during(engine.started(mark.position(transaction), mark.id())).await? {
                    self.checkpoint(progress.stop, false).await?;
                }
                Ok(())
            }
            Message::Commit if progress.resume == Resume::Transaction => {
                progress.open = false;
                Ok(())
            }
            Message::Commit => {
                progress.open = false;
                self.state.offset.commit(lsn);
                let Self { config, engine, state, .. } = self;
                let (offset, transaction, attendance) = Self::split(config, state, progress.stop);
                let mark = Mark::new(offset, lsn);
                attendance.during(engine.committed(mark.position(transaction))).await?;
                self.reach(progress, lsn).await?;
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
            Message::Truncate(relations) => {
                for relation in relations.ids() {
                    self.change(progress, lsn, relation, RowChange::Truncate).await?;
                }
                Ok(())
            }
            Message::Logical(message) => self.notify(progress, lsn, message).await,
            Message::Other => Ok(()),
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
        let source = progress.origin.mark(Source::new(config, ("", ""), &state.offset));
        let transactional = message.transactional;
        let xid = source.xid.filter(|_| transactional);
        let (source, binary) = (Source { xid, ..source }, config.binary);
        let (offset, transaction, attendance) = Self::split(config, state, progress.stop);
        let mark = Mark::new(offset, offset.lsn);
        let mut part = mark.part(transaction, transactional, Collection::Unnamed(MESSAGE_ID));
        let sent = async {
            let transaction = engine.enter(&mut part).await?;
            let ts_ms = Utc::now().timestamp_millis();
            let body = Body { message, source, binary, ts_ms, transaction };
            engine.notify(notice, &Prefix(message.prefix), &body).await
        };
        let full = attendance.during(sent).await?;
        if !transactional {
            state.transaction.end();
        }
        if full {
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
        let Some(signals) = progress.tables.get(&relation).map(|table| table.signals) else {
            return Ok(());
        };
        if !progress.resume.accepts(lsn) {
            return Ok(());
        }
        let config = self.config;
        let mut offset = self.state.offset;
        offset.advance(lsn);
        if signals
            && let Some(signal) = signal(change, config)
            && !self.signal(progress, &offset, signal).await?
        {
            return Ok(());
        }
        self.state.offset = offset;
        let Progress { tables, incremental, origin, stop, .. } = progress;
        let Some(table) = tables.get(&relation) else { return Ok(()) };
        let row = |tuple, old| Row { table, config, tuple, old };
        let (operation, emitted) = match change {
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
        if let Some(window) = &mut incremental.window {
            let (first, second) = match change {
                RowChange::Insert(row) | RowChange::Delete(row) => (Some(row), None),
                RowChange::Update(old, new) => (Some(new), old),
                RowChange::Truncate => (None, None),
            };
            window.forget(relation, first.map(|tuple| row(tuple, second)));
            if let Some(old) = second {
                window.forget(relation, Some(row(old, None)));
            }
        }
        let source = origin.mark(Source::new(config, table.names(), &offset));
        self.send(stop, &table.channel, emitted, source, Some(&table.id)).await
    }

    pub(super) async fn send(
        &mut self,
        stop: &CancellationToken,
        channel: &Channel,
        change: Change<Row<'_>>,
        source: Source<'_>,
        collection: Option<&str>,
    ) -> Result<(), Error> {
        let Self { config, engine, state, .. } = self;
        let (offset, transaction, attendance) = Self::split(config, state, stop);
        let mark = Mark::new(offset, offset.lsn);
        let part = collection.map(|name| mark.part(transaction, true, Collection::Named(name)));
        if attendance.during(engine.emit(channel, change, source, part)).await? {
            self.checkpoint(stop, false).await?;
        }
        Ok(())
    }

    async fn checkpoint(&mut self, stop: &CancellationToken, force: bool) -> Result<(), Error> {
        if !force && !self.engine.until_due().is_zero() {
            return Ok(());
        }
        let Self { config, engine, state, .. } = self;
        let Positioned { offset, transaction, saved, link } = state;
        let attendance = Attendance::new(config, link, saved.offset.processed, stop);
        saved.settle(*offset, transaction);
        attendance.during(engine.commit(&**saved)).await?;
        saved.queue.changed = false;
        link.report(offset.processed).await
    }
}
