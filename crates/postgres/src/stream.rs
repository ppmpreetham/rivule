use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::future::poll_immediate;
use pg_walstream::{CancellationToken, Lsn};
use rivule_core::{Change, Operation, Source as _};
use rivule_engine::{Channel, Collection, Transaction};
use rivule_signal::{Blocking, Inbox, Signal};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_postgres::Error as PgError;
use tokio_postgres::error::SqlState;

use super::catalog::{
    self, Catalog, Usage, captured_tables, ensure_publication, has_messages, limit, wal_end,
};
use super::changes::Relations;
use super::commands::{create, start_command};
use super::config::Config;
use super::connector::{Connector, Link, Positioned};
use super::error::Error;
use super::identity;
use super::incremental::{Incremental, known, signal};
use super::message::{Body, Logical, Prefix, define};
use super::offset::{Mark, Offset, Resume};
use super::pgoutput::{Frame, Message, Relation, Tuple};
use super::replication::Failure;
use super::search::Search;
use super::slot::{self, Feedback, Resumed, Schedule, Start, advance, catalog_xmin};
use super::source::Source;
use super::table::{Row, check, unchanged};
use super::timescale;

type Received = Result<Bytes, Failure>;

const STARTED: Duration = Duration::from_millis(10);
const GRACE: Duration = Duration::from_secs(5);
const BACKLOG: u64 = 10_000;
const PROBE: &str = "SELECT 1";
const MESSAGE_ID: &str =
    "io.debezium.connector.postgresql.LogicalDecodingMessageMonitor$LogicalDecodingMessageId";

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
    pub blocking: Vec<Blocking>,
    inbox: Inbox<'s>,
    pub(super) tables: Relations,
    resume: Resume,
    open: bool,
    idle: bool,
    messages: Option<Channel>,
    xmin: Option<Schedule>,
    pause: Schedule,
    probe: Schedule,
    drain: Option<Drain>,
    search: Option<Search>,
    backlog: Backlog,
}

impl Progress<'_> {
    pub(super) const fn draining(&self) -> bool {
        self.drain.is_some()
    }

    fn found(&mut self, lsn: Lsn) {
        if self.search.take().is_some() {
            tracing::info!("WAL resume position '{lsn}' discovered");
        }
    }
}

#[derive(Default)]
struct Backlog(u64);

impl Backlog {
    fn note(&mut self, dispatched: bool, beats: bool) {
        self.0 = if dispatched { 0 } else { self.0.saturating_add(1) };
        if self.0 > BACKLOG && !beats {
            tracing::warn!(
                "Received {} events which were all filtered out, so no offset could be committed. This prevents the replication slot from acknowledging the processed WAL offsets, causing a growing backlog of non-removeable WAL segments on the database server. Consider to either adjust your filter configuration or enable heartbeat events (via the heartbeat.interval.ms option) to avoid this situation.",
                self.0
            );
            self.0 = 0;
        }
    }
}

#[derive(Clone, Copy)]
struct Drain {
    since: Instant,
    active: Instant,
}

impl Drain {
    fn wake(self, status: Duration, timeout: Duration) -> Duration {
        let idle = status.saturating_sub(self.active.elapsed());
        idle.min(timeout.saturating_sub(self.since.elapsed()))
    }
}

#[derive(Clone, Copy)]
pub enum RowChange<'a> {
    Insert(Tuple<'a>),
    Update(Option<Tuple<'a>>, Tuple<'a>),
    Delete(Tuple<'a>),
    Truncate,
}

impl RowChange<'_> {
    const fn operation(&self) -> Operation {
        match self {
            Self::Insert(_) => Operation::Create,
            Self::Update(..) => Operation::Update,
            Self::Delete(_) => Operation::Delete,
            Self::Truncate => Operation::Truncate,
        }
    }
}

async fn expired(stop: &CancellationToken) {
    stop.cancelled().await;
    sleep(GRACE).await;
}

pub struct Attendance<'r> {
    link: &'r mut Link,
    interval: Duration,
    stop: &'r CancellationToken,
}

impl<'r> Attendance<'r> {
    pub const fn new(config: &Config, link: &'r mut Link, stop: &'r CancellationToken) -> Self {
        let interval = Duration::from_millis(config.status_interval);
        Self { link, interval, stop }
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
                    lost = self.link.report(false).await.err();
                }
            }
        }
    }
}

impl Positioned<'_> {
    pub(super) fn kept(&self) -> Offset {
        self.held.unwrap_or(self.offset)
    }
}

impl Connector<'_, Positioned<'_>> {
    pub async fn stream(mut self, stop: &CancellationToken) -> Result<(), Error> {
        let meters = self.engine.meters();
        meters.streaming.connected(true);
        if self.state.saved.queue.first().is_some() {
            meters.snapshot.started();
        }
        let result = Box::pin(self.run(stop)).await;
        meters.streaming.connected(false);
        let kept = self.state.kept();
        let Self { engine, client, state: Positioned { transaction, saved, link, .. }, .. } = self;
        drop((client, link));
        saved.unsaved |= result.is_err();
        let result = match result {
            Err(error) if error.is_retriable() => {
                tokio::select! {
                    flushed = engine.flush() => {
                        flushed?;
                        saved.settle(kept, &transaction);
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
        let Positioned { offset, transaction, link, .. } = state;
        (offset, transaction, Attendance::new(config, link, stop))
    }

    async fn slot(&mut self) -> Result<Start, Error> {
        let config = self.config;
        let (info, _) = catalog::connect(config, Usage::SlotInfo).await?;
        let found = slot::state(&info, config).await?;
        drop(info);
        let Positioned { link, plan, offset, .. } = &mut self.state;
        let created = if found.is_some() {
            None
        } else {
            ensure_publication(&self.client, config, &self.filters).await.map_err(Error::jdbc)?;
            let created = create(&self.client, &mut link.connection, config).await;
            Some(created.map_err(Error::jdbc)?.0.parse::<Lsn>()?)
        };
        let wal = wal_end(&mut link.connection).await.map_err(Error::jdbc)?;
        let positions = plan.positions(found, created, wal);
        let start = plan.start(&positions, &config.slot, offset, (config.mismatch, config.flush));
        link.feedback = Feedback::new(config.flush, start.from);
        Ok(start)
    }

    async fn begin(&mut self) -> Result<Start, Error> {
        if self.state.saved.unsaved {
            self.engine.commit(&*self.state.saved).await?;
            self.state.saved.unsaved = false;
        }
        let captured = captured_tables(&self.client, &self.filters).await?;
        let known = known(&captured);
        identity::describe(&self.client, &known).await;
        if self.config.reads_toastable() {
            identity::toastable(&self.client, &known).await?;
        }
        let fixed = [
            ("proto_version", "1"),
            ("publication_names", self.config.publication.as_str()),
            ("messages", "true"),
        ];
        let fixed = &fixed[..if has_messages(&self.client).await? { 3 } else { 2 }];
        let params = self.config.stream_params.as_str();
        limit(&self.client, self.config).await?;
        ensure_publication(&self.client, self.config, &self.filters).await.map_err(Error::jdbc)?;
        if let Some(identities) = &self.config.identities {
            identities.apply(&self.client, &captured).await?;
        }
        let start = self.slot().await?;
        let Self { config, client, state: Positioned { link, .. }, .. } = self;
        let delay = Duration::from_millis(config.slot_delay);
        for tries in 1.. {
            let started = async {
                if let Some(lsn) = start.seek {
                    advance(client, &config.slot, lsn).await?;
                }
                let command = start_command(&config.slot, start.from, params, fixed);
                Ok::<_, Error>(link.connection.stream(&command).await?)
            };
            let Err(error) = started.await else { break };
            let error = error.startable(&config.slot)?;
            if tries > config.slot_retries {
                return Err(error.not_started(start.from));
            }
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(
                error = cause,
                "Failed to start replication stream at {}, waiting for {} ms and retrying, attempt number {tries} over {}",
                start.from,
                config.slot_delay,
                config.slot_retries
            );
            sleep(delay).await;
        }
        sleep(STARTED).await;
        link.report(true).await?;
        self.engine.restart();
        Ok(start)
    }

    async fn run(&mut self, stop: &CancellationToken) -> Result<(), Error> {
        let start = tokio::select! {
            begun = self.begin() => begun?,
            () = stop.cancelled() => {
                let saved = timeout(GRACE, self.engine.commit(&*self.state.saved)).await;
                return Ok(saved.unwrap_or(Ok(()))?);
            }
        };
        let mut progress = Progress {
            stop,
            origin: Origin::default(),
            incremental: Incremental::default(),
            blocking: Vec::new(),
            inbox: Inbox::open(&self.config.signals, &self.config.topic_prefix)?,
            tables: Relations::default(),
            resume: Resume::Live,
            open: false,
            idle: true,
            messages: None,
            xmin: self.config.xmin_interval().map(Schedule::new),
            pause: Schedule::new(self.config.poll_interval()),
            probe: Schedule::new(Duration::from_millis(self.config.status_interval)),
            drain: None,
            search: (start.resumed != Resumed::Fresh).then(|| {
                let mismatched = start.resumed == Resumed::Mismatched;
                let every = self.config.search_warning_interval();
                Search::new(every, self.state.offset.processed, mismatched)
            }),
            backlog: Backlog::default(),
        };
        progress.pause.restart();
        self.prepare().await?;
        loop {
            if progress.idle && progress.pause.elapsed() {
                self.beat(&progress).await?;
            }
            if progress.drain.is_none() {
                self.collect(&mut progress).await?;
                self.advance(&mut progress).await?;
                self.block(&mut progress).await?;
            }
            if stop.is_cancelled() {
                break;
            }
            let received = self.receive(&progress).await?;
            progress.idle = true;
            if let Some(search) = &mut progress.search {
                search.check();
            }
            if let Some(drain) = &mut progress.drain {
                self.drained(drain, received.is_some(), stop).await?;
            } else if progress.probe.elapsed() {
                self.probe(&mut progress).await?;
            }
            let Some(received) = received else {
                if progress.drain.is_none() {
                    self.settle(&mut progress).await?;
                }
                self.checkpoint(stop, false).await?;
                continue;
            };
            let bytes = match received {
                Ok(bytes) => bytes,
                Err(error) if error.is_cancelled() => break,
                Err(error) => return Err(error.into()),
            };
            match Frame::try_from(&*bytes)? {
                Frame::Wal { lsn, message } => {
                    progress.idle = false;
                    progress.pause.restart();
                    self.state.link.feedback.receive(lsn);
                    if let Some(search) = &mut progress.search {
                        search.received(lsn);
                    }
                    self.apply(&mut progress, lsn, message).await?;
                }
                Frame::Keepalive { end, reply } => {
                    self.state.link.feedback.keepalive(end);
                    if !progress.open {
                        self.reach(&mut progress, end).await?;
                    }
                    if progress.drain.is_none() {
                        self.settle(&mut progress).await?;
                    }
                    self.checkpoint(stop, reply).await?;
                }
            }
        }
        self.checkpoint(stop, true).await
    }

    async fn receive(&mut self, progress: &Progress<'_>) -> Result<Option<Received>, Error> {
        let stop = progress.stop;
        let next = self.state.link.connection.next(stop);
        if let Some(received) = poll_immediate(next).await {
            return Ok(Some(received));
        }
        let settles = progress.drain.is_none() && self.settles(progress);
        let Self { config, engine, state, .. } = self;
        Self::attend(config, state, stop).during(engine.flush()).await?;
        let unsaved = state.saved.queue.changed || state.saved.offset != state.kept();
        let due = [
            unsaved.then(|| engine.until_due()),
            engine.until_beat().map(|due| progress.pause.until(due)),
            progress.drain.is_none().then(|| progress.probe.until(Duration::ZERO)),
            progress.inbox.until_due(),
            progress.incremental.is_ready(&state.saved.queue).then_some(Duration::ZERO),
            settles.then_some(Duration::ZERO),
            progress.drain.zip(config.drain).map(|(drain, timeout)| {
                drain.wake(Duration::from_millis(config.status_interval), timeout)
            }),
            progress.search.as_ref().and_then(Search::until_due),
        ];
        let due = due.into_iter().flatten().min();
        let next = state.link.connection.next(stop);
        match due {
            Some(due) => Ok(timeout(due, next).await.ok()),
            None => Ok(Some(next.await)),
        }
    }

    async fn probe(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let Self { config, client, state, .. } = self;
        let probed = Self::attend(config, state, progress.stop).during(client.batch_execute(PROBE));
        match probed.await {
            Err(Error::Query(error)) => progress.drain = Some(self.drain(error).await?),
            probed => probed?,
        }
        Ok(())
    }

    async fn drain(&mut self, error: PgError) -> Result<Drain, Error> {
        let Some(timeout) = self.config.drain else { return Err(error.into()) };
        let shutdown = error.code() == Some(&SqlState::ADMIN_SHUTDOWN)
            || self.client.is_closed() && self.state.shutdown.happened().await;
        if !shutdown {
            return Err(error.into());
        }
        tracing::warn!(
            "The database server terminated the connector's regular connection (terminating connection due to administrator command). Continuing to read the replication stream for up to {} ms so that delivered changes can be confirmed before the server shuts down.",
            timeout.as_millis()
        );
        let now = Instant::now();
        Ok(Drain { since: now, active: now })
    }

    async fn drained(
        &mut self,
        drain: &mut Drain,
        received: bool,
        stop: &CancellationToken,
    ) -> Result<(), Error> {
        if received {
            drain.active = Instant::now();
        }
        let timeout = self.config.drain.unwrap_or_default();
        if drain.since.elapsed() >= timeout {
            tracing::warn!(
                "The replication stream drain did not complete within {} ms; stopping streaming",
                timeout.as_millis()
            );
            return Err(Error::Disconnected);
        }
        if drain.active.elapsed() < Duration::from_millis(self.config.status_interval) {
            return Ok(());
        }
        self.state.held = None;
        self.checkpoint(stop, true).await?;
        tracing::info!(
            "The replication stream is drained; confirming commit LSN '{}' to the server",
            self.state.kept().flushed()
        );
        Err(Error::Disconnected)
    }

    async fn beat(&mut self, progress: &Progress<'_>) -> Result<bool, Error> {
        if self.engine.until_beat().is_none_or(|due| !due.is_zero()) {
            return Ok(false);
        }
        let Self { config, filters, client, engine, hypertables, state } = self;
        state.held = None;
        let lost = config.heartbeat_query.is_some() && progress.drain.is_some();
        let stored = state.saved.queue.stored() + state.transaction.stored();
        let entries = state.offset.entries(false) + stored;
        let mut catalog = Catalog::new(client, config, filters, engine, hypertables);
        Self::attend(config, state, progress.stop).during(catalog.beat(entries)).await?;
        if lost { Err(Error::Disconnected) } else { Ok(true) }
    }

    async fn collect(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        if progress.inbox.until_due().is_none_or(|due| !due.is_zero()) {
            return Ok(());
        }
        let offset = self.state.offset;
        let texts = progress.inbox.read();
        let in_process = progress.inbox.signal().map(Ok);
        for read in texts.iter().map(|text| serde_json::from_str::<Signal>(text)).chain(in_process)
        {
            match read {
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
                let before = self.state.offset;
                progress.resume = self.state.offset.begin(commit, xid, micros);
                if progress.resume == Resume::Transaction {
                    return Ok(());
                }
                self.fetch_xmin(progress).await?;
                progress.found(lsn);
                if self.engine.tracks_transactions() {
                    self.state.held = None;
                    progress.backlog.note(true, self.engine.until_beat().is_some());
                } else {
                    self.state.held.get_or_insert(before);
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
                self.fetch_xmin(progress).await?;
                self.state.offset.commit(lsn);
                let beats = self.engine.until_beat().is_some();
                progress.backlog.note(false, beats);
                if self.engine.tracks_transactions() {
                    self.state.held = None;
                    progress.backlog.note(true, beats);
                }
                self.beat(progress).await?;
                let Self { config, engine, state, .. } = self;
                let (offset, transaction, attendance) = Self::split(config, state, progress.stop);
                let mark = Mark::new(offset, lsn);
                attendance.during(engine.committed(mark.position(transaction))).await?;
                self.reach(progress, lsn).await?;
                self.settle(progress).await?;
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

    async fn fetch_xmin(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let Some(schedule) = &mut progress.xmin else { return Ok(()) };
        if schedule.elapsed() || self.state.offset.xmin.is_none() {
            self.state.offset.xmin = catalog_xmin(&self.client, self.config).await?;
        }
        Ok(())
    }

    async fn notify(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        message: Logical<'_>,
    ) -> Result<(), Error> {
        let is_new = if message.transactional {
            progress.resume.accepts(lsn)
        } else {
            lsn >= self.state.offset.processed
        };
        if !is_new {
            return Ok(());
        }
        self.fetch_xmin(progress).await?;
        let offset = &mut self.state.offset;
        let before = *offset;
        let beats = self.engine.until_beat().is_some();
        if message.transactional {
            offset.advance(lsn);
        } else {
            offset.pass(lsn);
            offset.xid = None;
            progress.found(lsn);
            progress.backlog.note(false, beats);
        }
        progress.backlog.note(true, beats);
        let beaten = !message.transactional && self.beat(progress).await?;
        if !self.filters.message(message.prefix)? {
            self.engine.meters().filtered(Operation::Message);
            if !message.transactional && !beaten {
                self.state.held.get_or_insert(before);
            }
            return Ok(());
        }
        self.state.held = None;
        let notice = match &mut progress.messages {
            Some(notice) => notice,
            none => none.insert(define(self.engine, self.config).await?),
        };
        let Self { config, engine, state, .. } = self;
        let source = progress.origin.mark(Source::new(config, ("", ""), &state.offset));
        let (transactional, binary) = (message.transactional, config.binary);
        engine.meters().event(Operation::Message, source.metadata(), Utc::now().timestamp_millis());
        let (offset, transaction, attendance) = Self::split(config, state, progress.stop);
        let mark = Mark::new(offset, offset.lsn);
        let mut part = mark.part(transaction, transactional, Collection::Unnamed(MESSAGE_ID));
        let sent = async {
            let transaction = engine.enter(&mut part).await?;
            let ts_ms = Utc::now().timestamp_millis();
            let body = Body { message, source, binary, ts_ms, transaction };
            let entries = source.sizing().0;
            engine.notify(notice, (&Prefix(message.prefix), &body), entries).await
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
        let captured = self.filters.table(relation.schema, relation.name)?;
        let table = if captured { Some(self.catalog().relation(relation).await?) } else { None };
        progress.tables.define(relation.id, table);
        Ok(())
    }

    async fn change(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        relation: u32,
        change: RowChange<'_>,
    ) -> Result<(), Error> {
        let Some(signals) = progress.tables.get(relation).map(|table| table.signals) else {
            if matches!(change, RowChange::Truncate) || !progress.resume.accepts(lsn) {
                return Ok(());
            }
            self.fetch_xmin(progress).await?;
            self.state.offset.advance(lsn);
            self.engine.meters().filtered(change.operation());
            progress.backlog.note(false, self.engine.until_beat().is_some());
            return self.beat(progress).await.map(drop);
        };
        if !progress.resume.accepts(lsn) {
            return Ok(());
        }
        self.dispatch(progress, lsn, relation, change, signals).await?;
        self.beat(progress).await.map(drop)
    }

    async fn dispatch(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
        relation: u32,
        change: RowChange<'_>,
        signals: bool,
    ) -> Result<(), Error> {
        self.fetch_xmin(progress).await?;
        progress.backlog.note(true, self.engine.until_beat().is_some());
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
        let Some(place) = progress.tables.place(relation) else { return Ok(()) };
        let streaming = &self.engine.meters().streaming;
        if let RowChange::Update(Some(old), tuple) = change
            && streaming.skips_unchanged()
            && unchanged(progress.tables.at(place), config, old, tuple)
        {
            streaming.unchanged_skipped();
            return Ok(());
        }
        if config.skips(change.operation()) {
            return Ok(());
        }
        if !self.witness(progress, &offset).await? {
            return Ok(());
        }
        let Progress { tables, incremental, origin, stop, .. } = progress;
        let Some(place) = tables.place(relation) else { return Ok(()) };
        let table = tables.at_mut(place);
        timescale::refresh(&mut self.hypertables, self.engine, &mut table.channel).await?;
        let table = &*table;
        let row = |tuple, old| Row { table, config, tuple, old };
        let emitted = match change {
            RowChange::Insert(new) => Change::Create(row(new, None)),
            RowChange::Update(old, new) => {
                Change::Update(old.map(|old| row(old, None)), row(new, old))
            }
            RowChange::Delete(old) => Change::Delete(row(old, None)),
            RowChange::Truncate => Change::Truncate,
        };
        if let Some(window) = &mut incremental.window {
            let (first, second) = match change {
                RowChange::Insert(row) | RowChange::Delete(row) => (Some(row), None),
                RowChange::Update(old, new) => (Some(new), old),
                RowChange::Truncate => (None, None),
            };
            window.forget(place, first.map(|tuple| row(tuple, second)));
            if let Some(old) = second {
                window.forget(place, Some(row(old, None)));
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
        check(&change)?;
        let Self { config, engine, state, .. } = self;
        state.held = None;
        let (offset, transaction, attendance) = Self::split(config, state, stop);
        let mark = Mark::new(offset, offset.lsn);
        let part = collection.map(|name| mark.part(transaction, true, Collection::Named(name)));
        if attendance.during(engine.emit(channel, change, source, part)).await? {
            self.checkpoint(stop, false).await?;
        }
        Ok(())
    }

    pub(super) async fn checkpoint(
        &mut self,
        stop: &CancellationToken,
        force: bool,
    ) -> Result<(), Error> {
        if !force && !self.engine.until_due().is_zero() {
            return Ok(());
        }
        let Self { config, engine, state, .. } = self;
        if state.saved.queue.changed {
            state.held = None;
        }
        let kept = state.kept();
        let Positioned { transaction, saved, link, .. } = state;
        let attendance = Attendance::new(config, link, stop);
        saved.settle(kept, transaction);
        attendance.during(engine.commit(&**saved)).await?;
        saved.queue.changed = false;
        let lsn = kept.flushed();
        link.feedback.confirm(lsn);
        let limit = config.flush_timeout();
        let mut report = pin!(link.report(true));
        if let Ok(reported) = timeout(limit, &mut report).await {
            return reported;
        }
        config.flush_timeout_action.expire(lsn, limit)?;
        tokio::select! {
            reported = report => reported,
            () = stop.cancelled() => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BACKLOG, Backlog};

    #[test]
    fn the_backlog_warning_counts_like_java() {
        let mut backlog = Backlog::default();
        (0..BACKLOG).for_each(|_| backlog.note(false, false));
        assert_eq!(backlog.0, BACKLOG);
        backlog.note(false, false);
        assert_eq!(backlog.0, 0);
        (0..=BACKLOG).for_each(|_| backlog.note(false, true));
        assert_eq!(backlog.0, BACKLOG + 1);
        backlog.note(true, true);
        assert_eq!(backlog.0, 0);
    }
}
