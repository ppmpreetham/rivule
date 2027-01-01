use std::borrow::Cow;
use std::iter;
use std::mem::take;
use std::pin::pin;
use std::time::Duration;

use chrono::Utc;
use futures_util::TryStreamExt;
use pg_walstream::Lsn;
use rivule_core::{Change, SnapshotRecord, java_compare};
use rivule_engine::{Aggregate, Engine, Key, Notice, Status, Value};
use rivule_signal::{Blocking, Select, Selects};
use serde::Serialize;
use serde_json::value::RawValue;
use tokio::time::{Instant, sleep, timeout_at};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Row as Found, SimpleColumn, SimpleQueryMessage, SimpleQueryRow};

use super::catalog::{
    Catalog, captured_tables, current_lsn, current_xid, ensure_publication, has_rows, qualified,
    row_count, table_name, transaction_micros,
};
use super::commands::create;
use super::config::{Config, Isolation, Patterns, Policy, Reads, RowOrder, patterns_of, selects};
use super::connector::{Connected, Connector, Link, Positioned};
use super::error::Error;
use super::identity;
use super::notice::{Completion, java_order, java_set, listed};
use super::offset::{Current, JavaContext, Kept, Offset, Saved, Spot, Stored};
use super::pgoutput::Tuple;
use super::replication::Replication;
use super::slot::{self, JavaLsn, Plan};
use super::source::Source;
use super::stream::{Attendance, Progress};
use super::table::{Column, Row, Table, check};
use super::timescale;
use super::validation::validate;
use super::wire;

const PAUSE: Duration = Duration::from_secs(5);
const PROGRESS: Duration = Duration::from_secs(10);
const GROWING: u32 = 16;
const UNLIMITED: &str = "SET LOCAL statement_timeout = 0";
const FATAL: [SqlState; 3] =
    [SqlState::ADMIN_SHUTDOWN, SqlState::CANNOT_CONNECT_NOW, SqlState::UNDEFINED_TABLE];

#[derive(Clone, Copy)]
pub enum Scope<'s> {
    Captured(&'s Selects, bool, bool),
    Requested(&'s Blocking, bool, &'s Current<'s>),
}

#[derive(Clone, Copy)]
pub enum Carried<'s> {
    Fixed(usize, Option<&'static str>),
    Stream(usize, &'s Current<'s>, Option<i64>),
    Blocking(usize, Offset),
}

#[derive(Serialize)]
struct Blocked {
    #[serde(flatten)]
    offset: Offset,
    snapshot: &'static str,
    last_snapshot_record: bool,
    snapshot_completed: bool,
}

const EMPTY: &str = "{}";
pub(super) const RUNNING: &str = r#"{"snapshot":"INITIAL","snapshot_completed":false}"#;

impl<'s> Scope<'s> {
    fn select(self, table: &str) -> Select<'s> {
        match self {
            Self::Captured(overrides, ..) => overrides.select(table),
            Self::Requested(blocking, ..) => blocking.select(table),
        }
    }

    fn patterns(self) -> Result<Option<Patterns>, Error> {
        let Self::Requested(blocking, ..) = self else { return Ok(None) };
        Ok(Some(patterns_of(blocking.tables()).map_err(Error::Filter)?))
    }

    const fn is_consistent(self) -> bool {
        matches!(self, Self::Captured(_, true, _) | Self::Requested(_, true, _))
    }

    fn started(self, offset: &Offset) -> Carried<'s> {
        match self {
            Self::Captured(_, _, false) => Carried::Fixed(0, Some(EMPTY)),
            Self::Captured(..) => Carried::Fixed(offset.entries(false), None),
            Self::Requested(_, _, current) => Carried::Stream(current.entries(), current, None),
        }
    }

    fn running(self, offset: &Offset, stamp: Option<i64>) -> Carried<'s> {
        match self {
            Self::Captured(..) => Carried::Fixed(offset.entries(true), Some(RUNNING)),
            Self::Requested(_, _, current) => {
                let micros = stamp.unwrap_or(current.offset.micros);
                let offset = Offset { micros, ..current.offset };
                Carried::Blocking(offset.entries(false) + 3, offset)
            }
        }
    }

    fn aborted(self, locked: bool, offset: &Offset) -> Carried<'s> {
        match self {
            Self::Captured(..) if locked => Carried::Fixed(offset.entries(true), Some(RUNNING)),
            Self::Captured(..) => Carried::Fixed(0, Some(EMPTY)),
            Self::Requested(_, _, current) => Carried::Stream(current.entries(), current, None),
        }
    }

    fn completed(self, offset: &Offset, micros: Option<i64>) -> Carried<'s> {
        match self {
            Self::Captured(..) => Carried::Fixed(offset.entries(false), None),
            Self::Requested(_, _, current) => Carried::Stream(current.entries(), current, micros),
        }
    }
}

#[derive(Clone, Copy)]
struct Start {
    reads: bool,
    previous: bool,
}

const fn opening(isolation: Isolation, fresh: bool) -> (&'static str, bool) {
    if fresh { (isolation.begin(), isolation.is_consistent()) } else { ("BEGIN", false) }
}

fn tolerated(result: Result<(), Error>) -> Result<(), Error> {
    match result {
        Err(Error::Query(error)) if !error.code().is_some_and(|code| FATAL.contains(code)) => {
            let cause: &dyn std::error::Error = &error;
            tracing::error!(error = cause, "the heartbeat query failed");
            Ok(())
        }
        result => result,
    }
}

struct Place {
    first: bool,
    last: bool,
}

const fn marker(table: &Place, row: &Place) -> SnapshotRecord {
    match row {
        Place { last: true, .. } if table.last => SnapshotRecord::Last,
        Place { first: true, .. } if table.first => SnapshotRecord::First,
        Place { last: true, .. } => SnapshotRecord::LastInDataCollection,
        Place { first: true, .. } => SnapshotRecord::FirstInDataCollection,
        Place { .. } => SnapshotRecord::True,
    }
}

struct Slot {
    start: Option<Lsn>,
    exported: Option<String>,
    fresh: bool,
}

type Picks = Option<Box<[Option<usize>]>>;

struct Held {
    table: Table,
    row: SimpleQueryRow,
    picks: Picks,
    snapshot: SnapshotRecord,
}

fn tuple<'r>(row: &'r SimpleQueryRow, picks: &'r Picks) -> Tuple<'r> {
    picks.as_deref().map_or(Tuple::Row(row), |at| Tuple::Picked(row, at))
}

pub(crate) fn short(columns: &[Column], keys: &[usize], picks: &[Option<usize>]) -> bool {
    let width = picks.iter().rposition(Option::is_some).map_or(0, |at| at + 1);
    let mut rest = columns.iter().enumerate().skip(width);
    rest.any(|(at, column)| keys.contains(&at) || column.visible)
}

fn unselected(select: Select<'_>, row: &Found) -> bool {
    let skipped = select == Select::Skipped;
    if skipped {
        let table = table_name(row);
        tracing::warn!("For table '{table}' the select statement was not provided, skipping table");
    }
    skipped
}

const CURSOR: &str = "rivule_snapshot";
const CLOSE: &str = "CLOSE rivule_snapshot";

fn cursor(statement: &str, fetch_size: u32) -> Option<(String, String)> {
    let query = statement.trim_end_matches(|char: char| char == ';' || char.is_whitespace());
    let head = query.trim_start_matches(|char: char| char == '(' || char.is_whitespace());
    let word = head.split(|char: char| !char.is_ascii_alphabetic()).next().unwrap_or_default();
    let reads =
        ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|known| known.eq_ignore_ascii_case(word));
    (fetch_size > 0 && reads && !query.contains(';')).then(|| {
        (
            format!(
                "SET LOCAL cursor_tuple_fraction = 1; DECLARE {CURSOR} NO SCROLL CURSOR FOR {query}"
            ),
            format!("FETCH FORWARD {fetch_size} FROM {CURSOR}"),
        )
    })
}

async fn limited<T>(
    work: impl Future<Output = T>,
    deadline: &mut Option<Instant>,
    client: &Client,
    config: &Config,
) -> T {
    let mut work = pin!(work);
    let Some(at) = *deadline else { return work.await };
    if let Ok(done) = timeout_at(at, work.as_mut()).await {
        return done;
    }
    *deadline = None;
    cancel(client, config).await;
    work.await
}

fn first_rows_limit(query_timeout: u32) -> Option<Duration> {
    let seconds = Duration::from_secs(u64::from(query_timeout / 1000));
    (!seconds.is_zero()).then_some(seconds)
}

fn locking<'t>(timeout: i64, tables: impl Iterator<Item = &'t String>) -> String {
    let locks = tables.map(|table| format!("LOCK TABLE {table} IN ACCESS SHARE MODE;\n"));
    iter::once(format!("SET lock_timeout = {timeout};\n")).chain(locks).collect()
}

async fn cancel(client: &Client, config: &Config) {
    wire::cancel(client, &config.host, config.port).await;
}

async fn pause(delay: u64) {
    let end = Instant::now() + Duration::from_millis(delay);
    loop {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let seconds = (left + Duration::from_nanos(999_999)).as_millis() / 1000;
        tracing::info!("The connector will wait for {seconds}s before proceeding");
        sleep(PAUSE).await;
    }
}

async fn send(
    engine: &mut Engine,
    config: &Config,
    offset: &Offset,
    table: &Table,
    tuple: Tuple<'_>,
    snapshot: SnapshotRecord,
) -> Result<(), Error> {
    let source = Source { snapshot, ..Source::new(config, table.names(), offset) };
    let change = Change::Read(Row { table, config, tuple, old: None });
    check(&change)?;
    engine.emit(&table.channel, change, source, None).await?;
    Ok(())
}

async fn release(
    engine: &mut Engine,
    config: &Config,
    offset: &Offset,
    held: Option<Held>,
) -> Result<(), Error> {
    let Some(Held { table, row, picks, snapshot }) = held else { return Ok(()) };
    send(engine, config, offset, &table, tuple(&row, &picks), snapshot).await
}

fn not_completed(requested: bool) {
    if requested {
        tracing::warn!("Snapshot was not completed successfully");
    } else {
        tracing::warn!(
            "Snapshot was not completed successfully , it will be re-executed upon connector restart"
        );
    }
}

const NOTIFY: Duration = Duration::from_secs(5);

async fn roll_back(client: &Client) {
    match tokio::time::timeout(NOTIFY, client.batch_execute("ROLLBACK")).await {
        Ok(Ok(())) => {}
        Ok(Err(cause)) => tracing::warn!(%cause, "the snapshot transaction was not rolled back"),
        Err(_) => tracing::warn!("the snapshot transaction was not rolled back in time"),
    }
}

pub(super) async fn interrupted(engine: &mut Engine, carried: Carried<'_>) {
    tracing::warn!("Snapshot was interrupted before completion");
    tracing::info!("Snapshot - Final stage");
    not_completed(matches!(carried, Carried::Stream(..) | Carried::Blocking(..)));
    engine.meters().snapshot.aborted();
    match tokio::time::timeout(NOTIFY, initial(engine, Status::Aborted, &[], carried)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(error = cause, "the snapshot ABORTED notification was not sent");
        }
        Err(_) => tracing::warn!("the snapshot ABORTED notification was not sent in time"),
    }
}

async fn initial(
    engine: &mut Engine,
    status: Status,
    data: &[(Key, Value<'_>)],
    carried: Carried<'_>,
) -> Result<(), Error> {
    let notice = Notice { aggregate: Aggregate::Initial, status, data };
    match carried {
        Carried::Fixed(entries, offset) => {
            let offset = offset.map(serde_json::from_str::<&RawValue>).transpose()?;
            Ok(engine.notice(notice, (entries, offset)).await?)
        }
        Carried::Stream(entries, current, micros) => {
            let offset =
                Offset { micros: micros.unwrap_or(current.offset.micros), ..current.offset };
            let current = Current { offset, ..*current };
            Ok(engine.notice(notice, (entries, Some(&current))).await?)
        }
        Carried::Blocking(entries, offset) => {
            let snapshot = "BLOCKING";
            let blocked = Blocked {
                offset,
                snapshot,
                last_snapshot_record: false,
                snapshot_completed: false,
            };
            Ok(engine.notice(notice, (entries, Some(&blocked))).await?)
        }
    }
}

async fn written(engine: &mut Engine, error: &Error) {
    if matches!(error, Error::Engine(rivule_engine::Error::Sink(_))) {
        return;
    }
    if let Err(cause) = engine.flush().await {
        let cause: &dyn std::error::Error = &cause;
        tracing::warn!(error = cause, "the events of the failed snapshot were not written");
    }
}

impl<'c> Connector<'c, Connected> {
    pub async fn position(
        mut self,
        kept: &'c mut Kept,
    ) -> Result<Option<Connector<'c, Positioned<'c>>>, Error> {
        let Kept { saved: last, replicated } = kept;
        let Policy { reads, streams, recovers } = self.config.policy();
        let resumes = reads != Reads::Always;
        let stored = if last.is_none() { self.engine.load::<Stored>().await? } else { None };
        let empty = matches!(stored, Some(Stored::Empty));
        let running = matches!(stored, Some(Stored::Running));
        if running && reads == Reads::Never {
            return Err(Error::StoppedSnapshot);
        }
        if running {
            tracing::info!(
                "Previous snapshot was cancelled before completion; a new snapshot will be taken."
            );
        }
        let stored = stored.and_then(Stored::saved);
        let reads = if empty && resumes { Reads::Never } else { reads };
        let saved = last.as_ref().or(stored.as_ref()).map(|saved| saved.offset);
        let checks = !self.config.mismatch.seeks_offset();
        let available = match saved.filter(|_| checks) {
            Some(offset) => self.log_position(offset.processed).await?,
            None => true,
        };
        if !streams {
            validate(&self.client, self.config, &self.filters).await?;
            let found = self.slot_state().await?;
            let fresh =
                (reads != Reads::Never && !(resumes && saved.is_some())).then_some(found.is_none());
            self.started().await?;
            if let Some(fresh) = fresh {
                let start = Start { reads: true, previous: running || saved.is_some() };
                self.first_offset(&Slot { start: None, exported: None, fresh }, start).await?;
            } else {
                self.skipped(saved.as_ref()).await?;
            }
            return Ok(None);
        }
        let lost = !available;
        if lost {
            tracing::warn!("Last recorded offset is no longer available on the server.");
            if let Some(saved) = last.as_ref().or(stored.as_ref()).filter(|_| !recovers) {
                let (server, database) = (&self.config.topic_prefix, &self.config.database);
                let context = JavaContext { saved, server, database };
                return Err(Error::Unavailable(context.to_string().into()));
            }
            tracing::info!(
                "The last recorded offset is no longer available but we are in {} snapshot mode. Attempting to snapshot data to fill the gap.",
                self.config.snapshot_name()
            );
        }
        validate(&self.client, self.config, &self.filters).await?;
        let found = self.slot_state().await?;
        let first =
            Start { reads: reads != Reads::Never, previous: !lost && (running || saved.is_some()) };
        let saved = if lost {
            *last = None;
            self.engine.commit(&None::<Offset>).await?;
            None
        } else {
            saved.filter(|_| resumes)
        };
        *replicated = true;
        let mut replication = self.replicate(found.is_some()).await?;
        let unsaved = saved.is_some() && last.as_ref().is_some_and(|last| last.unsaved);
        let kept = saved.and_then(|_| last.take().or(stored));
        let (queue, transaction) =
            kept.map(|kept| (kept.queue, kept.transaction)).unwrap_or_default();
        let created = match found {
            Some(_) => None,
            None => {
                Some(self.create_slot(&mut replication).await.map_err(|error| error.setup(false))?)
            }
        };
        self.started().await?;
        let offset = match (saved, &created) {
            (Some(offset), _) => {
                self.skipped(Some(&offset)).await?;
                offset
            }
            (None, Some(slot)) => self.first_offset(slot, first).await?,
            (None, None) => {
                let start = found.map(|state| state.confirmed).filter(|_| reads == Reads::Never);
                self.first_offset(&Slot { start, exported: None, fresh: false }, first).await?
            }
        };
        let plan = Plan {
            created: created.and_then(|slot| slot.start),
            stored: saved.is_some() || reads != Reads::Never,
            fresh: saved.is_none() || offset.commit.is_none() && offset.events == 0,
        };
        let Self { config, filters, client, engine, hypertables, state: Connected(shutdown) } =
            self;
        let saved = last.insert(Saved { offset, queue, transaction, unsaved });
        let link = Link::new(replication, config.flush);
        let state = Positioned::new(saved, link, (found.is_none(), plan), shutdown);
        Ok(Some(Connector { config, filters, client, engine, hypertables, state }))
    }

    async fn log_position(&self, stored: Lsn) -> Result<bool, Error> {
        let slot = &self.config.slot;
        match slot::state(&self.client, self.config).await {
            Ok(Some(state)) => {
                tracing::info!("Slot '{slot}' has restart LSN '{}'", JavaLsn(Some(state.restart)));
                Ok(state.restart <= stored)
            }
            Ok(None) => Ok(false),
            Err(error @ Error::Query(_)) => Err(Error::LogPosition(Box::new(error))),
            Err(error) => Err(error),
        }
    }

    async fn slot_state(&self) -> Result<Option<slot::State>, Error> {
        match slot::state(&self.client, self.config).await {
            Err(error @ Error::Query(_)) => {
                let cause: &dyn std::error::Error = &error;
                tracing::warn!(
                    error = cause,
                    "unable to load info of replication slot, Debezium will try to create the slot"
                );
                Ok(None)
            }
            found => found,
        }
    }

    async fn started(&self) -> Result<(), Error> {
        self.config.backoff.checked()?;
        let meters = self.engine.meters();
        meters.register();
        meters.register_streaming().await;
        self.config.overrides().map(drop)
    }

    async fn first_offset(&mut self, slot: &Slot, first: Start) -> Result<Offset, Error> {
        let Start { reads, previous } = first;
        if reads {
            pause(self.config.snapshot_delay()).await;
        }
        let start = match slot.start {
            Some(start) => start,
            None => current_lsn(&self.client).await?,
        };
        let xid = current_xid(&self.client).await?;
        let mut offset = Offset::starting(start, xid, Utc::now().timestamp_micros());
        if reads {
            if let Some(micros) = self.snapshot(slot, &offset, previous).await? {
                offset.micros = micros;
            }
        } else {
            self.skipped(None).await?;
        }
        self.engine.commit(&offset).await?;
        Ok(offset)
    }

    async fn skipped(&mut self, saved: Option<&Offset>) -> Result<(), Error> {
        self.engine.meters().snapshot.skipped();
        let entries = saved.map_or(0, |offset| offset.entries(false));
        let carried = Carried::Fixed(entries, saved.is_none().then_some(EMPTY));
        initial(self.engine, Status::Skipped, &[], carried).await?;
        Ok(self.engine.flush().await?)
    }

    async fn create_slot(&self, replication: &mut Replication) -> Result<Slot, Error> {
        ensure_publication(&self.client, self.config, &self.filters).await?;
        let created = create(&self.client, replication, self.config).await;
        let (start, exported) = created.map_err(Error::slot_failed)?;
        Ok(Slot { start: Some(start.parse()?), exported, fresh: true })
    }

    async fn snapshot(
        &mut self,
        slot: &Slot,
        offset: &Offset,
        previous: bool,
    ) -> Result<Option<i64>, Error> {
        let (begin, consistent) = opening(self.config.isolation, slot.fresh);
        let (begin, consistent) = if let Some(id) = &slot.exported {
            let begin =
                format!("BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{id}'");
            (Cow::Owned(begin), true)
        } else {
            (Cow::Borrowed(begin), consistent)
        };
        let scope = Scope::Captured(self.config.overrides()?, consistent, previous);
        self.catalog().snapshot(&begin, scope, offset).await
    }
}

impl Catalog<'_, '_> {
    pub async fn snapshot(
        &mut self,
        begin: &str,
        scope: Scope<'_>,
        offset: &Offset,
    ) -> Result<Option<i64>, Error> {
        let snapshot = &self.engine.meters().snapshot;
        snapshot.started();
        initial(self.engine, Status::Started, &[], scope.started(offset)).await?;
        let mut locked = false;
        let read = match self.read_tables(begin, scope, offset, &mut locked).await {
            Ok(micros) => {
                self.client.batch_execute("ROLLBACK").await.map(|()| micros).map_err(Error::from)
            }
            Err(error) => {
                if let Err(cause) = self.client.batch_execute("ROLLBACK").await {
                    tracing::warn!(%cause, "the snapshot transaction was not rolled back");
                }
                Err(error)
            }
        };
        let read = match read {
            Ok(micros) if self.engine.until_beat().is_some() => {
                self.beat(offset.entries(false)).await.map(|()| micros)
            }
            read => read,
        };
        if let Err(error) = &read {
            let cause: &dyn std::error::Error = error;
            tracing::error!(error = cause, "Error during snapshot");
        }
        tracing::info!("Snapshot - Final stage");
        let (status, carried) = if read.is_ok() {
            tracing::info!("Snapshot completed");
            snapshot.completed();
            (Status::Completed, scope.completed(offset, read.as_ref().ok().copied().flatten()))
        } else {
            not_completed(matches!(scope, Scope::Requested(..)));
            snapshot.aborted();
            (Status::Aborted, scope.aborted(locked, offset))
        };
        let notified = initial(self.engine, status, &[], carried).await;
        if let Err(error) = &read {
            written(self.engine, error).await;
        }
        read.and_then(|micros| notified.map(|()| micros))
    }

    pub async fn beat(&mut self, entries: usize) -> Result<(), Error> {
        self.engine.beat(entries).await?;
        let Some(query) = &self.config.heartbeat_query else { return Ok(()) };
        let result = self.client.batch_execute(query).await;
        self.engine.rest();
        tolerated(result.map_err(Error::from))
    }

    async fn read_tables(
        &mut self,
        begin: &str,
        scope: Scope<'_>,
        offset: &Offset,
        locked: &mut bool,
    ) -> Result<Option<i64>, Error> {
        let requested = scope.patterns()?;
        self.client.batch_execute(begin).await?;
        let mut offset = Offset { micros: transaction_micros(self.client).await?, ..*offset };
        let mut tables = captured_tables(self.client, self.filters).await?;
        let chosen = tables.iter().map(|row| {
            let (schema, table) = (row.get(1), row.get(2));
            requested.as_ref().map_or_else(
                || self.filters.snapshots(schema, table),
                |requested| selects(requested, schema, table),
            )
        });
        let mut chosen = chosen.collect::<Result<Vec<_>, _>>()?.into_iter();
        let others = tables.extract_if(.., |_| !chosen.next().unwrap_or(true)).collect::<Vec<_>>();
        let notifies = self.engine.notifies();
        let snapshot = &self.engine.meters().snapshot;
        let named = |tables: &[Found]| tables.iter().map(table_name).collect::<Vec<_>>();
        let mut names = named(&tables);
        snapshot.determined(&names);
        let captured = if notifies { listed(&names) } else { String::new() };
        if notifies {
            names.sort_unstable_by(|left, right| java_compare(left, right));
            let resolved = listed(&names);
            let data = [(Key::DataCollections, Value::Text(&resolved))];
            let carried = scope.started(&offset);
            initial(self.engine, Status::DataCollectionsResolved, &data, carried).await?;
        }
        self.lock(&tables).await?;
        *locked = true;
        let positioned = Utc::now().timestamp_micros();
        let mut stamp = None;
        let toasted = self.toasted(scope, tables.iter().chain(&others)).await?;
        if toasted {
            offset.micros = transaction_micros(self.client).await?;
        }
        drop(others);
        let offset = &offset;
        tables.retain(|row| {
            let signal = self.filters.is_signal(row.get(1), row.get(2));
            let skipped = !signal && unselected(scope.select(&table_name(row)), row);
            if skipped {
                snapshot.finished(&table_name(row), 0);
            }
            !signal && !skipped
        });
        let tables = self.ordered(tables).await?;
        let names = named(&tables);
        let progress = if notifies { java_set(&names) } else { String::new() };
        let filled = self.filled(&tables, scope, toasted).await?;
        let last = filled.iter().rposition(|&rows| rows);
        let mut held = None;
        for (index, (row, rows)) in tables.iter().zip(filled).enumerate() {
            let current = Value::Text(names.get(index).map_or("", String::as_str));
            let data = [
                (Key::CurrentCollectionInProgress, current),
                (Key::DataCollections, Value::Text(&progress)),
            ];
            let running = scope.running(offset, stamp);
            initial(self.engine, Status::InProgress, &data, running).await?;
            let read = if rows {
                let table = self.table(row.get(0), row.get(1), row.get(2)).await?;
                let place = Place { first: index == 0, last: Some(index) == last };
                let select = scope.select(&table_name(row));
                self.read(table, select, &place, offset, &mut held).await
            } else {
                Ok(0)
            };
            let scanned = match read {
                Err(error @ Error::Query(_)) => {
                    let failed = Value::Text(Completion::SqlException.name());
                    let data = [(Key::ScannedCollection, current), (Key::Status, failed)];
                    initial(self.engine, Status::TableScanCompleted, &data, running).await?;
                    return Err(error);
                }
                read => read?,
            };
            snapshot.finished(names.get(index).map_or("", String::as_str), scanned);
            if scanned > 0 {
                stamp = Some(offset.micros);
            }
            let data = [
                (Key::ScannedCollection, current),
                (Key::DataCollections, Value::Text(&captured)),
                (Key::TotalRowsScanned, Value::Count(scanned)),
                (Key::Status, Value::Text(Completion::Succeeded.name())),
            ];
            initial(self.engine, Status::TableScanCompleted, &data, scope.running(offset, stamp))
                .await?;
        }
        let micros = match scope {
            _ if held.is_some() => Some(offset.micros),
            Scope::Captured(..) => Some(positioned),
            Scope::Requested(..) => stamp,
        };
        let held = held.map(|held| Held { snapshot: SnapshotRecord::Last, ..held });
        release(self.engine, self.config, offset, held).await?;
        self.engine.flush().await?;
        Ok(micros)
    }

    async fn filled(
        &self,
        tables: &[Found],
        scope: Scope<'_>,
        toasted: bool,
    ) -> Result<Vec<bool>, Error> {
        let mut filled = Vec::with_capacity(tables.len());
        for row in tables {
            let custom = matches!(scope.select(&table_name(row)), Select::Statement(_));
            let unchecked = custom || toasted || !scope.is_consistent();
            filled.push(unchecked || has_rows(self.client, row.get(1), row.get(2)).await?);
        }
        Ok(filled)
    }

    async fn lock(&self, tables: &[Found]) -> Result<(), Error> {
        if !self.config.locks() || tables.is_empty() {
            return Ok(());
        }
        let quoted = tables.iter().map(|row| qualified(row.get(1), row.get(2))).collect::<Vec<_>>();
        let timeout = self.config.lock_timeout;
        let statements = locking(timeout, java_order(&quoted, GROWING));
        let seconds = timeout.div_euclid(1000);
        tracing::info!("Waiting a maximum of '{seconds}' seconds for each table lock");
        Ok(self.client.batch_execute(&statements).await?)
    }

    async fn toasted(
        &self,
        scope: Scope<'_>,
        tables: impl Iterator<Item = &Found>,
    ) -> Result<bool, Error> {
        if !self.config.reads_toastable() {
            return Ok(false);
        }
        let all = tables.map(|row| (row.get(1), row.get(2))).collect::<Vec<_>>();
        if all.is_empty() {
            return Ok(false);
        }
        identity::toastable(self.client, &all).await?;
        let again = match scope {
            Scope::Captured(..) => Cow::Borrowed("COMMIT; BEGIN"),
            Scope::Requested(..) => Cow::Owned(format!("COMMIT; BEGIN; {UNLIMITED}")),
        };
        self.client.batch_execute(&again).await?;
        Ok(true)
    }

    async fn ordered(&self, tables: Vec<Found>) -> Result<Vec<Found>, Error> {
        let order = self.config.row_order();
        if order == RowOrder::Disabled {
            return Ok(tables);
        }
        let name = if order == RowOrder::Descending { "DESCENDING" } else { "ASCENDING" };
        tracing::info!("Sort tables by row count '{name}'");
        let mut counted = Vec::with_capacity(tables.len());
        for row in tables {
            counted.push((row_count(self.client, row.get(1), row.get(2)).await?, row));
        }
        counted.sort_by(|(left, _), (right, _)| match order {
            RowOrder::Descending => right.cmp(left),
            RowOrder::Ascending | RowOrder::Disabled => left.cmp(right),
        });
        Ok(counted.into_iter().map(|(_, row)| row).collect())
    }

    async fn read(
        &mut self,
        mut table: Table,
        select: Select<'_>,
        place: &Place,
        offset: &Offset,
        held: &mut Option<Held>,
    ) -> Result<u64, Error> {
        let Self { config, client, engine, hypertables, .. } = self;
        let statement = match select {
            Select::Statement(statement) => Cow::Borrowed(statement),
            Select::Columns | Select::Skipped => Cow::Owned(table.select()),
        };
        let declared = cursor(&statement, config.fetch_size());
        let mut deadline =
            first_rows_limit(config.query_timeout).map(|limit| Instant::now() + limit);
        if let Some((declare, _)) = &declared {
            limited(client.batch_execute(declare), &mut deadline, client, config).await?;
        }
        let query = declared.as_ref().map_or(&*statement, |(_, fetch)| fetch);
        let (mut scanned, mut picks, mut pending) = (0, None, None);
        let mut due = Instant::now() + PROGRESS;
        loop {
            let rows =
                limited(client.simple_query_raw(query), &mut deadline, client, config).await?;
            let mut rows = pin!(rows);
            let mut fetched = 0_u32;
            loop {
                let next = rows.try_next();
                let message = match deadline {
                    Some(at) => {
                        if let Ok(message) = timeout_at(at, next).await {
                            message
                        } else {
                            deadline = None;
                            cancel(client, config).await;
                            rows.try_next().await
                        }
                    }
                    None => next.await,
                };
                let Some(message) = message? else { break };
                let busy = Instant::now();
                let row = match message {
                    SimpleQueryMessage::RowDescription(columns)
                        if picks.is_none() && matches!(select, Select::Statement(_)) =>
                    {
                        let names = columns.iter().map(SimpleColumn::name).collect::<Vec<_>>();
                        picks =
                            Some(table.pick(&names).map_err(|name| table.no_column(name, &names))?);
                        continue;
                    }
                    SimpleQueryMessage::Row(row) => row,
                    _ => continue,
                };
                fetched += 1;
                scanned += 1;
                if Instant::now() >= due {
                    engine.meters().snapshot.scanned(&table.id, scanned);
                    due = Instant::now() + PROGRESS;
                }
                if scanned == 1 {
                    if picks
                        .as_deref()
                        .is_some_and(|picks| short(&table.columns, &table.keys, picks))
                    {
                        return Err(Error::RowSize);
                    }
                    release(engine, config, offset, held.take()).await?;
                    timescale::refresh(hypertables, engine, &mut table.channel).await?;
                }
                if let Some(previous) = pending.replace(row) {
                    let snapshot = marker(place, &Place { first: scanned == 2, last: false });
                    send(engine, config, offset, &table, tuple(&previous, &picks), snapshot)
                        .await?;
                }
                deadline = deadline.map(|at| at + busy.elapsed());
            }
            deadline = None;
            if declared.is_none() || fetched < config.fetch_size() {
                break;
            }
        }
        if declared.is_some() {
            client.batch_execute(CLOSE).await?;
        }
        let kept =
            pending.map(|row| (row, marker(place, &Place { first: scanned == 1, last: true })));
        if let Some((row, snapshot)) = kept {
            *held = Some(Held { table, row, picks, snapshot });
        }
        Ok(scanned)
    }
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn block(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        for blocking in take(&mut progress.blocking) {
            if let Some(error) = blocking.rejected() {
                let cause: &dyn std::error::Error = error;
                tracing::warn!(error = cause, "Error while executing requested blocking snapshot.");
                continue;
            }
            let Self { config, filters, client, engine, hypertables, state } = self;
            state.held = None;
            let Positioned { offset, link, isolated, transaction, saved, .. } = state;
            let spot = Spot { offset: *offset, held: None, transaction };
            let current = spot.current(&saved.queue);
            pause(config.snapshot_delay()).await;
            let (begin, consistent) = opening(config.isolation, *isolated);
            let begin = format!("{begin}; {UNLIMITED}");
            engine.set_blocking(true);
            let mut began = false;
            let mut catalog = Catalog::new(client, config, filters, engine, hypertables);
            let read = async {
                began = true;
                let scope = Scope::Requested(&blocking, consistent, &current);
                catalog.snapshot(&begin, scope, offset).await
            };
            let attendance = Attendance::new(config, link, progress.stop);
            let read = attendance.unless_stopped(Box::pin(read)).await;
            engine.set_blocking(false);
            match read {
                Ok(Some(_)) => {}
                Ok(None) => {
                    if began {
                        roll_back(client).await;
                        let entries = current.entries();
                        interrupted(engine, Carried::Stream(entries, &current, None)).await;
                    }
                    return Ok(());
                }
                Err(error @ (Error::Engine(_) | Error::Stopped | Error::Unmatched(_))) => {
                    return Err(error);
                }
                Err(error) => {
                    let cause: &dyn std::error::Error = &error;
                    tracing::warn!(
                        error = cause,
                        "Error while executing requested blocking snapshot."
                    );
                }
            }
            self.reread(progress).await?;
            self.checkpoint(progress.stop, true).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::SnapshotRecord;

    use std::time::Duration;

    use rivule_signal::Selects;

    use pg_walstream::Lsn;

    use super::{
        Blocked, Carried, Column, EMPTY, Offset, Place, RUNNING, Scope, cursor, first_rows_limit,
        locking, marker, short,
    };

    #[test]
    fn initial_snapshot_notifications_carry_java_offsets() {
        let fixed = |carried| match carried {
            Carried::Fixed(entries, offset) => Some((entries, offset)),
            Carried::Stream(..) | Carried::Blocking(..) => None,
        };
        let offset = Offset::starting(Lsn(9), Some(4), 0);
        let selects = Selects::default();
        let fresh = Scope::Captured(&selects, true, false);
        assert_eq!(fixed(fresh.started(&offset)), Some((0, Some(EMPTY))));
        assert_eq!(fixed(fresh.running(&offset, None)), Some((6, Some(RUNNING))));
        assert_eq!(fixed(fresh.aborted(false, &offset)), Some((0, Some(EMPTY))));
        assert_eq!(fixed(fresh.aborted(true, &offset)), Some((6, Some(RUNNING))));
        assert_eq!(fixed(fresh.completed(&offset, None)), Some((5, None)));
        let again = Scope::Captured(&selects, true, true);
        assert_eq!(fixed(again.started(&offset)), Some((5, None)));
        assert_eq!(fixed(again.aborted(false, &offset)), Some((0, Some(EMPTY))));
    }

    #[test]
    fn blocking_snapshot_progress_carries_javas_snapshot_offset() -> Result<(), serde_json::Error> {
        let offset =
            Offset { commit: Some(Lsn(7)), events: 2, ..Offset::starting(Lsn(9), Some(4), 5) };
        let blocked = Blocked {
            offset,
            snapshot: "BLOCKING",
            last_snapshot_record: false,
            snapshot_completed: false,
        };
        assert_eq!(
            serde_json::to_string(&blocked)?,
            r#"{"lsn":9,"lsn_proc":9,"lsn_commit":7,"lsn_events_processed":2,"txId":4,"ts_usec":5,"snapshot":"BLOCKING","last_snapshot_record":false,"snapshot_completed":false}"#
        );
        Ok(())
    }

    #[test]
    fn the_query_timeout_counts_whole_seconds_like_jdbc() {
        assert_eq!(first_rows_limit(600_000), Some(Duration::from_secs(600)));
        assert_eq!(first_rows_limit(1_999), Some(Duration::from_secs(1)));
        assert_eq!(first_rows_limit(999), None);
        assert_eq!(first_rows_limit(0), None);
    }

    #[test]
    fn single_queries_are_fetched_through_a_cursor_like_jdbc_fetch_sizes() {
        let declared = cursor(" SELECT * FROM \"s\".\"t\" ; ;\n", 10_240);
        assert_eq!(
            declared,
            Some((
                "SET LOCAL cursor_tuple_fraction = 1; DECLARE rivule_snapshot NO SCROLL CURSOR FOR  SELECT * FROM \"s\".\"t\"".into(),
                "FETCH FORWARD 10240 FROM rivule_snapshot".into()
            ))
        );
        assert!(cursor("(select 1) union (select 2)", 1).is_some());
        assert!(cursor("WITH a AS (SELECT 1) SELECT * FROM a", 1).is_some());
        assert!(cursor("values (1)", 5).is_some() && cursor("TABLE t", 5).is_some());
        assert_eq!(cursor("SELECT 1", 0), None);
        assert_eq!(cursor("SELECT 1; SELECT 2", 5), None);
        assert_eq!(cursor("SHOW x", 5), None);
        assert_eq!(cursor("SELECTED", 5), None);
    }

    #[test]
    fn locks_are_one_statement_per_line_after_the_session_lock_timeout() {
        let tables = [String::from("\"s\".\"a\""), String::from("\"s\".\"b\"")];
        assert_eq!(
            locking(10_000, tables.iter()),
            "SET lock_timeout = 10000;\nLOCK TABLE \"s\".\"a\" IN ACCESS SHARE MODE;\nLOCK TABLE \"s\".\"b\" IN ACCESS SHARE MODE;\n"
        );
    }

    fn column(name: &str) -> Column {
        Column { name: name.into(), label: None, visible: true, field: None, mapping: None }
    }

    #[test]
    fn a_statement_must_reach_the_last_needed_column() {
        let mut columns = ["id", "v", "hidden"].map(column);
        columns[2].visible = false;
        assert!(short(&columns, &[2], &[Some(0), Some(1), None]));
        assert!(short(&columns, &[1], &[Some(0), None, None]));
        assert!(!short(&columns, &[0], &[None, Some(0), None]));
        assert!(short(&columns, &[], &[None, None, None]));
        assert!(!short(&columns, &[], &[Some(0), Some(1), None]));
    }

    #[test]
    fn markers_follow_the_place_of_the_row() {
        let (first, middle, last) = (
            Place { first: true, last: false },
            Place { first: false, last: false },
            Place { first: false, last: true },
        );
        let only = Place { first: true, last: true };
        assert_eq!(marker(&only, &only), SnapshotRecord::Last);
        assert_eq!(marker(&first, &first), SnapshotRecord::First);
        assert_eq!(marker(&middle, &first), SnapshotRecord::FirstInDataCollection);
        assert_eq!(marker(&last, &middle), SnapshotRecord::True);
        assert_eq!(marker(&middle, &last), SnapshotRecord::LastInDataCollection);
    }
}
