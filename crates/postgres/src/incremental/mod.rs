mod chunk;
mod key;
mod queue;
mod serial;
mod window;

use std::collections::VecDeque;
use std::iter::repeat;
use std::mem::take;
use std::time::Duration;

use arrayvec::ArrayVec;
use chrono::{SecondsFormat, Utc};
use pg_walstream::{CancellationToken, Lsn};
use postgres_protocol::escape::escape_literal;
use rivule_core::{Change, SnapshotRecord, TableId, identifier_parts, java_hash};
use rivule_engine::{Aggregate, Engine, Key, Notice, Status, Value};
use rivule_signal::{Action, Error as SignalError, Execute, Mark, Patterns, Signal};
use serde_json::json;
use tokio::time::sleep;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use self::chunk::{Chunk, Filled};
use self::key::{Class, Shown};
use self::queue::{Edge, Position, Request};
use self::window::{Bounds, Close, Snapshot, Window};
use super::catalog::{Catalog, captured_tables, current_lsn, qualified, reconnect, relation};
use super::changes::Relations;
use super::config::{Config, Watermarks};
use super::connector::{Connector, Positioned};
use super::error::Error;
use super::identity;
use super::notice::{Completion, listed, table_ids};
use super::offset::{Offset, Spot};
use super::pgoutput::{Datum, Tuple};
use super::source::Source;
use super::stream::{Attendance, Progress, RowChange};
use super::timescale;

pub use self::queue::Queue;

const STOP: &str = "stop-snapshot";
const UNREAD: &str = r#"java.lang.NullPointerException: Cannot read the array length because "<parameter1>" is null"#;
const ABANDONED: &str = r#"java.lang.NullPointerException: Cannot invoke "io.debezium.pipeline.source.snapshot.incremental.DataCollection.getId()" because the return value of "io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext.currentDataCollectionId()" is null"#;
const NEW_TRANSACTION: &str = "SELECT (CASE pg_is_in_recovery() WHEN 't' THEN NULL::xid8 ELSE pg_current_xact_id() END) AS txid";
const CURRENT_SNAPSHOT: &str = "SELECT pg_current_snapshot()::text";

#[derive(Default)]
pub struct Incremental {
    pub window: Option<Window>,
    chunk: Option<String>,
    paused: bool,
    rejoin: bool,
    closed: bool,
    awaiting: bool,
    scanned: u64,
}

struct Watermark {
    id: String,
    table: String,
    strategy: Watermarks,
    opened: String,
    request: String,
}

impl Incremental {
    pub fn is_ready(&self, queue: &Queue) -> bool {
        (self.window.is_none() || self.rejoin)
            && !self.paused
            && !self.awaiting
            && !queue.tables.is_empty()
    }

    fn expects(&self, id: &str) -> bool {
        self.chunk.as_deref().is_some_and(|chunk| id.starts_with(chunk))
    }

    fn unexpected(&self, mark: &str, id: &str) {
        let expected = self.chunk.as_deref().unwrap_or("null");
        tracing::info!(
            "Received request to {mark} window with id = '{id}', expected = '{expected}', request ignored"
        );
    }
}

impl Watermark {
    fn new(config: &Config, id: &str, request: &Request) -> Option<Self> {
        let (schema, name) = config.watermark_table()?;
        let signal = Some(&*request.signal).filter(|signal| !signal.is_empty());
        let signal = signal.map(|signal| format!(r#""correlationId": {}, "#, json!(signal)));
        Some(Self {
            id: escape_literal(&format!("{id}-open")),
            table: qualified(schema, name),
            strategy: config.watermarks,
            opened: String::new(),
            request: format!(
                r#"{}"dataCollectionId": {}"#,
                signal.unwrap_or_default(),
                json!(request.name())
            ),
        })
    }

    fn statement(&mut self, mark: Mark, id: &str) -> String {
        let Self { table, request, .. } = self;
        match mark {
            Mark::Open => {
                self.opened = format!(r#""openWindowTimestamp": "{}""#, now());
                let data = format!("{{{}, {request}}}", self.opened);
                self.insert(&self.id, mark, &data)
            }
            Mark::Close if self.strategy == Watermarks::InsertDelete => {
                format!("DELETE FROM {table} WHERE id = {}", self.id)
            }
            Mark::Close => {
                let opened = &self.opened;
                let data =
                    format!(r#"{{{opened}, "closeWindowTimestamp": "{}", {request}}}"#, now());
                self.insert(&escape_literal(&format!("{id}-close")), mark, &data)
            }
        }
    }

    fn insert(&self, id: &str, mark: Mark, data: &str) -> String {
        let (kind, data) = (escape_literal(mark.name()), escape_literal(data));
        format!("INSERT INTO {} VALUES ({id}, {kind}, {data})", self.table)
    }
}

async fn emit(
    client: &mut Client,
    config: &Config,
    watermark: &mut Watermark,
    mark: Mark,
    id: &str,
) -> Result<(), Error> {
    let retries = config.signals.emit_retries;
    for attempt in 1.. {
        let error = match write(client, config, &watermark.statement(mark, id)).await {
            Ok(()) if attempt > 1 => {
                tracing::debug!("Operation succeeded after {} retry attempt(s)", attempt - 1);
                return Ok(());
            }
            Ok(()) => return Ok(()),
            Err(error) if attempt > retries => return Err(Error::Watermark(mark, Box::new(error))),
            Err(error) => error,
        };
        let cause: &dyn std::error::Error = &error;
        tracing::info!(
            error = cause,
            "Operation failed with exception, will try and auto heal (if configured); attempt #{attempt} out of {retries}"
        );
        tracing::info!("Closing JDBC connection and re-connecting");
        client.__private_api_close();
        if let Err(error) = reconnect(config).await.map(|fresh| *client = fresh) {
            let cause: &dyn std::error::Error = &error;
            tracing::info!(
                error = cause,
                "Auto heal of Operation failed with exception, will retry later; attempt #{attempt} out of {retries}"
            );
            sleep(Duration::from_millis(config.signals.emit_backoff.get())).await;
        }
    }
    Ok(())
}

async fn heal(client: &mut Client, config: &Config, lost: bool) -> Result<(), Error> {
    if lost || client.is_closed() {
        *client = reconnect(config).await?;
    }
    Ok(())
}

async fn write(client: &mut Client, config: &Config, statement: &str) -> Result<(), Error> {
    heal(client, config, false).await?;
    Ok(client.batch_execute(statement).await?)
}

async fn current_snapshot(client: &Client) -> Result<Snapshot, Error> {
    let row = client.query_one(CURRENT_SNAPSHOT, &[]).await?;
    let text = row.get::<_, Option<&str>>(0).unwrap_or_default();
    Snapshot::parse(text).ok_or_else(|| {
        Error::Converting(format!("Unable to parse PgCurrentSnapshot result {text}.").into())
    })
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

pub fn signal(change: RowChange<'_>, config: &Config) -> Option<Signal> {
    let (row, deleted) = match change {
        RowChange::Insert(row) => (row, false),
        RowChange::Delete(row) if config.watermarks == Watermarks::InsertDelete => (row, true),
        _ => return None,
    };
    let mut data =
        Tuple::data(row).map(|datum| if let Datum::Text(text) = datum { Some(text) } else { None });
    let [id, kind, text] = [data.next()?, data.next()?, data.next()?];
    if data.next().is_some() {
        tracing::warn!("the signal table must have three columns");
        return None;
    }
    if !deleted {
        return Signal::received(id, kind, text.unwrap_or_default());
    }
    let Some(id) = id else {
        let error = "java.lang.NullPointerException";
        tracing::warn!(error, "Exception while preparing to process the signal");
        return None;
    };
    let id = id.replace("open", "close");
    Signal::received(id.as_str(), Some(Mark::Close.name()), text.unwrap_or_default())
}

fn ignored(id: &str, kind: &str, error: &SignalError) {
    if let SignalError::UnknownType(_) = error {
        tracing::warn!("Signal '{id}' has been received but the type '{kind}' is not recognized");
    } else {
        let cause: &dyn std::error::Error = error;
        tracing::warn!(error = cause, id, kind, "a signal was ignored");
    }
}

async fn notify(
    engine: &mut Engine,
    spot: Spot<'_>,
    queue: &Queue,
    status: Status,
    data: &[(Key, Value<'_>)],
) -> Result<(), Error> {
    let aggregate = Aggregate::Incremental(queue.correlation.as_deref());
    let current = spot.current(queue);
    let carried = (current.entries(), Some(&current));
    Ok(engine.notice(Notice { aggregate, status, data }, carried).await?)
}

async fn notify_listed(
    engine: &mut Engine,
    spot: Spot<'_>,
    queue: &Queue,
    status: Status,
) -> Result<(), Error> {
    if !engine.notifies() {
        return Ok(());
    }
    let names = listed(&queue.tables);
    notify(engine, spot, queue, status, &[(Key::DataCollections, Value::Text(&names))]).await
}

fn keyed(edge: &Edge, classes: &[Class]) -> String {
    let classes = classes.iter().chain(repeat(&Class::Text));
    listed(edge.iter().zip(classes).map(|(value, class)| Shown(value.as_deref(), class)))
}

async fn notify_chunk(
    engine: &mut Engine,
    spot: Spot<'_>,
    queue: &Queue,
    filled: &Filled,
    scanned: u64,
    size: u64,
) -> Result<(), Error> {
    let (Some(request), Some(position)) = (queue.first(), &queue.position) else { return Ok(()) };
    if !engine.notifies() {
        return Ok(());
    }
    let (names, current) = (listed(&queue.tables), request.name());
    let classes = &position.classes;
    let (maximum, last) = (keyed(&position.end, classes), keyed(&filled.end, classes));
    let mut data = ArrayVec::<_, 7>::from_iter([
        (Key::DataCollections, Value::Text(&names)),
        (Key::CurrentCollectionInProgress, Value::Text(&current)),
        (Key::MaximumKey, Value::Text(&maximum)),
        (Key::LastProcessedKey, Value::Text(&last)),
    ]);
    if let Some(rows) = position.rows {
        let chunks = rows.div_ceil(size);
        data.extend([
            (Key::TotalRows, Value::Count(rows)),
            (Key::TotalChunks, Value::Count(chunks)),
            (Key::ChunkIndex, Value::Count(scanned.div_ceil(size).min(chunks))),
        ]);
    }
    notify(engine, spot, queue, Status::InProgress, &data).await
}

async fn finish(
    engine: &mut Engine,
    spot: Spot<'_>,
    queue: &mut Queue,
    scanned: &mut u64,
    completion: Completion,
) -> Result<(), Error> {
    if engine.notifies() {
        let (names, current) = (listed(&queue.tables), queue.first().map(Request::name));
        let succeeded = completion == Completion::Succeeded;
        let rows = queue.position.as_ref().and_then(|position| position.rows).filter(|_| succeeded);
        let mut data = ArrayVec::<_, 5>::from_iter([
            (Key::DataCollections, Value::Text(&names)),
            (Key::ScannedCollection, Value::Text(current.as_deref().unwrap_or_default())),
            (Key::TotalRowsScanned, Value::Count(*scanned)),
            (Key::Status, Value::Text(completion.name())),
        ]);
        data.extend(rows.map(|rows| (Key::TotalRows, Value::Count(rows))));
        notify(engine, spot, queue, Status::TableScanCompleted, &data).await?;
    }
    let snapshot = &engine.meters().snapshot;
    if completion == Completion::Succeeded {
        if let Some(request) = queue.first() {
            snapshot.finished(&request.name(), *scanned);
        }
        *scanned = 0;
    }
    queue.skip();
    if queue.tables.is_empty() {
        snapshot.completed();
        notify(engine, spot, queue, Status::Completed, &[]).await?;
        queue.correlation = None;
    }
    Ok(())
}

async fn read_first(
    catalog: &mut Catalog<'_, '_>,
    queue: &mut Queue,
    relations: &mut Relations,
) -> Result<Option<(usize, Filled)>, Error> {
    let size = catalog.config.chunk_size;
    let Queue { tables, position, resumed, changed, .. } = queue;
    let Some(request) = tables.front() else { return Ok(None) };
    let (schema, name) = request.names().ok_or(Error::NoTable)?;
    let found = relations.find(schema, name).filter(|_| position.is_some());
    let place = if let Some(place) = found {
        place
    } else {
        let table = catalog.current(schema, name).await?;
        if position.is_none() {
            identity::toastable(catalog.client, &[(schema, name)]).await?;
        }
        relations.put(table)
    };
    let table = relations.at(place);
    let chunk = Chunk::describe(catalog.client, request, table, catalog.filters.filters_columns())?;
    if let Some(current) = position.as_mut() {
        current.classes = chunk.classes(false);
    } else {
        let end = chunk.last_edge().await?;
        let rows = match &end {
            Some(end) => chunk.total(end).await,
            _ => None,
        };
        let classes = chunk.classes(end.is_some());
        let last = resumed.take().map(|((last, _), _)| last);
        (*position, *changed) = (end.map(|end| Position { last, end, rows, classes }), true);
    }
    let Some(Position { last, end, .. }) = position else { return Ok(None) };
    if let Some(last) = last {
        chunk.fits(last)?;
        chunk.fits(end)?;
    }
    let filled = chunk.between(last.as_ref(), end).read(size).await?;
    Ok(filled.map(|filled| (place, filled)))
}

async fn read_next(
    catalog: &mut Catalog<'_, '_>,
    spot: Spot<'_>,
    queue: &mut Queue,
    scanned: &mut u64,
    (relations, window): (&mut Relations, &mut Option<Window>),
) -> Result<Option<(usize, Filled)>, Error> {
    while let Some(table) = queue.first().map(Request::name) {
        let merging = window.as_ref().is_some_and(|window| !window.is_empty());
        let completion = match read_first(catalog, queue, relations).await {
            Ok(Some((place, filled))) => {
                *scanned += filled.rows.len() as u64;
                catalog.engine.meters().snapshot.scanned(&table, *scanned);
                let size = u64::from(catalog.config.chunk_size.get());
                notify_chunk(catalog.engine, spot, queue, &filled, *scanned, size).await?;
                return Ok(Some((place, filled)));
            }
            Ok(None) if queue.position.is_none() => Completion::Empty,
            Ok(None) if merging => {
                tracing::warn!(
                    error = UNREAD,
                    "Error while executing incremental snapshot for table '{table}', skipping and continuing streaming"
                );
                *window = None;
                finish(catalog.engine, spot, queue, scanned, Completion::SqlException).await?;
                return Ok(None);
            }
            Ok(None) => Completion::Succeeded,
            Err(Error::NoTable) => {
                unknown_schema(catalog, queue.first()).await;
                Completion::UnknownSchema
            }
            Err(error) if error.ends_read() => return Err(error),
            Err(error) if error.skips_table() => {
                if queue.position.is_some() {
                    *window = None;
                }
                skipped(queue.first(), &error);
                Completion::failed(&error)
            }
            Err(error) => return Err(error),
        };
        if matches!(completion, Completion::Succeeded | Completion::Empty) {
            tracing::info!(table, "the incremental snapshot of a table is complete");
        }
        finish(catalog.engine, spot, queue, scanned, completion).await?;
    }
    Ok(None)
}

async fn unknown_schema(catalog: &Catalog<'_, '_>, request: Option<&Request>) {
    let Some(request) = request else { return };
    let tables = captured_tables(catalog.client, catalog.filters).await;
    let tables = tables.unwrap_or_else(|error| {
        let cause: &dyn std::error::Error = &error;
        tracing::warn!(error = cause, "the captured tables were not read for the log line below");
        Vec::new()
    });
    let known = names(&known(&tables)).join(", ");
    tracing::info!(
        "Schema not found for table '{request}', known tables [{known}]. Will attempt to retrieve this schema"
    );
    let exists = match request.names() {
        Some((schema, table)) => {
            relation(catalog.client, schema, table).await.map(|found| found.is_some())
        }
        None => Ok(false),
    };
    let cause = match exists {
        Ok(true) => r#"java.lang.NullPointerException: Cannot invoke "io.debezium.relational.Table.id()" because "table" is null"#.to_owned(),
        Ok(false) => format!(
            "io.debezium.DebeziumException: Failed to populate table with schema for {request}"
        ),
        Err(error) => format!("io.debezium.DebeziumException: {error}"),
    };
    tracing::warn!(error = cause, "Schema retrieval failed due to an exception for {request}");
}

pub(crate) fn known(tables: &[Row]) -> Vec<(&str, &str)> {
    let mut known = tables.iter().map(|row| (row.get(1), row.get(2))).collect::<Vec<_>>();
    known.sort_unstable();
    let hashes = known.iter().map(|(schema, table)| java_hash(format_args!("{schema}.{table}")));
    let hashes = hashes.map(Result::unwrap_or_default).collect::<Vec<_>>();
    table_ids(&hashes, |left, right| table_id(known[left]).cmp(table_id(known[right])))
        .map(|at| known[at])
        .collect()
}

fn table_id<'a>((schema, table): (&'a str, &'a str)) -> impl Iterator<Item = u16> + 'a {
    schema.encode_utf16().chain(".".encode_utf16()).chain(table.encode_utf16())
}

fn names(known: &[(&str, &str)]) -> Vec<String> {
    known.iter().map(|(schema, table)| format!("{schema}.{table}")).collect()
}

fn expand<'a>(
    stops: impl IntoIterator<Item = Option<&'a Patterns>>,
    names: &'a [String],
) -> Vec<&'a str> {
    let mut expanded = Vec::new();
    for tables in stops {
        let all = tables.is_none().then(|| names.iter().map(String::as_str));
        let found = tables.into_iter().flat_map(|tables| tables.expand(names));
        for name in found.chain(all.into_iter().flatten()) {
            if !expanded.contains(&name) {
                expanded.push(name);
            }
        }
    }
    expanded
}

fn table_names(name: &str) -> Option<(Option<Box<str>>, Box<str>)> {
    let Ok(parsed) = TableId::parse(name) else {
        tracing::warn!("Unable to parse table identifier from {name}. Skipping it.");
        return None;
    };
    Some(match parsed.names() {
        Some((schema, table)) => (Some(schema.into()), table.into()),
        None => (None, parsed.to_string().into()),
    })
}

fn skipped(request: Option<&Request>, error: &Error) {
    let table = request.map(Request::name).unwrap_or_default();
    let surrogate = request.is_some_and(|request| request.surrogate.is_some());
    match *error {
        Error::NoKey => tracing::warn!(
            "Incremental snapshot for table '{table}' skipped because the table has no primary keys"
        ),
        Error::NoColumn(..) => tracing::warn!(
            error = format!("java.lang.IllegalArgumentException: {error}"),
            "Error while executing incremental snapshot for table '{table}', skipping and continuing streaming"
        ),
        Error::RowSize => tracing::warn!(
            error = format!("org.apache.kafka.connect.errors.ConnectException: {error}"),
            "Error while executing incremental snapshot for table '{table}', skipping and continuing streaming"
        ),
        Error::KeyLength(found, keys) if found > keys => tracing::warn!(
            error = if surrogate {
                format!("java.lang.IndexOutOfBoundsException: Index: {keys}, Size: {keys}")
            } else {
                format!(
                    "java.lang.IndexOutOfBoundsException: Index {keys} out of bounds for length {keys}"
                )
            },
            "Error while executing incremental snapshot for table '{table}', skipping and continuing streaming"
        ),
        _ => {
            let cause: &dyn std::error::Error = error;
            tracing::warn!(
                error = cause,
                table,
                "the incremental snapshot of a table was given up"
            );
        }
    }
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn read_chunk(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let Self { config, filters, client, engine, hypertables, state } = self;
        let Positioned { link, saved, offset, held, transaction, .. } = state;
        let spot = Spot { offset: *offset, held: *held, transaction };
        let queue = &mut saved.queue;
        let incremental = &mut progress.incremental;
        incremental.rejoin = false;
        if let (Some(window), Some(position)) = (&mut incremental.window, &mut queue.position) {
            position.last = Some(take(&mut window.end));
            queue.changed = true;
        }
        let (scanned, kept) = (&mut incremental.scanned, &mut incremental.window);
        let relations = &mut progress.tables;
        let Some(request) = queue.first() else { return Ok(()) };
        let id = Uuid::now_v7().to_string();
        let mut watermark = Watermark::new(config, &id, request);
        let read = async {
            if let Some(watermark) = &mut watermark {
                emit(client, config, watermark, Mark::Open, &id).await?;
            }
            let low = if config.read_only { Some(current_snapshot(client).await?) } else { None };
            let mut catalog = Catalog::new(client, config, filters, engine, hypertables);
            let filled = read_next(&mut catalog, spot, queue, scanned, (relations, kept)).await?;
            let close = match (&mut watermark, low) {
                (Some(watermark), _) => {
                    emit(client, config, watermark, Mark::Close, &id).await?;
                    Close::Signal
                }
                (None, Some(low)) => {
                    Close::Transactions(Bounds { low, high: current_snapshot(client).await? })
                }
                (None, None) => Close::Position(current_lsn(client).await?),
            };
            Ok::<_, Error>(filled.map(|filled| (filled, close)))
        };
        let attendance = Attendance::new(config, link, progress.stop);
        match attendance.unless_stopped(Box::pin(read)).await {
            Err(error) if error.skips_table() => {
                progress.incremental.window = None;
                let queue = &mut saved.queue;
                skipped(queue.first(), &error);
                if !queue.tables.is_empty() {
                    let scanned = &mut progress.incremental.scanned;
                    finish(engine, spot, queue, scanned, Completion::failed(&error)).await?;
                }
                if let Err(error) = heal(client, config, error.is_lost()).await {
                    let cause: &dyn std::error::Error = &error;
                    tracing::warn!(error = cause, "the catalog connection was not opened again");
                }
                let opened = !matches!(error, Error::Watermark(Mark::Open, _));
                if let Some(watermark) = watermark.as_mut().filter(|_| opened)
                    && !queue.tables.is_empty()
                {
                    match emit(client, config, watermark, Mark::Close, &id).await {
                        Ok(()) => progress.incremental.awaiting = true,
                        Err(error) => {
                            let cause: &dyn std::error::Error = &error;
                            tracing::error!(error = cause, "Failed to close window after error");
                        }
                    }
                }
            }
            read => {
                if let Some(((place, filled), close)) = read?.flatten() {
                    let table = (place, progress.tables.at(place));
                    match &mut progress.incremental.window {
                        Some(window) => window.merge(close, filled, table, config),
                        window => *window = Some(Window::new(close, filled, table, config)),
                    }
                }
            }
        }
        progress.incremental.chunk = Some(id);
        self.reach(progress, self.state.offset.processed).await
    }

    pub(super) async fn reach(
        &mut self,
        progress: &mut Progress<'_>,
        lsn: Lsn,
    ) -> Result<(), Error> {
        if progress.incremental.window.as_ref().is_some_and(|window| window.closes_at(lsn)) {
            let offset = self.state.offset;
            self.release(progress, &offset).await?;
            progress.incremental.closed &= !progress.draining();
        }
        Ok(())
    }

    pub(super) async fn prepare(&mut self) -> Result<(), Error> {
        if self.config.read_only && !self.state.saved.queue.tables.is_empty() {
            self.client.batch_execute(NEW_TRANSACTION).await?;
        }
        Ok(())
    }

    pub(super) async fn witness(
        &mut self,
        progress: &mut Progress<'_>,
        offset: &Offset,
    ) -> Result<bool, Error> {
        let window = progress.incremental.window.as_mut();
        let seen = window.zip(offset.xid).is_some_and(|(window, xid)| window.sees(xid));
        if !seen {
            return Ok(true);
        }
        let released = self.release(progress, offset).await?;
        if released {
            self.advance(progress).await?;
        }
        Ok(released)
    }

    pub(super) fn settles(&self, progress: &Progress<'_>) -> bool {
        let window = progress.incremental.window.as_ref();
        window.and_then(|window| window.settles(self.state.offset.xid)).is_some()
    }

    pub(super) async fn settle(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let offset = self.state.offset;
        loop {
            let Some(window) = progress.incremental.window.as_mut() else { return Ok(()) };
            let Some(passed) = window.settles(offset.xid) else { return Ok(()) };
            let previous = window.take_bounds();
            if !self.release(progress, &offset).await? {
                return Ok(());
            }
            self.advance(progress).await?;
            let current = progress.incremental.window.as_ref().and_then(Window::bounds);
            if passed || current != previous.as_ref() {
                return Ok(());
            }
        }
    }

    async fn release(
        &mut self,
        progress: &mut Progress<'_>,
        offset: &Offset,
    ) -> Result<bool, Error> {
        let Some(mut window) = progress.incremental.window.take() else { return Ok(true) };
        progress.incremental.closed = true;
        if self.state.saved.queue.tables.is_empty() {
            if !window.is_empty() {
                let chunk = progress.incremental.chunk.as_deref().unwrap_or("null");
                tracing::warn!(
                    error = ABANDONED,
                    "Action snapshot-window-close failed. The signal {chunk}-close may not have been processed."
                );
                window.abandon();
                progress.incremental.window = Some(window);
                progress.incremental.rejoin = true;
            }
            return Ok(true);
        }
        let config = self.config;
        let Progress { tables, origin, stop, .. } = progress;
        let table = tables.at_mut(window.place);
        if window.rows(table, config).next().is_some() {
            timescale::refresh(&mut self.hypertables, self.engine, &mut table.channel).await?;
        }
        let table = &*table;
        for row in window.rows(table, config) {
            if stop.is_cancelled() {
                return Ok(false);
            }
            let offset = Offset { micros: Utc::now().timestamp_micros(), ..*offset };
            let source = origin.mark(Source::new(config, table.names(), &offset));
            let source = Source { snapshot: SnapshotRecord::Incremental, ..source };
            self.send(stop, &table.channel, Change::Read(row), source, None).await?;
        }
        let queue = &mut self.state.saved.queue;
        if let Some(position) = &mut queue.position {
            position.last = Some(window.end).filter(|end| !end.is_empty());
        }
        queue.changed = true;
        Ok(true)
    }

    pub(super) async fn signal(
        &mut self,
        progress: &mut Progress<'_>,
        offset: &Offset,
        signal: Signal,
    ) -> Result<bool, Error> {
        match signal.action() {
            Ok(Action::Window(Mark::Close)) => {
                if progress.incremental.expects(signal.id()) {
                    progress.incremental.awaiting = false;
                    let ended = self.state.saved.queue.tables.is_empty();
                    let released = self.release(progress, offset).await?;
                    if released {
                        if ended {
                            tracing::info!("Skipping read chunk because snapshot is not running");
                        }
                        self.advance(progress).await?;
                    }
                    return Ok(released);
                }
                progress.incremental.unexpected("close", signal.id());
            }
            Ok(Action::Window(Mark::Open)) => {
                let incremental = &mut progress.incremental;
                if !incremental.expects(signal.id()) {
                    incremental.unexpected("open", signal.id());
                } else if let Some(window) = incremental.window.as_mut() {
                    window.open();
                }
            }
            Ok(Action::Block(blocking)) => progress.blocking.push(blocking),
            Ok(Action::Log(message)) => tracing::info!(?offset, "{message}"),
            Ok(Action::Changes) => self.change_schema(progress, &signal).await?,
            Ok(Action::Stop(_)) if self.state.saved.queue.tables.is_empty() => {}
            Ok(_) => {
                let queue = &mut self.state.saved.queue;
                queue.signals.push_back(signal);
                queue.changed = true;
                self.advance(progress).await?;
            }
            Err(error) => ignored(signal.id(), &signal.kind, &error),
        }
        Ok(true)
    }

    pub(super) async fn advance(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        self.obey(progress).await?;
        if progress.incremental.is_ready(&self.state.saved.queue) {
            self.read_chunk(progress).await?;
        }
        Ok(())
    }

    pub(super) async fn obey(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let mut at = 0;
        while let Some(signal) = self.state.saved.queue.signals.get(at) {
            let Incremental { window, paused, rejoin, closed, .. } = &progress.incremental;
            if signal.kind == STOP {
                if (window.is_some() && !*rejoin) || (*paused && !*closed) {
                    at += 1;
                    continue;
                }
                if !self.stop(progress).await? {
                    return Ok(());
                }
                at = 0;
                continue;
            }
            let action = signal.action();
            if let Ok(Action::Execute(execute)) = &action
                && !self.enqueue(progress.stop, execute, at).await?
            {
                return Ok(());
            }
            let Self { engine, state, .. } = self;
            let Positioned { saved, offset, held, transaction, .. } = state;
            let spot = Spot { offset: *offset, held: *held, transaction };
            let queue = &mut saved.queue;
            let Incremental { window, paused, rejoin, .. } = &mut progress.incremental;
            match action {
                Ok(Action::Pause) if !*paused && !queue.tables.is_empty() => {
                    (*paused, *rejoin) = (true, false);
                    engine.meters().snapshot.paused();
                    notify_listed(engine, spot, queue, Status::Paused).await?;
                }
                Ok(Action::Resume) if *paused && !queue.tables.is_empty() => {
                    (*paused, *rejoin) = (false, window.is_some());
                    engine.meters().snapshot.resumed();
                    notify_listed(engine, spot, queue, Status::Resumed).await?;
                }
                _ => {}
            }
            queue.signals.remove(at);
            (queue.changed, at) = (true, 0);
        }
        progress.incremental.closed = false;
        Ok(())
    }

    async fn stop(&mut self, progress: &mut Progress<'_>) -> Result<bool, Error> {
        let captured = if self.state.saved.queue.tables.is_empty() {
            None
        } else {
            let Some(tables) = self.known(progress.stop).await? else { return Ok(false) };
            Some(tables)
        };
        let Self { engine, state, .. } = self;
        let Positioned { saved, offset, held, transaction, .. } = state;
        let spot = Spot { offset: *offset, held: *held, transaction };
        let queue = &mut saved.queue;
        let signals = take(&mut queue.signals).into_iter();
        let (stops, kept): (VecDeque<_>, _) = signals.partition(|signal| signal.kind == STOP);
        (queue.signals, queue.changed) = (kept, true);
        let Some(captured) = captured else {
            tracing::warn!("No active incremental snapshot, stop ignored");
            queue.correlation = None;
            return Ok(true);
        };
        let names = names(&known(&captured));
        let stops = stops.iter().filter_map(|signal| match signal.action() {
            Ok(Action::Stop(tables)) => Some(tables),
            _ => None,
        });
        let stops = stops.collect::<Vec<_>>();
        let expanded = expand(stops.iter().map(Option::as_ref), &names);
        if let Some(Err(unparsed)) =
            expanded.iter().map(|name| identifier_parts(name)).find(Result::is_err)
        {
            return Err(Error::TableName(unparsed.to_string().into()));
        }
        tracing::info!("Removing '{}' collections from incremental snapshot", listed(&expanded));
        let current = queue.first().map(Request::name);
        let (mut stopped, removed) = queue.stop(&expanded);
        let scanned = &mut progress.incremental.scanned;
        if let Some(current) = current.as_deref().filter(|_| removed) {
            tracing::info!(
                "Removed current collection '{current}' from incremental snapshot collection list."
            );
            engine.meters().snapshot.finished(current, *scanned);
            *scanned = 0;
            stopped.push(current);
            if queue.tables.is_empty() {
                tracing::info!("Incremental snapshot has stopped.");
                engine.meters().snapshot.aborted();
                let names = listed(&stopped);
                notify(
                    engine,
                    spot,
                    queue,
                    Status::Aborted,
                    &[(Key::DataCollections, Value::Text(&names))],
                )
                .await?;
                queue.correlation = None;
            } else {
                tracing::info!(
                    "Advancing to next available collection in the incremental snapshot."
                );
            }
        }
        tracing::info!("Removed collections from incremental snapshot: '{}'", listed(&stopped));
        Ok(true)
    }

    async fn known(&mut self, stop: &CancellationToken) -> Result<Option<Vec<Row>>, Error> {
        let Self { config, filters, client, state, .. } = self;
        let tables = captured_tables(client, filters);
        Self::attend(config, state, stop).unless_stopped(tables).await
    }

    async fn enqueue(
        &mut self,
        stop: &CancellationToken,
        execute: &Execute,
        at: usize,
    ) -> Result<bool, Error> {
        if !self.config.read_only && self.config.signal_table().is_none() {
            tracing::warn!("an incremental snapshot needs signal.data.collection");
            return Ok(true);
        }
        let Some(tables) = self.known(stop).await? else { return Ok(false) };
        let Self { engine, state, .. } = self;
        let Positioned { saved, offset, held, transaction, .. } = state;
        let spot = Spot { offset: *offset, held: *held, transaction };
        let (known, queue) = (known(&tables), &mut saved.queue);
        let names = names(&known);
        let expanded = expand([Some(execute.tables())], &names);
        let conditions = expanded.iter().map(|name| execute.condition(name));
        let conditions = match conditions.collect::<Result<Vec<_>, _>>() {
            Ok(conditions) => conditions,
            Err(error) => {
                let cause: &dyn std::error::Error = &error;
                let id = queue.signals.get(at).map_or("null", Signal::id);
                tracing::warn!(
                    error = cause,
                    "Action execute-snapshot failed. The signal {id} may not have been processed."
                );
                return Ok(true);
            }
        };
        let correlation = queue.signals.get(at).and_then(Signal::correlation);
        let signal = correlation.unwrap_or_default();
        let started = queue.tables.is_empty();
        queue.correlation = correlation.map(Into::into);
        for (name, condition) in expanded.into_iter().zip(conditions) {
            let Some((schema, table)) = table_names(name) else { continue };
            queue.tables.push_back(Request {
                schema,
                table,
                condition: condition.map(Into::into),
                surrogate: execute.surrogate.as_deref().map(Into::into),
                signal: signal.into(),
            });
        }
        if started {
            let snapshot = &engine.meters().snapshot;
            snapshot.started();
            snapshot.determined(queue.tables.iter().map(Request::name));
            notify_listed(engine, spot, queue, Status::Started).await?;
            notify_listed(engine, spot, queue, Status::DataCollectionsResolved).await?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use rivule_signal::{Action, Signal};

    use super::{Incremental, Queue, Request, expand, table_names};

    fn stop(data: &str) -> Option<rivule_signal::Patterns> {
        let action = Signal::new("1", "stop-snapshot", data).and_then(|signal| signal.action());
        let Ok(Action::Stop(tables)) = action else { unreachable!() };
        tables
    }

    #[test]
    fn a_pause_left_from_a_stopped_snapshot_holds_the_next_one() {
        let mut queue = Queue::default();
        let paused = Incremental { paused: true, ..Incremental::default() };
        assert!(!paused.is_ready(&queue));
        queue.tables.push_back(Request {
            schema: Some("s".into()),
            table: "a".into(),
            condition: None,
            surrogate: None,
            signal: "1".into(),
        });
        assert!(!paused.is_ready(&queue));
        assert!(Incremental::default().is_ready(&queue));
        let awaiting = Incremental { awaiting: true, ..Incremental::default() };
        assert!(!awaiting.is_ready(&queue));
    }

    #[test]
    fn drained_stops_expand_to_known_tables_once_or_to_their_literal_name() {
        let names = ["s.c", "s.b", "s.a", "s.d"].map(String::from);
        let stops = [
            stop(r#"{"data-collections":["s.b","s\\.[a-c]"," s.x "]}"#),
            stop(r#"{"data-collections":["s.d","s.b"]}"#),
        ];
        assert_eq!(
            expand(stops.iter().map(Option::as_ref), &names),
            ["s.b", "s.c", "s.a", "s.x", "s.d"]
        );
        let all = [stop(""), stop("")];
        assert_eq!(expand(all.iter().map(Option::as_ref), &names), ["s.c", "s.b", "s.a", "s.d"]);
    }

    #[test]
    fn requested_names_are_parsed_like_java_table_ids() {
        let found = table_names;
        assert_eq!(found("s.a.b"), Some((None, "s.a.b".into())));
        assert_eq!(found("s.my table"), None);
        assert_eq!(found(" s . t "), Some((Some("s".into()), "t".into())));
        assert_eq!(found("s.missing"), Some((Some("s".into()), "missing".into())));
        assert_eq!(found("\"S\".\"T\""), Some((Some("S".into()), "T".into())));
        assert_eq!(found("lonely"), Some((None, "lonely".into())));
        assert_eq!(found("d.\"s\".t"), Some((None, "d.s.t".into())));
        assert_eq!(found("\"open"), None);
    }
}
