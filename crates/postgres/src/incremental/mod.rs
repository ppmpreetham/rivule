mod chunk;
mod queue;
mod window;

use std::time::Duration;

use arrayvec::ArrayVec;
use chrono::{SecondsFormat, Utc};
use pg_walstream::{CancellationToken, Lsn};
use postgres_protocol::escape::escape_literal;
use rivule_core::{Change, SnapshotRecord, java_hash};
use rivule_engine::{Aggregate, Engine, Key, Notice, Status, Value};
use rivule_signal::{Action, Error as SignalError, Execute, Mark, Patterns, Signal};
use serde_json::json;
use tokio::time::sleep;
use tokio_postgres::{Client, Row};
use uuid::Uuid;

use self::chunk::{Chunk, Filled};
use self::queue::{Edge, Position, Request};
use self::window::Window;
use super::catalog::{Catalog, captured_tables, current_lsn, qualified, reconnect};
use super::changes::Relations;
use super::config::{Config, Watermarks};
use super::connector::{Connector, Positioned};
use super::error::Error;
use super::notice::{Completion, listed, table_ids};
use super::offset::Offset;
use super::pgoutput::{Datum, Tuple};
use super::source::Source;
use super::stream::{Attendance, Progress, RowChange};
use super::timescale;

pub use self::queue::Queue;

const STOP: &str = "stop-snapshot";

#[derive(Default)]
pub struct Incremental {
    pub window: Option<Window>,
    paused: bool,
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
        self.window.is_none() && !self.paused && !queue.tables.is_empty()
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
            Ok(()) => return Ok(()),
            Err(error) if attempt > retries => return Err(Error::Watermark(mark, Box::new(error))),
            Err(error) => error,
        };
        let cause: &dyn std::error::Error = &error;
        tracing::info!(
            error = cause,
            attempt,
            retries,
            "a watermark was not written, reconnecting"
        );
        if let Err(error) = reconnect(config).await.map(|fresh| *client = fresh) {
            let cause: &dyn std::error::Error = &error;
            tracing::info!(error = cause, attempt, retries, "the reconnection failed");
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
        Tuple::data(row).map(|datum| if let Datum::Text(text) = datum { text } else { "" });
    let [id, kind, text] = [data.next()?, data.next()?, data.next()?];
    if data.next().is_some() {
        tracing::warn!("the signal table must have three columns");
        return None;
    }
    let (kind, text) = if deleted { (Mark::Close.name(), "") } else { (kind, text) };
    Signal::new(id, kind, text).inspect_err(|error| ignored(id, kind, error)).ok()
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
    queue: &Queue,
    status: Status,
    data: &[(Key, Value<'_>)],
) -> Result<(), Error> {
    let aggregate = Aggregate::Incremental(queue.correlation.as_deref());
    Ok(engine.notice(Notice { aggregate, status, data }).await?)
}

async fn notify_listed(engine: &mut Engine, queue: &Queue, status: Status) -> Result<(), Error> {
    if !engine.notifies() {
        return Ok(());
    }
    let names = listed(&queue.tables);
    notify(engine, queue, status, &[(Key::DataCollections, Value::Text(&names))]).await
}

fn keyed(edge: &Edge) -> String {
    listed(edge.iter().map(|value| value.as_deref().unwrap_or("<null>")))
}

async fn notify_chunk(
    engine: &mut Engine,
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
    let (maximum, last) = (keyed(&position.end), keyed(&filled.end));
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
    notify(engine, queue, Status::InProgress, &data).await
}

async fn finish(
    engine: &mut Engine,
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
        notify(engine, queue, Status::TableScanCompleted, &data).await?;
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
        notify(engine, queue, Status::Completed, &[]).await?;
        queue.correlation = None;
    }
    Ok(())
}

async fn read_first(
    catalog: &mut Catalog<'_>,
    queue: &mut Queue,
    relations: &mut Relations,
) -> Result<Option<Filled>, Error> {
    let size = catalog.config.chunk_size;
    let notifies = catalog.engine.notifies();
    let Queue { tables, position, changed, .. } = queue;
    let Some(request) = tables.front() else { return Ok(None) };
    let chunk = Chunk::describe(catalog, request).await?;
    let keys = chunk.keys();
    if position.as_ref().is_none_or(|position| position.keys != keys) {
        relations.restore(|table| table.names() == (&request.schema, &request.table));
        let end = chunk.last_edge().await?;
        let rows = match &end {
            Some(end) if notifies => chunk.total(end).await,
            _ => None,
        };
        (*position, *changed) = (end.map(|end| Position { keys, last: None, end, rows }), true);
    }
    let Some(Position { last, end, .. }) = position else { return Ok(None) };
    chunk.between(last.as_ref(), end).read(size).await
}

async fn read_next(
    catalog: &mut Catalog<'_>,
    queue: &mut Queue,
    scanned: &mut u64,
    relations: &mut Relations,
) -> Result<Option<Filled>, Error> {
    while let Some(table) = queue.first().map(Request::name) {
        let completion = match read_first(catalog, queue, relations).await {
            Ok(Some(filled)) => {
                *scanned += filled.rows.len() as u64;
                catalog.engine.meters().snapshot.scanned(&table, *scanned);
                let size = u64::from(catalog.config.chunk_size.get());
                notify_chunk(catalog.engine, queue, &filled, *scanned, size).await?;
                return Ok(Some(filled));
            }
            Ok(None) if queue.position.is_none() => Completion::Empty,
            Ok(None) => Completion::Succeeded,
            Err(error) if error.skips_table() => {
                skipped(&table, &error);
                Completion::failed(&error)
            }
            Err(error) => return Err(error),
        };
        if matches!(completion, Completion::Succeeded | Completion::Empty) {
            tracing::info!(table, "the incremental snapshot of a table is complete");
        }
        finish(catalog.engine, queue, scanned, completion).await?;
    }
    Ok(None)
}

fn known(tables: &[Row]) -> Vec<(&str, &str)> {
    let mut known = tables.iter().map(|row| (row.get(1), row.get(2))).collect::<Vec<_>>();
    known.sort_unstable();
    let hashes = known.iter().map(|(schema, table)| java_hash(format_args!("{schema}.{table}")));
    let hashes = hashes.map(Result::unwrap_or_default).collect::<Vec<_>>();
    table_ids(&hashes).map(|at| known[at]).collect()
}

fn names(known: &[(&str, &str)]) -> Vec<String> {
    known.iter().map(|(schema, table)| format!("{schema}.{table}")).collect()
}

fn stopped(queue: &Queue, tables: Option<&Patterns>, names: &[String]) -> String {
    let stops = |name: &str| tables.is_none_or(|tables| tables.matches(name));
    let current = queue.first().filter(|request| stops(&request.name()));
    let selected =
        tables.map_or_else(|| (0..names.len()).collect(), |tables| tables.select(names, |_| {}));
    let waiting = |name: &&String| {
        current.is_none_or(|current| !current.is(name))
            && queue.tables.iter().skip(1).any(|request| request.is(name))
    };
    let names = selected.into_iter().map(|at| &names[at]).filter(waiting);
    listed(names.map(String::as_str).chain(current.map(Request::name).as_deref()))
}

fn skipped(table: &str, error: &Error) {
    let cause: &dyn std::error::Error = error;
    tracing::warn!(error = cause, table, "the incremental snapshot of a table was given up");
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn read_chunk(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let Self { config, filters, client, engine, hypertables, state } = self;
        let Positioned { link, saved, .. } = state;
        let queue = &mut saved.queue;
        let (scanned, relations) = (&mut progress.incremental.scanned, &mut progress.tables);
        let Some(request) = queue.first() else { return Ok(()) };
        let id = Uuid::now_v7().to_string();
        let mut watermark = Watermark::new(config, &id, request);
        let read = async {
            if let Some(watermark) = &mut watermark {
                emit(client, config, watermark, Mark::Open, &id).await?;
            }
            let mut catalog = Catalog::new(client, config, filters, engine, hypertables);
            let filled = read_next(&mut catalog, queue, scanned, relations).await?;
            let until = match &mut watermark {
                Some(watermark) => {
                    emit(client, config, watermark, Mark::Close, &id).await?;
                    None
                }
                None => Some(current_lsn(client).await?),
            };
            Ok::<_, Error>(filled.map(|filled| (filled, until)))
        };
        let attendance = Attendance::new(config, link, progress.stop);
        match attendance.unless_stopped(Box::pin(read)).await {
            Err(error) if error.skips_table() => {
                let queue = &mut saved.queue;
                skipped(&queue.first().map(Request::name).unwrap_or_default(), &error);
                if !queue.tables.is_empty() {
                    let scanned = &mut progress.incremental.scanned;
                    finish(engine, queue, scanned, Completion::failed(&error)).await?;
                }
                if let Err(error) = heal(client, config, error.is_lost()).await {
                    let cause: &dyn std::error::Error = &error;
                    tracing::warn!(error = cause, "the catalog connection was not opened again");
                }
                if let (Error::Watermark(Mark::Close, _), Some(watermark)) =
                    (&error, &mut watermark)
                    && !queue.tables.is_empty()
                    && let Err(error) = emit(client, config, watermark, Mark::Close, &id).await
                {
                    let cause: &dyn std::error::Error = &error;
                    tracing::error!(error = cause, "the window was not closed after an error");
                }
            }
            read => {
                let read = read?.flatten();
                let window = read.map(|(filled, until)| Window::new(id, until, filled, config));
                progress.incremental.window = window;
            }
        }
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
        }
        Ok(())
    }

    async fn release(
        &mut self,
        progress: &mut Progress<'_>,
        offset: &Offset,
    ) -> Result<bool, Error> {
        let Some(mut window) = progress.incremental.window.take() else { return Ok(true) };
        let config = self.config;
        if window.rows(config).next().is_some() {
            let hypertables = self.hypertables.as_deref_mut();
            timescale::refresh(hypertables, self.engine, &mut window.table.channel).await?;
        }
        for row in window.rows(config) {
            if progress.stop.is_cancelled() {
                return Ok(false);
            }
            let offset = Offset { micros: Utc::now().timestamp_micros(), ..*offset };
            let source = progress.origin.mark(Source::new(config, window.table.names(), &offset));
            let source = Source { snapshot: SnapshotRecord::Incremental, ..source };
            self.send(progress.stop, &window.table.channel, Change::Read(row), source, None)
                .await?;
        }
        let queue = &mut self.state.saved.queue;
        if let Some(position) = &mut queue.position {
            position.last = Some(window.end);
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
                let window = progress.incremental.window.as_ref();
                if window.is_some_and(|window| window.closes_with(&signal.id)) {
                    let released = self.release(progress, offset).await?;
                    if released {
                        self.advance(progress).await?;
                    }
                    return Ok(released);
                }
            }
            Ok(Action::Window(Mark::Open)) => {}
            Ok(Action::Block(blocking)) => progress.blocking.push(blocking),
            Ok(Action::Log(message)) => tracing::info!(?offset, "{message}"),
            Ok(Action::Changes) => self.change_schema(progress, &signal).await?,
            Ok(_) => {
                let queue = &mut self.state.saved.queue;
                queue.signals.push_back(signal);
                queue.changed = true;
                self.advance(progress).await?;
            }
            Err(error) => ignored(&signal.id, &signal.kind, &error),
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
            let Incremental { window, paused, .. } = &progress.incremental;
            if signal.kind == STOP && (window.is_some() || *paused) {
                at += 1;
                continue;
            }
            let action = signal.action();
            let idle = self.state.saved.queue.tables.is_empty();
            let captured = match &action {
                Ok(Action::Execute(execute))
                    if !self.enqueue(progress.stop, execute, at).await? =>
                {
                    return Ok(());
                }
                Ok(Action::Stop(_)) if self.engine.notifies() && !idle => {
                    let Some(tables) = self.known(progress.stop).await? else { return Ok(()) };
                    Some(tables)
                }
                _ => None,
            };
            let Self { engine, state, .. } = self;
            let queue = &mut state.saved.queue;
            let Incremental { paused, scanned, .. } = &mut progress.incremental;
            match action {
                Ok(Action::Stop(tables)) => {
                    let stops =
                        |name: &str| tables.as_ref().is_none_or(|tables| tables.matches(name));
                    let stopped = captured
                        .map(|rows| names(&known(&rows)))
                        .map(|names| stopped(queue, tables.as_ref(), &names));
                    let current = queue.first().map(Request::name);
                    if queue.remove(stops) {
                        if let Some(current) = current {
                            engine.meters().snapshot.finished(&current, *scanned);
                        }
                        *scanned = 0;
                        if queue.tables.is_empty() {
                            engine.meters().snapshot.aborted();
                            let data = [(
                                Key::DataCollections,
                                Value::Text(stopped.as_deref().unwrap_or_default()),
                            )];
                            notify(engine, queue, Status::Aborted, &data).await?;
                            queue.correlation = None;
                        }
                    }
                    *paused &= !queue.tables.is_empty();
                }
                Ok(Action::Pause) if !*paused && !queue.tables.is_empty() => {
                    *paused = true;
                    engine.meters().snapshot.paused();
                    notify_listed(engine, queue, Status::Paused).await?;
                }
                Ok(Action::Resume) if *paused => {
                    *paused = false;
                    engine.meters().snapshot.resumed();
                    notify_listed(engine, queue, Status::Resumed).await?;
                }
                _ => {}
            }
            queue.signals.remove(at);
            (queue.changed, at) = (true, 0);
        }
        Ok(())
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
        let (known, queue) = (known(&tables), &mut state.saved.queue);
        let names = names(&known);
        let signal = queue.signals.get(at).map(|signal| &*signal.id).unwrap_or_default();
        let started = queue.tables.is_empty();
        queue.correlation = Some(signal.into());
        for found in execute.select(&names) {
            let (schema, table) = known[found];
            queue.tables.push_back(Request {
                schema: schema.into(),
                table: table.into(),
                condition: execute.condition(&names[found]).map(Into::into),
                surrogate: execute.surrogate.as_deref().map(Into::into),
                signal: signal.into(),
            });
        }
        if started {
            let snapshot = &engine.meters().snapshot;
            snapshot.started();
            snapshot.determined(queue.tables.iter().map(Request::name));
            notify_listed(engine, queue, Status::Started).await?;
            notify_listed(engine, queue, Status::DataCollectionsResolved).await?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use rivule_signal::{Action, Signal};

    use super::{Queue, Request, stopped};

    fn stop(data: &str) -> Action {
        Signal::new("1", "stop-snapshot", data).and_then(|signal| signal.action()).expect("a stop")
    }

    #[test]
    fn aborted_lists_tables_as_the_signal_expands_them_then_the_current_one() {
        let mut queue = Queue::default();
        for table in ["c", "a", "b", "d"] {
            let (schema, table, signal) = ("s".into(), table.into(), "1".into());
            let request = Request { schema, table, condition: None, surrogate: None, signal };
            queue.tables.push_back(request);
        }
        let names = ["s.c", "s.b", "s.a", "s.d", "s.e"].map(String::from);
        let Action::Stop(tables) = stop(r#"{"data-collections":["s.b","s\\.[a-c]"]}"#) else {
            unreachable!()
        };
        assert_eq!(stopped(&queue, tables.as_ref(), &names), "s.b,s.a,s.c");
        let Action::Stop(tables) = stop("") else { unreachable!() };
        assert_eq!(stopped(&queue, tables.as_ref(), &names), "s.b,s.a,s.d,s.c");
        let Action::Stop(tables) = stop(r#"{"data-collections":["s.d","s.e"]}"#) else {
            unreachable!()
        };
        assert_eq!(stopped(&queue, tables.as_ref(), &names), "s.d");
    }
}
