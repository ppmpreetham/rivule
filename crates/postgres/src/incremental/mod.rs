mod chunk;
mod queue;
mod window;

use chrono::{SecondsFormat, Utc};
use pg_walstream::{CancellationToken, Lsn};
use postgres_protocol::escape::escape_literal;
use rivule_core::{Change, SnapshotRecord};
use rivule_signal::{Action, Execute, Mark, Signal};
use serde_json::json;
use tokio_postgres::Row;
use uuid::Uuid;

use self::chunk::{Chunk, Filled};
use self::queue::{Position, Request};
use self::window::Window;
use super::catalog::{Catalog, captured_tables, current_lsn, qualified};
use super::config::{Config, Watermarks};
use super::connector::{Connector, Positioned};
use super::error::Error;
use super::offset::Offset;
use super::pgoutput::{Datum, Tuple};
use super::source::Source;
use super::stream::{Attendance, Progress, RowChange};

pub use self::queue::Queue;

#[derive(Default)]
pub struct Incremental {
    pub window: Option<Window>,
    paused: bool,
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
            opened: format!(r#""openWindowTimestamp": "{}""#, now()),
            request: format!(
                r#"{}"dataCollectionId": {}"#,
                signal.unwrap_or_default(),
                json!(request.name())
            ),
        })
    }

    fn open(&self) -> String {
        self.insert(&self.id, Mark::Open, &format!("{{{}, {}}}", self.opened, self.request))
    }

    fn close(&self, id: &str) -> String {
        if self.strategy == Watermarks::InsertDelete {
            return format!("DELETE FROM {} WHERE id = {}", self.table, self.id);
        }
        let Self { opened, request, .. } = self;
        let data = format!(r#"{{{opened}, "closeWindowTimestamp": "{}", {request}}}"#, now());
        self.insert(&escape_literal(&format!("{id}-close")), Mark::Close, &data)
    }

    fn insert(&self, id: &str, mark: Mark, data: &str) -> String {
        let (kind, data) = (escape_literal(mark.name()), escape_literal(data));
        format!("INSERT INTO {} VALUES ({id}, {kind}, {data})", self.table)
    }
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

fn ignored(id: &str, kind: &str, error: &rivule_signal::Error) {
    let cause: &dyn std::error::Error = error;
    tracing::warn!(error = cause, id, kind, "a signal was ignored");
}

async fn read_first(
    catalog: &mut Catalog<'_>,
    Queue { tables, position, changed, .. }: &mut Queue,
) -> Result<Option<Filled>, Error> {
    let size = catalog.config.chunk_size;
    let Some(request) = tables.front() else { return Ok(None) };
    let chunk = Chunk::describe(catalog, request).await?;
    let keys = chunk.keys();
    if position.as_ref().is_none_or(|position| position.keys != keys) {
        let end = chunk.last_edge().await?;
        (*position, *changed) = (end.map(|end| Position { keys, last: None, end }), true);
    }
    match position {
        Some(Position { last, end, .. }) => chunk.between(last.as_ref(), end).read(size).await,
        None => Ok(None),
    }
}

async fn read_next(catalog: &mut Catalog<'_>, queue: &mut Queue) -> Result<Option<Filled>, Error> {
    while let Some(table) = queue.first().map(Request::name) {
        match read_first(catalog, queue).await {
            Ok(None) => tracing::info!(table, "the incremental snapshot of a table is complete"),
            Err(error) if error.skips_table() => skipped(&table, &error),
            read => return read,
        }
        queue.skip();
    }
    Ok(None)
}

fn skipped(table: &str, error: &Error) {
    let cause: &dyn std::error::Error = error;
    tracing::warn!(error = cause, table, "the incremental snapshot of a table was given up");
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn read_chunk(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        let Self { config, filters, client, engine, state } = self;
        let Positioned { link, saved, .. } = state;
        let confirmed = saved.offset.processed;
        let queue = &mut saved.queue;
        let Some(request) = queue.first() else { return Ok(()) };
        let id = Uuid::now_v7().to_string();
        let watermark = Watermark::new(config, &id, request);
        let read = async {
            if let Some(watermark) = &watermark {
                client.batch_execute(&watermark.open()).await?;
            }
            let mut catalog = Catalog { client, config, filters, engine };
            let filled = read_next(&mut catalog, queue).await?;
            let until = match &watermark {
                Some(watermark) => {
                    client.batch_execute(&watermark.close(&id)).await?;
                    None
                }
                None => Some(current_lsn(client).await?),
            };
            Ok::<_, Error>(filled.map(|filled| Window::new(id, until, filled, config)))
        };
        let attendance = Attendance::new(config, link, confirmed, progress.stop);
        match attendance.unless_stopped(Box::pin(read)).await {
            Err(error) if error.skips_table() => {
                skipped(&saved.queue.first().map(Request::name).unwrap_or_default(), &error);
                saved.queue.skip();
            }
            window => progress.incremental.window = window?.flatten(),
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
        let Some(window) = progress.incremental.window.take() else { return Ok(true) };
        let config = self.config;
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
                    return self.release(progress, offset).await;
                }
            }
            Ok(Action::Window(Mark::Open)) => {}
            Ok(Action::Log(message)) => tracing::info!(?offset, "{message}"),
            Ok(_) => {
                let queue = &mut self.state.saved.queue;
                queue.signals.push_back(signal);
                queue.changed = true;
            }
            Err(error) => ignored(&signal.id, &signal.kind, &error),
        }
        Ok(true)
    }

    pub(super) async fn obey(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        while let Some(signal) = self.state.saved.queue.signals.front() {
            let action = signal.action();
            if let Ok(Action::Execute(execute)) = &action
                && !self.enqueue(progress.stop, execute).await?
            {
                return Ok(());
            }
            let queue = &mut self.state.saved.queue;
            let Incremental { window, paused } = &mut progress.incremental;
            match action {
                Ok(Action::Stop(tables)) => {
                    let stops =
                        |name: &str| tables.as_ref().is_none_or(|tables| tables.matches(name));
                    if queue.remove(stops) {
                        *window = None;
                    }
                    *paused &= !queue.tables.is_empty();
                }
                Ok(Action::Pause) => *paused = !queue.tables.is_empty(),
                Ok(Action::Resume) => *paused = false,
                _ => {}
            }
            queue.signals.pop_front();
            queue.changed = true;
        }
        Ok(())
    }

    async fn enqueue(
        &mut self,
        stop: &CancellationToken,
        execute: &Execute,
    ) -> Result<bool, Error> {
        let Self { config, filters, client, state, .. } = self;
        if !config.read_only && config.signal_table().is_none() {
            tracing::warn!("an incremental snapshot needs signal.data.collection");
            return Ok(true);
        }
        let tables = captured_tables(client, filters);
        let tables = Self::attend(config, state, stop).unless_stopped(tables).await;
        let Some(tables) = tables? else { return Ok(false) };
        let name = |row: &Row| format!("{}.{}", row.get::<_, &str>(1), row.get::<_, &str>(2));
        let queue = &mut state.saved.queue;
        let signal = queue.signals.front().map(|signal| &*signal.id).unwrap_or_default();
        for at in execute.select(&tables, name) {
            let row = &tables[at];
            queue.tables.push_back(Request {
                schema: row.get::<_, &str>(1).into(),
                table: row.get::<_, &str>(2).into(),
                condition: execute.condition(&name(row)).map(Into::into),
                surrogate: execute.surrogate.as_deref().map(Into::into),
                signal: signal.into(),
            });
        }
        Ok(true)
    }
}
