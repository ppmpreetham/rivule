use std::borrow::Cow;
use std::mem::take;
use std::pin::pin;

use chrono::Utc;
use futures_util::{StreamExt, TryStreamExt, future};
use pg_walstream::{Lsn, PgReplicationConnection, ReplicationSlotOptions, SlotType};
use regex::RegexSet;
use rivule_core::{Change, SnapshotRecord};
use rivule_engine::{Aggregate, Engine, Key, Notice, Status, Value};
use rivule_signal::{Blocking, Select};
use tokio::time::Instant;
use tokio_postgres::error::SqlState;
use tokio_postgres::{SimpleColumn, SimpleQueryMessage, SimpleQueryRow};

use super::catalog::{
    Catalog, captured_tables, confirmed_lsn, current_lsn, current_xid, has_rows, table_name,
};
use super::config::{Config, Policy, Reads, patterns_of};
use super::connector::{Connected, Connector, Link, Positioned};
use super::error::Error;
use super::notice::{Completion, java_set, listed};
use super::offset::{Offset, Saved};
use super::pgoutput::Tuple;
use super::source::Source;
use super::stream::{Attendance, Progress};
use super::table::{Column, Row, Table};
use super::validation::validate;

const DEFERRABLE: &str = "BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE";
const UNLIMITED: &str = "SET LOCAL statement_timeout = 0";
const FATAL: [SqlState; 3] =
    [SqlState::ADMIN_SHUTDOWN, SqlState::CANNOT_CONNECT_NOW, SqlState::UNDEFINED_TABLE];

#[derive(Clone, Copy)]
pub enum Scope<'s> {
    Captured,
    Requested(&'s Blocking, bool),
}

impl<'s> Scope<'s> {
    fn select(self, table: &str) -> Select<'s> {
        match self {
            Self::Captured => Select::Columns,
            Self::Requested(blocking, _) => blocking.select(table),
        }
    }

    fn patterns(self) -> Result<Option<RegexSet>, Error> {
        let Self::Requested(blocking, _) = self else { return Ok(None) };
        Ok(Some(patterns_of(blocking.tables())?))
    }

    const fn is_consistent(self) -> bool {
        !matches!(self, Self::Requested(_, false))
    }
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
    start: Lsn,
    exported: Option<String>,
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

fn only(mut chars: impl Iterator<Item = char>, char: char) -> char {
    match (chars.next(), chars.next()) {
        (Some(only), None) => only,
        _ => char,
    }
}

fn fold(char: char) -> char {
    let upper = only(char.to_uppercase(), char);
    only(upper.to_lowercase(), upper)
}

fn same(left: &str, right: &str) -> bool {
    left.chars().map(fold).eq(right.chars().map(fold))
}

fn pick<'n>(columns: &[Column], names: &[&'n str]) -> Result<Box<[Option<usize>]>, &'n str> {
    let mut picks = vec![None; columns.len()];
    for (at, name) in names.iter().enumerate() {
        let owner = columns.iter().rposition(|column| same(&column.name, name)).ok_or(*name)?;
        if let Some(pick) = picks.get_mut(owner) {
            *pick = Some(at);
        }
    }
    Ok(picks.into())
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
    let row = Row { table, config, tuple, old: None };
    engine.emit(&table.channel, Change::Read(row), source, None).await?;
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

async fn initial(
    engine: &mut Engine,
    status: Status,
    data: &[(Key, Value<'_>)],
) -> Result<(), Error> {
    Ok(engine.notice(Notice { aggregate: Aggregate::Initial, status, data }).await?)
}

impl<'c> Connector<'c, Connected> {
    pub async fn position(
        mut self,
        last: &'c mut Option<Saved>,
    ) -> Result<Option<Connector<'c, Positioned<'c>>>, Error> {
        validate(&self.client, self.config, &self.filters).await?;
        let Policy { reads, streams, recovers } = self.config.policy();
        let resumes = reads != Reads::Always;
        let stored = if last.is_none() { self.engine.load::<Saved>().await? } else { None };
        let saved = last.as_ref().or(stored.as_ref()).map(|saved| saved.offset);
        if !streams {
            if reads != Reads::Never && !(resumes && saved.is_some()) {
                let start = current_lsn(&self.client).await?;
                self.first_offset(Slot { start, exported: None }).await?;
            } else {
                self.skipped().await?;
            }
            return Ok(None);
        }
        let mut replication = self.replicate().await?;
        let confirmed = confirmed_lsn(&self.client, &self.config.slot).await?;
        let lost = saved.and_then(|offset| match confirmed {
            Some(slot) if slot <= offset.processed => None,
            Some(slot) => Some(Error::SlotAhead { slot, offset: offset.processed }),
            None => Some(Error::NoSlot(self.config.slot.as_str().into())),
        });
        let saved = match lost {
            None => saved.filter(|_| resumes),
            Some(error) if recovers => {
                tracing::warn!(%error, "changes are lost, the tables are read again if configured");
                *last = None;
                self.engine.commit(&None::<Offset>).await?;
                None
            }
            Some(error) => return Err(error),
        };
        let kept = saved.and_then(|_| last.take().or(stored));
        let (queue, transaction) =
            kept.map(|kept| (kept.queue, kept.transaction)).unwrap_or_default();
        let offset = match (saved, confirmed) {
            (Some(offset), _) => {
                self.skipped().await?;
                offset
            }
            (None, Some(start)) => self.first_offset(Slot { start, exported: None }).await?,
            (None, None) => {
                let slot = self.create_slot(&mut replication).await.map_err(Error::setup)?;
                self.first_offset(slot).await?
            }
        };
        let Self { config, filters, client, engine, .. } = self;
        let saved = last.insert(Saved { offset, queue, transaction });
        let link = Link { connection: replication, reported: Instant::now() };
        let state = Positioned::new(saved, link, confirmed.is_none());
        Ok(Some(Connector { config, filters, client, engine, state }))
    }

    async fn first_offset(&mut self, slot: Slot) -> Result<Offset, Error> {
        let xid = current_xid(&self.client).await?;
        let offset = Offset::starting(slot.start, xid, Utc::now().timestamp_micros());
        if self.config.policy().reads == Reads::Never {
            self.skipped().await?;
        } else {
            self.snapshot(slot.exported.as_deref(), &offset).await?;
        }
        self.engine.commit(&offset).await?;
        Ok(offset)
    }

    async fn skipped(&mut self) -> Result<(), Error> {
        initial(self.engine, Status::Skipped, &[]).await?;
        Ok(self.engine.flush().await?)
    }

    async fn create_slot(&self, replication: &mut PgReplicationConnection) -> Result<Slot, Error> {
        let options =
            ReplicationSlotOptions { snapshot: Some("export".into()), ..Default::default() };
        let created = replication
            .create_replication_slot_with_options_async(
                &self.config.slot,
                SlotType::Logical,
                Some("pgoutput"),
                &options,
            )
            .await?;
        let start = created.get_value(0, 1).ok_or(Error::Malformed)?.parse()?;
        Ok(Slot { start, exported: created.get_value(0, 2) })
    }

    async fn snapshot(&mut self, exported: Option<&str>, offset: &Offset) -> Result<(), Error> {
        let begin = exported.map_or(Cow::Borrowed(DEFERRABLE), |id| {
            format!("BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{id}'").into()
        });
        self.catalog().snapshot(&begin, Scope::Captured, offset).await
    }
}

impl Catalog<'_> {
    pub async fn snapshot(
        &mut self,
        begin: &str,
        scope: Scope<'_>,
        offset: &Offset,
    ) -> Result<(), Error> {
        initial(self.engine, Status::Started, &[]).await?;
        let read = match self.read_tables(begin, scope, offset).await {
            Ok(()) => self.client.batch_execute("COMMIT").await.map_err(Error::from),
            Err(error) => {
                if let Err(cause) = self.client.batch_execute("ROLLBACK").await {
                    tracing::warn!(%cause, "the snapshot transaction was not rolled back");
                }
                Err(error)
            }
        };
        let read = match read {
            Ok(()) if self.engine.until_beat().is_some() => self.beat().await,
            read => read,
        };
        let status = if read.is_ok() { Status::Completed } else { Status::Aborted };
        let notified = initial(self.engine, status, &[]).await;
        read.and(notified)
    }

    pub async fn beat(&mut self) -> Result<(), Error> {
        self.engine.beat().await?;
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
    ) -> Result<(), Error> {
        let requested = scope.patterns()?;
        self.client.batch_execute(begin).await?;
        let mut tables = captured_tables(self.client, self.filters).await?;
        if let Some(requested) = &requested {
            tables.retain(|row| {
                let (schema, table) = (row.get::<_, &str>(1), row.get::<_, &str>(2));
                requested.is_match(&format!("{schema}.{table}"))
            });
        }
        let notifies = self.engine.notifies();
        let named = |tables: &[_]| {
            if notifies { tables.iter().map(table_name).collect() } else { Vec::new() }
        };
        let mut names = named(&tables);
        let captured = listed(&names);
        if notifies {
            names.sort_unstable();
            let resolved = listed(&names);
            let data = [(Key::DataCollections, Value::Text(&resolved))];
            initial(self.engine, Status::DataCollectionsResolved, &data).await?;
        }
        tables.retain(|row| {
            !self.filters.is_signal(row.get(1), row.get(2))
                && scope.select(&table_name(row)) != Select::Skipped
        });
        let names = named(&tables);
        let progress = java_set(&names);
        let mut filled = Vec::with_capacity(tables.len());
        for row in &tables {
            let custom = matches!(scope.select(&table_name(row)), Select::Statement(_));
            let unchecked = custom || !scope.is_consistent();
            filled.push(unchecked || has_rows(self.client, row.get(1), row.get(2)).await?);
        }
        let last = filled.iter().rposition(|&rows| rows);
        let mut held = None;
        for (index, (row, rows)) in tables.iter().zip(filled).enumerate() {
            let current = Value::Text(names.get(index).map_or("", String::as_str));
            let data = [
                (Key::CurrentCollectionInProgress, current),
                (Key::DataCollections, Value::Text(&progress)),
            ];
            initial(self.engine, Status::InProgress, &data).await?;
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
                    initial(self.engine, Status::TableScanCompleted, &data).await?;
                    return Err(error);
                }
                read => read?,
            };
            let data = [
                (Key::ScannedCollection, current),
                (Key::DataCollections, Value::Text(&captured)),
                (Key::TotalRowsScanned, Value::Count(scanned)),
                (Key::Status, Value::Text(Completion::Succeeded.name())),
            ];
            initial(self.engine, Status::TableScanCompleted, &data).await?;
        }
        let held = held.map(|held| Held { snapshot: SnapshotRecord::Last, ..held });
        release(self.engine, self.config, offset, held).await?;
        Ok(self.engine.flush().await?)
    }

    async fn read(
        &mut self,
        table: Table,
        select: Select<'_>,
        place: &Place,
        offset: &Offset,
        held: &mut Option<Held>,
    ) -> Result<u64, Error> {
        let Self { config, client, engine, .. } = self;
        let statement = match select {
            Select::Statement(statement) => Cow::Borrowed(statement),
            Select::Columns | Select::Skipped => Cow::Owned(table.select()),
        };
        let rows = client.simple_query_raw(&statement).await?;
        let mut rows = pin!(
            rows.try_filter(|message| {
                future::ready(matches!(
                    message,
                    SimpleQueryMessage::Row(_) | SimpleQueryMessage::RowDescription(_)
                ))
            })
            .peekable()
        );
        let (mut scanned, mut picks, mut kept) = (0, None, None);
        while let Some(message) = rows.try_next().await? {
            let last = rows.as_mut().peek().await.is_none();
            let row = match message {
                SimpleQueryMessage::RowDescription(columns)
                    if matches!(select, Select::Statement(_)) =>
                {
                    let names = columns.iter().map(SimpleColumn::name).collect::<Vec<_>>();
                    let picked = pick(&table.columns, &names);
                    let unknown = |name: &str| Error::NoColumn(name.into(), (&*table.id).into());
                    picks = Some(picked.map_err(unknown)?);
                    continue;
                }
                SimpleQueryMessage::Row(row) => row,
                _ => continue,
            };
            scanned += 1;
            let snapshot = marker(place, &Place { first: scanned == 1, last });
            if scanned == 1 {
                release(engine, config, offset, held.take()).await?;
            }
            if last {
                kept = Some((row, snapshot));
            } else {
                send(engine, config, offset, &table, tuple(&row, &picks), snapshot).await?;
            }
        }
        if let Some((row, snapshot)) = kept {
            *held = Some(Held { table, row, picks, snapshot });
        }
        Ok(scanned)
    }
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn block(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        for blocking in take(&mut progress.blocking) {
            let Self { config, filters, client, engine, state } = self;
            let Positioned { offset, link, saved, isolated, .. } = state;
            let offset = Offset { micros: Utc::now().timestamp_micros(), ..*offset };
            let begin = format!("{}; {UNLIMITED}", if *isolated { DEFERRABLE } else { "BEGIN" });
            let mut catalog = Catalog { client, config, filters, engine };
            let read = catalog.snapshot(&begin, Scope::Requested(&blocking, *isolated), &offset);
            let attendance = Attendance::new(config, link, saved.offset.processed, progress.stop);
            match attendance.unless_stopped(Box::pin(read)).await {
                Ok(Some(())) => {}
                Ok(None) => return Ok(()),
                Err(error @ (Error::Engine(_) | Error::Stopped)) => return Err(error),
                Err(error) => {
                    let cause: &dyn std::error::Error = &error;
                    tracing::warn!(
                        error = cause,
                        "Error while executing requested blocking snapshot."
                    );
                }
            }
            self.checkpoint(progress.stop, true).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::SnapshotRecord;

    use super::{Column, Place, marker, pick, same};

    fn column(name: &str) -> Column {
        Column { name: name.into(), label: None, visible: true, field: None, mapping: None }
    }

    #[test]
    fn a_select_statement_is_matched_by_column_name() {
        let columns = ["id", "v", "w"].map(column);
        assert_eq!(pick(&columns, &["V", "id", "x"]), Err("x"));
        let picked = pick(&columns, &["V", "id", "v"]);
        assert_eq!(picked.as_deref(), Ok(&[Some(1), Some(2), None][..]));
        let shadowed = pick(&["a", "A"].map(column), &["a"]);
        assert_eq!(shadowed.as_deref(), Ok(&[None, Some(0)][..]));
        assert!(same("ID", "id") && !same("Straße", "STRASSE") && !same("ab", "a"));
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
