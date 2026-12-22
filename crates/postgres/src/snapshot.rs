use std::pin::pin;

use chrono::Utc;
use futures_util::{StreamExt, TryStreamExt, future};
use pg_walstream::{Lsn, PgReplicationConnection, ReplicationSlotOptions, SlotType};
use rivule_core::{Change, SnapshotRecord};
use rivule_engine::{Aggregate, Engine, Key, Notice, Status, Value};
use tokio::time::Instant;
use tokio_postgres::{SimpleQueryMessage, SimpleQueryRow};

use super::catalog::{
    captured_tables, confirmed_lsn, current_lsn, current_xid, has_rows, table_name,
};
use super::config::{Config, Policy, Reads};
use super::connector::{Connected, Connector, Link, Positioned};
use super::error::Error;
use super::notice::{Completion, java_set, listed};
use super::offset::{Offset, Saved};
use super::pgoutput::Tuple;
use super::source::Source;
use super::table::{Row, Table};

const DEFERRABLE: &str = "BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE";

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

struct Held {
    table: Table,
    row: SimpleQueryRow,
    snapshot: SnapshotRecord,
}

async fn send(
    engine: &mut Engine,
    config: &Config,
    offset: &Offset,
    table: &Table,
    row: &SimpleQueryRow,
    snapshot: SnapshotRecord,
) -> Result<(), Error> {
    let source = Source { snapshot, ..Source::new(config, table.names(), offset) };
    let row = Row { table, config, tuple: Tuple::Row(row), old: None };
    engine.emit(&table.channel, Change::Read(row), source, None).await?;
    Ok(())
}

async fn release(
    engine: &mut Engine,
    config: &Config,
    offset: &Offset,
    held: Option<Held>,
) -> Result<(), Error> {
    let Some(Held { table, row, snapshot }) = held else { return Ok(()) };
    send(engine, config, offset, &table, &row, snapshot).await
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
        let state = Positioned::new(saved, link);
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
        initial(self.engine, Status::Started, &[]).await?;
        let read = self.read_tables(exported, offset).await;
        let status = if read.is_ok() { Status::Completed } else { Status::Aborted };
        let notified = initial(self.engine, status, &[]).await;
        read.and(notified)
    }

    async fn read_tables(&mut self, exported: Option<&str>, offset: &Offset) -> Result<(), Error> {
        let begin = exported.map_or_else(
            || DEFERRABLE.into(),
            |id| format!("BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{id}'"),
        );
        self.client.batch_execute(&begin).await?;
        let mut tables = captured_tables(&self.client, &self.filters).await?;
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
        tables.retain(|row| !self.filters.is_signal(row.get(1), row.get(2)));
        let names = named(&tables);
        let progress = java_set(&names);
        let mut filled = Vec::with_capacity(tables.len());
        for row in &tables {
            filled.push(has_rows(&self.client, row.get(1), row.get(2)).await?);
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
                let table = self.catalog().table(row.get(0), row.get(1), row.get(2)).await?;
                let place = Place { first: index == 0, last: Some(index) == last };
                self.read(table, &place, offset, &mut held).await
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
        self.engine.flush().await?;
        Ok(self.client.batch_execute("COMMIT").await?)
    }

    async fn read(
        &mut self,
        table: Table,
        place: &Place,
        offset: &Offset,
        held: &mut Option<Held>,
    ) -> Result<u64, Error> {
        let Self { config, client, engine, .. } = self;
        let rows = client.simple_query_raw(&table.select()).await?;
        let mut rows = pin!(
            rows.try_filter(|message| future::ready(matches!(message, SimpleQueryMessage::Row(_))))
                .peekable()
        );
        let mut scanned = 0;
        let mut kept = None;
        while let Some(message) = rows.try_next().await? {
            let last = rows.as_mut().peek().await.is_none();
            let SimpleQueryMessage::Row(row) = message else { continue };
            scanned += 1;
            let snapshot = marker(place, &Place { first: scanned == 1, last });
            if scanned == 1 {
                release(engine, config, offset, held.take()).await?;
            }
            if last {
                kept = Some((row, snapshot));
            } else {
                send(engine, config, offset, &table, &row, snapshot).await?;
            }
        }
        if let Some((row, snapshot)) = kept {
            *held = Some(Held { table, row, snapshot });
        }
        Ok(scanned)
    }
}
