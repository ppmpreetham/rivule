use std::pin::pin;

use chrono::Utc;
use futures_util::{StreamExt, TryStreamExt, future};
use pg_walstream::{Lsn, PgReplicationConnection, ReplicationSlotOptions, SlotType};
use rivule_core::{Change, SnapshotRecord};
use tokio_postgres::SimpleQueryMessage;

use super::catalog::{
    captured_tables, confirmed_lsn, current_lsn, current_xid, has_rows, qualified, quoted,
};
use super::config::{Policy, Reads};
use super::connector::{Connected, Connector, Positioned};
use super::error::Error;
use super::offset::Offset;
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

impl<'c> Connector<'c, Connected> {
    pub async fn position(
        mut self,
        last: &mut Option<Offset>,
    ) -> Result<Option<Connector<'c, Positioned>>, Error> {
        let Policy { reads, streams, recovers } = self.config.policy();
        let resumes = last.is_some() || reads != Reads::Always;
        let saved = match *last {
            None => self.engine.load::<Offset>().await?,
            last => last,
        };
        if !streams {
            if reads != Reads::Never && !(resumes && saved.is_some()) {
                let start = current_lsn(&self.client).await?;
                self.first_offset(Slot { start, exported: None }).await?;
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
        let offset = match (saved, confirmed) {
            (Some(offset), _) => offset,
            (None, Some(start)) => self.first_offset(Slot { start, exported: None }).await?,
            (None, None) => {
                let slot = self.create_slot(&mut replication).await.map_err(Error::setup)?;
                self.first_offset(slot).await?
            }
        };
        let Self { config, filters, client, engine, .. } = self;
        let state = Positioned { offset, saved: offset, replication };
        Ok(Some(Connector { config, filters, client, engine, state }))
    }

    async fn first_offset(&mut self, slot: Slot) -> Result<Offset, Error> {
        let xid = current_xid(&self.client).await?;
        let offset = Offset::starting(slot.start, xid, Utc::now().timestamp_micros());
        if self.config.policy().reads != Reads::Never {
            self.snapshot(slot.exported.as_deref(), &offset).await?;
        }
        self.engine.commit(&offset).await?;
        Ok(offset)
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
        let begin = exported.map_or_else(
            || DEFERRABLE.into(),
            |id| format!("BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{id}'"),
        );
        self.client.batch_execute(&begin).await?;
        let tables = captured_tables(&self.client, &self.filters).await?;
        let mut filled = Vec::with_capacity(tables.len());
        for (index, row) in tables.iter().enumerate() {
            if has_rows(&self.client, row.get(1), row.get(2)).await? {
                filled.push((index == 0, row));
            }
        }
        for (index, (first, row)) in filled.iter().enumerate() {
            let table = self.catalog().table(row.get(0), row.get(1), row.get(2)).await?;
            let place = Place { first: *first, last: index + 1 == filled.len() };
            self.read(&table, &place, offset).await?;
        }
        self.engine.flush().await?;
        Ok(self.client.batch_execute("COMMIT").await?)
    }

    async fn read(&mut self, table: &Table, place: &Place, offset: &Offset) -> Result<(), Error> {
        let Self { config, client, engine, .. } = self;
        let columns = table
            .columns
            .iter()
            .map(|column| quoted(&column.name))
            .reduce(|list, column| list + ", " + &column)
            .unwrap_or_default();
        let query = format!("SELECT {columns} FROM {}", qualified(&table.schema, &table.name));
        let rows = client.simple_query_raw(&query).await?;
        let mut rows = pin!(
            rows.try_filter(|message| future::ready(matches!(message, SimpleQueryMessage::Row(_))))
                .peekable()
        );
        let source = Source::new(config, table.names(), offset);
        let mut first = true;
        while let Some(message) = rows.try_next().await? {
            let last = rows.as_mut().peek().await.is_none();
            if let SimpleQueryMessage::Row(row) = &message {
                let source = Source { snapshot: marker(place, &Place { first, last }), ..source };
                let row = Row { table, config, tuple: Tuple::Row(row), old: None };
                engine.emit(&table.channel, Change::Read(row), source).await?;
            }
            first = false;
        }
        Ok(())
    }
}
