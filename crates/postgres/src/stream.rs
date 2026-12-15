use std::collections::HashMap;
use std::io::Write;
use std::time::{Duration, Instant};

use pg_walstream::{CancellationToken, Lsn};
use rivule_core::Operation;

use super::connector::{Connector, Positioned};
use super::error::Error;
use super::event::{Change, Emitter, Source};
use super::offset::Resume;
use super::pgoutput::{Frame, Message, Relation, Tuple};
use super::table::{Row, Table};

#[derive(Default)]
struct Origin {
    name: String,
    lsn: Lsn,
}

struct Progress {
    tables: HashMap<u32, Table>,
    origin: Origin,
    resume: Resume,
    open: bool,
    saved: Instant,
}

#[derive(Clone, Copy)]
enum RowChange<'a> {
    Insert(Tuple<'a>),
    Update(Option<Tuple<'a>>, Tuple<'a>),
    Delete(Tuple<'a>),
    Truncate,
}

impl<W: Write> Connector<'_, W, Positioned> {
    pub async fn stream(mut self, stop: &CancellationToken) -> Result<(), Error> {
        let start = self.state.offset.processed.0;
        let options =
            [("proto_version", "1"), ("publication_names", self.config.publication.as_str())];
        self.replication.start_replication_async(&self.config.slot, start, &options).await?;
        let mut progress = Progress {
            tables: HashMap::new(),
            origin: Origin::default(),
            resume: Resume::Live,
            open: false,
            saved: Instant::now(),
        };
        loop {
            let bytes = match self.replication.get_copy_data_async(stop).await {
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
                    self.checkpoint(&mut progress, reply).await?;
                    if self.client.is_closed() {
                        return Err(Error::Disconnected);
                    }
                }
            }
        }
        self.checkpoint(&mut progress, true).await
    }

    async fn apply(
        &mut self,
        progress: &mut Progress,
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
                self.out.flush()?;
                self.checkpoint(progress, false).await
            }
            Message::Origin { lsn, name } => {
                progress.origin.name.clear();
                progress.origin.name.push_str(name);
                progress.origin.lsn = lsn;
                Ok(())
            }
            Message::Relation(relation) => self.define(progress, &relation).await,
            Message::Insert { relation, new } => {
                self.change(progress, lsn, relation, RowChange::Insert(new))
            }
            Message::Update { relation, old, new } => {
                self.change(progress, lsn, relation, RowChange::Update(old, new))
            }
            Message::Delete { relation, old } => {
                self.change(progress, lsn, relation, RowChange::Delete(old))
            }
            Message::Truncate(relations) if !self.config.skips(Operation::Truncate) => relations
                .ids()
                .try_for_each(|relation| self.change(progress, lsn, relation, RowChange::Truncate)),
            Message::Truncate(_) | Message::Other => Ok(()),
        }
    }

    async fn define(&self, progress: &mut Progress, relation: &Relation<'_>) -> Result<(), Error> {
        if self.filters.table(relation.schema, relation.name) {
            let table = self.catalog().relation(relation).await?;
            progress.tables.insert(relation.id, table);
        } else {
            progress.tables.remove(&relation.id);
        }
        Ok(())
    }

    fn change(
        &mut self,
        progress: &mut Progress,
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
        let source = Source::new(config, table, &self.state.offset)
            .with_origin(&progress.origin.name, progress.origin.lsn);
        Emitter { out: &mut self.out, table, source, tombstones: config.tombstones }.emit(change)
    }

    async fn checkpoint(&mut self, progress: &mut Progress, force: bool) -> Result<(), Error> {
        let interval = Duration::from_millis(self.config.flush_interval_ms);
        if !force && progress.saved.elapsed() < interval {
            return Ok(());
        }
        progress.saved = Instant::now();
        self.out.flush()?;
        self.state.offset.save(&self.config.offsets)?;
        let position = self.state.offset.processed.0;
        Ok(self.replication.send_standby_status_update(position, position, position, false).await?)
    }
}
