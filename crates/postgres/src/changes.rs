use std::collections::HashMap;
use std::error::Error as Cause;

use rivule_core::TableChange;
use rivule_signal::{Error as SignalError, Signal};

use super::connector::{Connector, Positioned};
use super::error::Error;
use super::stream::Progress;
use super::table::Table;

#[derive(Default)]
pub struct Relations {
    tables: HashMap<u32, Table>,
    listed: HashMap<u32, Table>,
}

impl Relations {
    pub fn get(&self, relation: u32) -> Option<&Table> {
        self.tables.get(&relation)
    }

    pub fn get_mut(&mut self, relation: u32) -> Option<&mut Table> {
        self.tables.get_mut(&relation)
    }

    pub fn define(&mut self, relation: u32, table: Option<Table>) {
        self.listed.remove(&relation);
        match table {
            Some(table) => drop(self.tables.insert(relation, table)),
            None => drop(self.tables.remove(&relation)),
        }
    }

    pub fn restore(&mut self, picks: impl Fn(&Table) -> bool) {
        let restored = self.listed.extract_if(|_, table| picks(table));
        self.tables.extend(restored);
    }

    fn named(&self, schema: &str, name: &str) -> Vec<u32> {
        let tables = self.tables.iter().filter(|(_, table)| table.names() == (schema, name));
        let mut relations = tables.map(|(&relation, _)| relation).collect::<Vec<_>>();
        relations.sort_unstable();
        relations
    }

    fn list(&mut self, relation: u32, table: Table) {
        if let Some(defined) = self.tables.insert(relation, table) {
            self.listed.entry(relation).or_insert(defined);
        }
    }
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn change_schema(
        &mut self,
        progress: &mut Progress<'_>,
        signal: &Signal,
    ) -> Result<(), Error> {
        match self.apply_changes(progress, signal).await {
            Err(error @ (Error::Query(_) | Error::Engine(_))) => return Err(error),
            Err(Error::Signal(SignalError::Missing(field))) => tracing::warn!(
                "Table changes signal '{}' has arrived but the requested field '{field}' is missing from data",
                signal.id
            ),
            Err(error) => tracing::warn!(
                error = &error as &dyn Cause,
                "Action {} failed. The signal {} may not have been processed.",
                signal.kind,
                signal.id
            ),
            Ok(()) => {}
        }
        Ok(())
    }

    async fn apply_changes(
        &mut self,
        progress: &mut Progress<'_>,
        signal: &Signal,
    ) -> Result<(), Error> {
        for TableChange { id, table, .. } in &signal.changes()? {
            tracing::info!(
                "Executing schema change for table '{id}' requested by signal '{}'",
                signal.id
            );
            let (Some(table), Some((schema, name))) = (table, id.names()) else { continue };
            if !self.filters.table(schema, name) {
                return Err(Error::NoTable);
            }
            for relation in progress.tables.named(schema, name) {
                let table = self.catalog().listed(schema, name, table).await?;
                progress.tables.list(relation, table);
            }
        }
        Ok(())
    }
}
