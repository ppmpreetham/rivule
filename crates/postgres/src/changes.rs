use std::collections::HashMap;
use std::error::Error as Cause;
use std::hash::{BuildHasher, RandomState};

use hashbrown::HashTable;
use rivule_core::TableChange;
use rivule_signal::{Error as SignalError, Signal};

use super::connector::{Connector, Positioned};
use super::error::Error;
use super::stream::Progress;
use super::table::Table;

#[derive(Default)]
pub struct Relations {
    tables: Vec<Table>,
    places: HashTable<usize>,
    hasher: RandomState,
    streamed: HashMap<u32, usize>,
}

impl Relations {
    pub fn get(&self, relation: u32) -> Option<&Table> {
        self.place(relation).map(|place| self.at(place))
    }

    pub fn place(&self, relation: u32) -> Option<usize> {
        self.streamed.get(&relation).copied()
    }

    pub fn at(&self, place: usize) -> &Table {
        &self.tables[place]
    }

    pub fn at_mut(&mut self, place: usize) -> &mut Table {
        &mut self.tables[place]
    }

    pub fn find(&self, schema: &str, name: &str) -> Option<usize> {
        let Self { tables, places, hasher, .. } = self;
        let named = |&at: &usize| tables[at].names() == (schema, name);
        places.find(hasher.hash_one((schema, name)), named).copied()
    }

    pub fn put(&mut self, table: Table) -> usize {
        if let Some(at) = self.find(table.names().0, table.names().1) {
            self.tables[at] = table;
            return at;
        }
        let Self { tables, places, hasher, .. } = self;
        let at = tables.len();
        let hash = |&at: &usize| hasher.hash_one(tables[at].names());
        places.insert_unique(hasher.hash_one(table.names()), at, hash);
        tables.push(table);
        at
    }

    pub fn define(&mut self, relation: u32, table: Option<Table>) {
        match table {
            Some(table) => {
                let place = self.put(table);
                self.streamed.insert(relation, place);
            }
            None => drop(self.streamed.remove(&relation)),
        }
    }

    pub const fn len(&self) -> usize {
        self.tables.len()
    }
}

impl Connector<'_, Positioned<'_>> {
    pub(super) async fn change_schema(
        &mut self,
        progress: &mut Progress<'_>,
        signal: &Signal,
    ) -> Result<(), Error> {
        match self.apply_changes(progress, signal).await {
            Err(error @ (Error::Query(_) | Error::Engine(_) | Error::Unmatched(_))) => {
                return Err(error);
            }
            Err(Error::Signal(SignalError::Missing(field))) => tracing::warn!(
                "Table changes signal '{}' has arrived but the requested field '{field}' is missing from data",
                signal.id()
            ),
            Err(error) => tracing::warn!(
                error = &error as &dyn Cause,
                "Action {} failed. The signal {} may not have been processed.",
                signal.kind,
                signal.id()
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
                signal.id()
            );
            let (Some(table), Some((schema, name))) = (table, id.names()) else { continue };
            if !self.filters.table(schema, name)? {
                return Err(Error::NoTable);
            }
            let table = self.catalog().listed(schema, name, table).await?;
            progress.tables.put(table);
        }
        Ok(())
    }

    pub(super) async fn reread(&mut self, progress: &mut Progress<'_>) -> Result<(), Error> {
        for at in 0..progress.tables.len() {
            let (schema, name) = progress.tables.at(at).names();
            match self.catalog().current(schema, name).await {
                Ok(table) => drop(progress.tables.put(table)),
                Err(Error::NoTable) => tracing::warn!(
                    "Refresh of {schema}.{name} was requested but the table no longer exists"
                ),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::Type;
    use rivule_engine::Channel;

    use super::Relations;
    use crate::table::Table;

    fn table(schema: &str, name: &str, keys: &[usize]) -> Table {
        Table {
            id: format!("{schema}.{name}").into(),
            dot: schema.len(),
            columns: Box::default(),
            keys: keys.into(),
            signals: false,
            channel: Channel {
                shape: 0,
                table: None,
                database: None,
                slot: 0,
                topic: "t".into(),
                key: None,
                row: Type::Struct.into(),
                key_header: None,
                chunk: None,
            },
        }
    }

    #[test]
    fn one_definition_per_table_id_serves_every_relation_and_the_chunks_like_java() {
        let mut relations = Relations::default();
        relations.define(7, Some(table("s", "t", &[0])));
        relations.define(8, Some(table("s", "t", &[1])));
        let at = relations.find("s", "t").expect("stored once");
        assert_eq!(relations.len(), 1);
        assert_eq!(relations.place(7), Some(at));
        assert_eq!(relations.get(7).map(|table| &*table.keys), Some(&[1][..]));
        assert_eq!(relations.put(table("s", "t", &[2])), at);
        assert_eq!(relations.get(8).map(|table| &*table.keys), Some(&[2][..]));
        relations.define(8, None);
        assert!(relations.get(8).is_none() && relations.get(7).is_some());
    }

    #[test]
    fn a_signal_definition_waits_for_a_table_not_streamed_yet_until_a_relation_replaces_it() {
        let mut relations = Relations::default();
        let at = relations.put(table("s", "later", &[3]));
        assert!(relations.get(9).is_none());
        assert_eq!(&*relations.at(at).keys, [3]);
        relations.define(9, Some(table("s", "later", &[0])));
        assert_eq!(relations.place(9), Some(at));
        assert_eq!(relations.get(9).map(|table| &*table.keys), Some(&[0][..]));
    }

    #[test]
    fn ids_are_compared_by_their_parts_not_by_the_dotted_text() {
        let mut relations = Relations::default();
        let first = relations.put(table("a.b", "c", &[]));
        let second = relations.put(table("a", "b.c", &[]));
        assert_ne!(first, second);
        assert_eq!(relations.find("a", "b.c"), Some(second));
        assert_eq!(relations.find("a.b", "c"), Some(first));
    }
}
