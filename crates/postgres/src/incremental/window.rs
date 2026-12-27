use std::hash::{BuildHasher, RandomState};

use hashbrown::HashTable;
use pg_walstream::Lsn;
use rivule_core::Row as _;
use tokio_postgres::SimpleQueryRow;

use super::chunk::Filled;
use super::queue::Edge;
use crate::config::Config;
use crate::pgoutput::Tuple;
use crate::table::{Row, Table};

pub struct Window {
    id: String,
    until: Option<Lsn>,
    opened: bool,
    relation: u32,
    pub table: Table,
    rows: Vec<Option<SimpleQueryRow>>,
    pub end: Edge,
    places: HashTable<usize>,
    hasher: RandomState,
}

const fn row<'a>(table: &'a Table, config: &'a Config, row: &'a SimpleQueryRow) -> Row<'a> {
    Row { table, config, tuple: Tuple::Row(row), old: None }
}

impl Window {
    pub fn new(id: String, until: Option<Lsn>, filled: Filled, config: &Config) -> Self {
        let Filled { relation, table, rows, end } = filled;
        let hasher = RandomState::new();
        let mut places = HashTable::with_capacity(rows.len());
        let keys = || rows.iter().map_while(|found| row(&table, config, found).key());
        let hashes = keys().map(|key| hasher.hash_one(key)).collect::<Box<[_]>>();
        for (at, hash) in hashes.iter().enumerate() {
            places.insert_unique(*hash, at, |&at| hashes[at]);
        }
        let rows = rows.into_iter().map(Some).collect();
        let opened = until.is_some();
        Self { id, until, opened, relation, table, rows, end, places, hasher }
    }

    pub fn expects(&self, id: &str) -> bool {
        id.starts_with(&self.id)
    }

    pub const fn open(&mut self) {
        self.opened = true;
    }

    pub fn closes_at(&self, lsn: Lsn) -> bool {
        self.until.is_some_and(|until| until <= lsn)
    }

    pub fn forget(&mut self, relation: u32, changed: Option<Row<'_>>) {
        if !self.opened || self.relation != relation {
            return;
        }
        let Some(changed) = changed else { return };
        let Some(key) = changed.key() else { return };
        let Self { table, rows, places, hasher, .. } = self;
        let same = |at: &usize| {
            let found = rows[*at].as_ref().map(|found| row(table, changed.config, found));
            found.and_then(Row::key) == Some(key)
        };
        if let Ok(place) = places.find_entry(hasher.hash_one(key), same) {
            let (at, _) = place.remove();
            rows[at] = None;
        }
    }

    pub fn rows<'a>(&'a self, config: &'a Config) -> impl Iterator<Item = Row<'a>> {
        self.rows.iter().flatten().map(move |found| row(&self.table, config, found))
    }
}
