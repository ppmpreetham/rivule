use std::hash::{BuildHasher, RandomState};
use std::mem::replace;

use hashbrown::HashTable;
use pg_walstream::Lsn;
use rivule_core::Row as _;
use tokio_postgres::SimpleQueryRow;

use super::chunk::Filled;
use super::queue::Edge;
use crate::config::Config;
use crate::pgoutput::Tuple;
use crate::table::{Row, Table};

#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    xmin: u64,
    xmax: u64,
    running: Box<[u64]>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Bounds {
    pub low: Snapshot,
    pub high: Snapshot,
}

pub enum Close {
    Signal,
    Position(Lsn),
    Transactions(Bounds),
}

pub struct Window {
    close: Close,
    opened: bool,
    pub place: usize,
    rows: Vec<Option<SimpleQueryRow>>,
    pub end: Edge,
    places: HashTable<usize>,
    hasher: RandomState,
}

const fn row<'a>(table: &'a Table, config: &'a Config, row: &'a SimpleQueryRow) -> Row<'a> {
    Row { table, config, tuple: Tuple::Row(row), old: None }
}

impl Snapshot {
    pub fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split(':');
        let (xmin, xmax, running) = (parts.next()?, parts.next()?, parts.next()?);
        let digits = running.bytes().all(|byte| byte.is_ascii_digit() || byte == b',');
        if parts.next().is_some() || !digits || running.starts_with(',') {
            return None;
        }
        let running = running.split(',').filter(|xid| !xid.is_empty()).map(str::parse);
        let mut running = running.collect::<Result<Box<[u64]>, _>>().ok()?;
        running.sort_unstable();
        Some(Self { xmin: xmin.parse().ok()?, xmax: xmax.parse().ok()?, running })
    }
}

impl Bounds {
    fn passed(&self, xid: u64) -> bool {
        xid >= self.high.xmax.max(self.low.xmax)
    }

    const fn visible(&self, xid: u64) -> bool {
        xid <= self.high.xmin
    }

    fn sees(&self, opened: bool, xid: u64) -> (bool, bool) {
        let opened = opened || xid >= self.low.xmin;
        (opened, !opened || self.passed(xid))
    }

    fn settles(&self, xid: u64) -> Option<bool> {
        if self.passed(xid) {
            return Some(true);
        }
        self.visible(xid).then_some(false)
    }
}

impl Window {
    pub fn new(
        close: Close,
        filled: Filled,
        (place, table): (usize, &Table),
        config: &Config,
    ) -> Self {
        let Filled { rows, end } = filled;
        let hasher = RandomState::new();
        let mut places = HashTable::with_capacity(rows.len());
        let keys = || rows.iter().map_while(|found| row(table, config, found).key());
        let hashes = keys().map(|key| hasher.hash_one(key)).collect::<Box<[_]>>();
        for (at, hash) in hashes.iter().enumerate() {
            places.insert_unique(*hash, at, |&at| hashes[at]);
        }
        let rows = rows.into_iter().map(Some).collect();
        let opened = matches!(close, Close::Position(_));
        Self { close, opened, place, rows, end, places, hasher }
    }

    pub const fn bounds(&self) -> Option<&Bounds> {
        if let Close::Transactions(bounds) = &self.close { Some(bounds) } else { None }
    }

    pub fn take_bounds(&mut self) -> Option<Bounds> {
        match replace(&mut self.close, Close::Signal) {
            Close::Transactions(bounds) => Some(bounds),
            close => {
                self.close = close;
                None
            }
        }
    }

    pub fn sees(&mut self, xid: u64) -> bool {
        let Close::Transactions(bounds) = &self.close else { return false };
        let released;
        (self.opened, released) = bounds.sees(self.opened, xid);
        released
    }

    pub fn settles(&self, xid: u64) -> Option<bool> {
        self.bounds()?.settles(xid).filter(|_| xid != 0)
    }

    pub const fn open(&mut self) {
        self.opened = true;
    }

    pub fn closes_at(&self, lsn: Lsn) -> bool {
        matches!(self.close, Close::Position(until) if until <= lsn)
    }

    pub fn forget(&mut self, place: usize, changed: Option<Row<'_>>) {
        if !self.opened || self.place != place {
            return;
        }
        let Some(changed) = changed else { return };
        let Some(key) = changed.key() else { return };
        let Self { rows, places, hasher, .. } = self;
        let same = |at: &usize| {
            let found = rows[*at].as_ref().map(|found| row(changed.table, changed.config, found));
            found.and_then(Row::key) == Some(key)
        };
        if let Ok(place) = places.find_entry(hasher.hash_one(key), same) {
            let (at, _) = place.remove();
            rows[at] = None;
        }
    }

    pub fn rows<'a>(
        &'a self,
        table: &'a Table,
        config: &'a Config,
    ) -> impl Iterator<Item = Row<'a>> {
        self.rows.iter().flatten().map(move |found| row(table, config, found))
    }
}

#[cfg(test)]
mod tests {
    use super::{Bounds, Snapshot};

    fn snapshot(text: &str) -> Snapshot {
        Snapshot::parse(text).expect("a snapshot")
    }

    #[test]
    fn current_snapshots_are_read_like_pg_snapshot() {
        assert_eq!(snapshot("10:12:"), Snapshot { xmin: 10, xmax: 12, running: [].into() });
        assert_eq!(
            snapshot("10:15:13,10"),
            Snapshot { xmin: 10, xmax: 15, running: [10, 13].into() }
        );
        assert_eq!(snapshot("10:15:10,13"), snapshot("10:15:13,10"));
        for broken in ["", "10:12", "a:12:", "10:12:1:2", "10:12:x", "10:12:,1"] {
            assert!(Snapshot::parse(broken).is_none(), "{broken}");
        }
    }

    #[test]
    fn a_change_opens_the_window_from_the_low_xmin_and_closes_it_past_the_larger_xmax() {
        let bounds = Bounds { low: snapshot("10:20:12"), high: snapshot("12:15:") };
        assert_eq!(bounds.sees(false, 9), (false, true));
        assert_eq!(bounds.sees(false, 10), (true, false));
        assert_eq!(bounds.sees(true, 19), (true, false));
        assert_eq!(bounds.sees(false, 20), (true, true));
        assert_eq!(bounds.sees(true, 25), (true, true));
    }

    #[test]
    fn a_commit_or_an_idle_stream_settles_up_to_the_high_xmin_or_past_the_larger_xmax() {
        let bounds = Bounds { low: snapshot("10:20:"), high: snapshot("12:15:") };
        assert_eq!(bounds.settles(5), Some(false));
        assert_eq!(bounds.settles(12), Some(false));
        assert_eq!(bounds.settles(13), None);
        assert_eq!(bounds.settles(19), None);
        assert_eq!(bounds.settles(20), Some(true));
    }

    #[test]
    fn xids_past_the_first_epoch_are_compared_in_full() {
        let epoch = 1 << 32;
        let bounds = Bounds {
            low: snapshot("4294967306:4294967316:"),
            high: snapshot("4294967308:4294967311:"),
        };
        assert_eq!(bounds.settles(epoch + 5), Some(false));
        assert_eq!(bounds.settles(epoch + 12), Some(false));
        assert_eq!(bounds.settles(epoch + 13), None);
        assert_eq!(bounds.settles(epoch + 20), Some(true));
    }
}
