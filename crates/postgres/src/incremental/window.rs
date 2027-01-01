use std::hash::{BuildHasher, RandomState};
use std::mem::replace;

use hashbrown::HashTable;
use hashbrown::hash_table::Entry;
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
    slots: Slots<Found>,
    picks: Vec<Box<[Option<usize>]>>,
    pub end: Edge,
    hasher: RandomState,
}

struct Found {
    row: SimpleQueryRow,
    pick: usize,
}

struct Slots<T> {
    rows: Vec<Option<T>>,
    places: HashTable<usize>,
    keyless: Option<usize>,
}

fn row<'a>(
    table: &'a Table,
    config: &'a Config,
    picks: &'a [Box<[Option<usize>]>],
    found: &'a Found,
) -> Row<'a> {
    Row { table, config, tuple: Tuple::Picked(&found.row, &picks[found.pick]), old: None }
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

impl<T> Slots<T> {
    fn with_capacity(capacity: usize) -> Self {
        let (rows, places) = (Vec::with_capacity(capacity), HashTable::with_capacity(capacity));
        Self { rows, places, keyless: None }
    }

    fn put(&mut self, found: T, hash: impl Fn(&T) -> Option<u64>, same: impl Fn(&T, &T) -> bool) {
        let Self { rows, places, keyless } = self;
        let next = rows.len();
        let at = match hash(&found) {
            None => {
                let at = *keyless;
                *keyless = at.or(Some(next));
                at
            }
            Some(code) => {
                let kept = |at: usize| rows[at].as_ref();
                let rehash = |at: &usize| kept(*at).and_then(&hash).unwrap_or_default();
                let equal = |at: &usize| kept(*at).is_some_and(|kept| same(kept, &found));
                match places.entry(code, equal, rehash) {
                    Entry::Occupied(entry) => Some(*entry.get()),
                    Entry::Vacant(entry) => {
                        entry.insert(next);
                        None
                    }
                }
            }
        };
        match at {
            Some(at) => rows[at] = Some(found),
            None => rows.push(Some(found)),
        }
    }

    fn forget(&mut self, code: u64, matches: impl Fn(&T) -> bool) {
        let Self { rows, places, .. } = self;
        let same = |at: &usize| rows[*at].as_ref().is_some_and(&matches);
        if let Ok(place) = places.find_entry(code, same) {
            let (at, _) = place.remove();
            rows[at] = None;
        }
    }

    fn iter(&self) -> impl Iterator<Item = &T> {
        self.rows.iter().flatten()
    }
}

impl Window {
    pub fn new(
        close: Close,
        filled: Filled,
        (place, table): (usize, &Table),
        config: &Config,
    ) -> Self {
        let Filled { rows, picks, end } = filled;
        let opened = matches!(close, Close::Position(_));
        let slots = Slots::with_capacity(rows.len());
        let hasher = RandomState::new();
        let mut window = Self { close, opened, place, slots, picks: Vec::new(), end, hasher };
        window.fill(rows, picks, table, config);
        window
    }

    pub fn merge(
        &mut self,
        close: Close,
        filled: Filled,
        (place, table): (usize, &Table),
        config: &Config,
    ) {
        let Filled { rows, picks, end } = filled;
        self.opened |= matches!(close, Close::Position(_));
        (self.close, self.end) = (close, end);
        if self.place != place {
            self.slots.places.clear();
            self.place = place;
        }
        self.fill(rows, picks, table, config);
    }

    fn fill(
        &mut self,
        rows: Vec<SimpleQueryRow>,
        picks: Box<[Option<usize>]>,
        table: &Table,
        config: &Config,
    ) {
        let Self { slots, picks: kept, hasher, .. } = self;
        if kept.last() != Some(&picks) {
            kept.push(picks);
        }
        let (kept, pick) = (&**kept, kept.len() - 1);
        let hash =
            |found: &Found| row(table, config, kept, found).key().map(|key| hasher.hash_one(key));
        let same = |old: &Found, found: &Found| {
            row(table, config, kept, old).key() == row(table, config, kept, found).key()
        };
        rows.into_iter().for_each(|row| slots.put(Found { row, pick }, hash, same));
    }

    pub fn abandon(&mut self) {
        (self.close, self.opened) = (Close::Signal, false);
    }

    pub fn is_empty(&self) -> bool {
        self.slots.iter().next().is_none()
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

    pub fn settles(&self, xid: Option<u64>) -> Option<bool> {
        self.bounds()?.settles(xid?)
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
        let (table, config, picks) = (changed.table, changed.config, &*self.picks);
        let matches = |kept: &Found| row(table, config, picks, kept).key() == Some(key);
        self.slots.forget(self.hasher.hash_one(key), matches);
    }

    pub fn rows<'a>(
        &'a self,
        table: &'a Table,
        config: &'a Config,
    ) -> impl Iterator<Item = Row<'a>> {
        self.slots.iter().map(move |found| row(table, config, &self.picks, found))
    }
}

#[cfg(test)]
mod tests {
    use std::hash::{BuildHasher, RandomState};

    use super::{Bounds, Slots, Snapshot};

    type Found = (Option<u8>, &'static str);

    fn fill(slots: &mut Slots<Found>, hasher: &RandomState, rows: &[Found]) {
        let hash = |found: &Found| found.0.map(|key| hasher.hash_one(key));
        let same = |kept: &Found, found: &Found| kept.0 == found.0;
        rows.iter().for_each(|&found| slots.put(found, hash, same));
    }

    fn kept(slots: &Slots<Found>) -> Vec<&'static str> {
        slots.iter().map(|found| found.1).collect()
    }

    #[test]
    fn a_row_read_again_under_a_kept_key_replaces_it_in_its_place_like_a_linked_hash_map() {
        let (mut slots, hasher) = (Slots::with_capacity(4), RandomState::new());
        fill(&mut slots, &hasher, &[(Some(1), "a"), (Some(2), "b"), (Some(1), "c")]);
        assert_eq!(kept(&slots), ["c", "b"]);
        fill(&mut slots, &hasher, &[(Some(3), "d"), (Some(2), "e")]);
        assert_eq!(kept(&slots), ["c", "e", "d"]);
    }

    #[test]
    fn rows_without_a_key_share_javas_null_key_so_only_the_last_is_kept() {
        let (mut slots, hasher) = (Slots::with_capacity(3), RandomState::new());
        fill(&mut slots, &hasher, &[(None, "a"), (None, "b"), (None, "c")]);
        assert_eq!(kept(&slots), ["c"]);
        fill(&mut slots, &hasher, &[(None, "d")]);
        assert_eq!(kept(&slots), ["d"]);
    }

    #[test]
    fn a_forgotten_row_read_again_goes_to_the_end() {
        let (mut slots, hasher) = (Slots::with_capacity(3), RandomState::new());
        fill(&mut slots, &hasher, &[(Some(1), "a"), (Some(2), "b")]);
        slots.forget(hasher.hash_one(1_u8), |found| found.0 == Some(1));
        assert_eq!(kept(&slots), ["b"]);
        fill(&mut slots, &hasher, &[(Some(1), "c")]);
        assert_eq!(kept(&slots), ["b", "c"]);
    }

    #[test]
    fn keys_of_another_table_are_not_matched_after_the_index_is_cleared() {
        let (mut slots, hasher) = (Slots::with_capacity(3), RandomState::new());
        fill(&mut slots, &hasher, &[(Some(1), "a"), (None, "b")]);
        slots.places.clear();
        fill(&mut slots, &hasher, &[(Some(1), "c"), (None, "d")]);
        assert_eq!(kept(&slots), ["a", "d", "c"]);
    }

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
