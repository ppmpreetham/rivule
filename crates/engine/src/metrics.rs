use std::num::NonZeroUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU32, AtomicU64, AtomicUsize};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use indexmap::IndexMap;
use parking_lot::Mutex;
use rivule_config::Properties;
use rivule_core::{Metadata, Operation};
use tokio::time::sleep;

use super::Error;
use super::problems::Problems;
use super::settings::Settings;
use super::sketch::Sketch;
use super::tags::{TAGS, Tags};

const QUEUE: i32 = 8192;
const RETRIES: u32 = 12;
const RETRY: Duration = Duration::from_secs(5);
const NO_TRANSACTION: u64 = u64::MAX;
const SAMPLES: usize = 1000;
const PUBLISH: Duration = Duration::from_millis(100);
const QUEUE_SIZE: &str = "max.queue.size";
const QUEUE_BYTES: &str = "max.queue.size.in.bytes";

fn add(counter: &AtomicU64, count: u64) {
    counter.store(counter.load(Relaxed).wrapping_add(count), Relaxed);
}

fn queue_size(text: Option<&str>, batch: NonZeroUsize) -> Result<i32, Error> {
    let integer = |text: &str| {
        text.parse().map_err(|_| Error::InvalidValue(QUEUE_SIZE, "An integer is expected"))
    };
    let size = text.map_or(Ok(QUEUE), integer)?;
    if size <= 0 {
        return Err(Error::InvalidValue(QUEUE_SIZE, "A positive queue size is required"));
    }
    if usize::try_from(size).is_ok_and(|size| size <= batch.get()) {
        return Err(Error::InvalidValue(QUEUE_SIZE, "Must be larger than the maximum batch size"));
    }
    Ok(size)
}

fn queue_bytes(text: Option<&str>) -> Result<i64, Error> {
    let long = |text: &str| {
        text.parse().map_err(|_| Error::InvalidValue(QUEUE_BYTES, "A long value is expected"))
    };
    match text.map_or(Ok(0), long)? {
        ..0 => Err(Error::InvalidValue(QUEUE_BYTES, "A non-negative long value is expected")),
        bytes => Ok(bytes),
    }
}

#[must_use]
pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_millis() as i64)
}

#[derive(Clone, Copy)]
pub enum Count {
    Total,
    Create,
    Update,
    Delete,
    Read,
    Filtered,
    Erroneous,
}

pub struct Common {
    counts: [AtomicU64; 7],
    last: AtomicI64,
}

impl Common {
    const fn new() -> Self {
        Self { counts: [const { AtomicU64::new(0) }; 7], last: AtomicI64::new(-1) }
    }

    fn reset(&self) {
        self.counts.iter().for_each(|count| count.store(0, Relaxed));
        self.last.store(-1, Relaxed);
    }

    fn seen(&self, operation: Operation, now: i64) {
        self.bump(Count::Total);
        self.last.store(now, Relaxed);
        let kind = match operation {
            Operation::Create => Count::Create,
            Operation::Update => Count::Update,
            Operation::Delete => Count::Delete,
            Operation::Read => Count::Read,
            Operation::Truncate | Operation::Message => return,
        };
        self.bump(kind);
    }

    fn filtered(&self, operation: Operation, now: i64) {
        self.bump(Count::Filtered);
        self.seen(operation, now);
    }

    fn bump(&self, count: Count) {
        add(&self.counts[count as usize], 1);
    }

    pub fn count(&self, count: Count) -> u64 {
        self.counts[count as usize].load(Relaxed)
    }

    pub fn since(&self, now: i64) -> i64 {
        match self.last.load(Relaxed) {
            -1 => -1,
            last => now - last,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    Idle,
    Running,
    Paused,
    Completed,
    Aborted,
}

#[derive(Default)]
pub struct Progress {
    pub captured: bool,
    pub remaining: bool,
    pub rows: Option<u64>,
}

pub struct Snapshot {
    pub common: Common,
    phase: AtomicU8,
    skipped: AtomicBool,
    start: AtomicI64,
    stop: AtomicI64,
    pause: AtomicI64,
    paused: AtomicI64,
    tables: Mutex<IndexMap<Box<str>, Progress>>,
}

impl Snapshot {
    fn new() -> Self {
        Self {
            common: Common::new(),
            phase: AtomicU8::new(Phase::Idle as u8),
            skipped: AtomicBool::new(false),
            start: AtomicI64::new(0),
            stop: AtomicI64::new(0),
            pause: AtomicI64::new(0),
            paused: AtomicI64::new(0),
            tables: Mutex::new(IndexMap::new()),
        }
    }

    fn reset(&self) {
        self.common.reset();
        self.enter(Phase::Idle);
        [&self.start, &self.stop, &self.pause, &self.paused]
            .iter()
            .for_each(|time| time.store(0, Relaxed));
        self.tables.lock().clear();
    }

    fn enter(&self, phase: Phase) {
        self.phase.store(phase as u8, Relaxed);
        self.skipped.store(false, Relaxed);
    }

    pub fn started(&self) {
        self.enter(Phase::Running);
        self.start.store(now(), Relaxed);
        [&self.stop, &self.pause, &self.paused].iter().for_each(|time| time.store(0, Relaxed));
    }

    pub fn paused(&self) {
        self.enter(Phase::Paused);
        self.pause.store(now(), Relaxed);
    }

    pub fn resumed(&self) {
        self.enter(Phase::Running);
        let now = now();
        let since = Some(self.pause.load(Relaxed)).filter(|&since| since >= 0).unwrap_or(now);
        let paused = self.paused.load(Relaxed).max(0);
        self.paused.store(paused + now - since, Relaxed);
    }

    pub fn completed(&self) {
        self.enter(Phase::Completed);
        self.stop.store(now(), Relaxed);
    }

    pub fn aborted(&self) {
        self.enter(Phase::Aborted);
        self.stop.store(now(), Relaxed);
    }

    pub fn skipped(&self) {
        self.skipped.store(true, Relaxed);
        self.stop.store(now(), Relaxed);
    }

    fn update(&self, table: &str, change: impl FnOnce(&mut Progress)) {
        let mut tables = self.tables.lock();
        match tables.get_mut(table) {
            Some(progress) => change(progress),
            None => change(tables.entry(table.into()).or_default()),
        }
    }

    pub fn determined<T: AsRef<str>>(&self, tables: impl IntoIterator<Item = T>) {
        for table in tables {
            self.update(table.as_ref(), |progress| {
                (progress.captured, progress.remaining) = (true, true);
            });
        }
    }

    pub fn scanned(&self, table: &str, rows: u64) {
        self.update(table, |progress| progress.rows = Some(rows));
    }

    pub fn finished(&self, table: &str, rows: u64) {
        self.update(table, |progress| (progress.rows, progress.remaining) = (Some(rows), false));
    }

    pub fn is(&self, phase: Phase) -> bool {
        self.phase.load(Relaxed) == phase as u8
    }

    pub fn is_running(&self) -> bool {
        self.is(Phase::Running)
    }

    pub fn is_skipped(&self) -> bool {
        self.skipped.load(Relaxed)
    }

    pub fn duration(&self, now: i64) -> i64 {
        let start = self.start.load(Relaxed);
        if start <= 0 {
            return 0;
        }
        let stop = Some(self.stop.load(Relaxed)).filter(|&stop| stop != 0).unwrap_or(now);
        (stop - start) / 1000
    }

    pub fn paused_duration(&self) -> i64 {
        self.paused.load(Relaxed).max(0) / 1000
    }

    pub fn with_tables<T>(&self, read: impl FnOnce(&IndexMap<Box<str>, Progress>) -> T) -> T {
        read(&self.tables.lock())
    }
}

pub struct Lag {
    statistics: bool,
    samples: SyncSender<(u32, i64)>,
    published: Mutex<Receiver<(u32, i64)>>,
    generation: AtomicU32,
    sketch: Sketch,
    last: AtomicI64,
    count: AtomicU64,
    sum: AtomicI64,
    min: AtomicI64,
    max: AtomicI64,
}

impl Lag {
    fn new(statistics: bool) -> Self {
        let (samples, published) = sync_channel(SAMPLES);
        Self {
            statistics,
            samples,
            published: Mutex::new(published),
            generation: AtomicU32::new(0),
            sketch: Sketch::new(),
            last: AtomicI64::new(0),
            count: AtomicU64::new(0),
            sum: AtomicI64::new(0),
            min: AtomicI64::new(i64::MAX),
            max: AtomicI64::new(i64::MIN),
        }
    }

    fn clear(&self) {
        self.generation.fetch_add(1, Relaxed);
    }

    fn reset(&self) {
        self.clear();
        [(&self.last, 0), (&self.sum, 0), (&self.min, i64::MAX), (&self.max, i64::MIN)]
            .iter()
            .for_each(|(value, fresh)| value.store(*fresh, Relaxed));
        self.count.store(0, Relaxed);
        self.sketch.reset();
    }

    fn offer(&self, lag: i64) {
        if let Err(TrySendError::Full(_)) =
            self.samples.try_send((self.generation.load(Relaxed), lag))
        {
            tracing::warn!("Failed to add measurement event to queue, queue is full");
        }
    }

    fn publish(&self, wait: Duration) -> bool {
        let sample = self.published.lock().recv_timeout(wait);
        match sample {
            Ok((generation, lag)) => {
                if generation == self.generation.load(Relaxed) {
                    self.accept(lag);
                }
                true
            }
            Err(RecvTimeoutError::Timeout) => true,
            Err(RecvTimeoutError::Disconnected) => false,
        }
    }

    #[cfg(test)]
    pub fn settle(&self) {
        while let Ok((generation, lag)) = self.published.lock().try_recv() {
            if generation == self.generation.load(Relaxed) {
                self.accept(lag);
            }
        }
    }

    fn accept(&self, lag: i64) {
        if self.statistics {
            self.sketch.accept(lag);
        }
        self.last.store(lag, Relaxed);
        add(&self.count, 1);
        self.sum.store(self.sum.load(Relaxed).wrapping_add(lag), Relaxed);
        self.min.store(self.min.load(Relaxed).min(lag), Relaxed);
        self.max.store(self.max.load(Relaxed).max(lag), Relaxed);
    }

    fn measured(&self, value: &AtomicI64) -> Option<i64> {
        (self.count.load(Relaxed) > 0).then(|| value.load(Relaxed))
    }

    pub fn last(&self) -> Option<i64> {
        self.measured(&self.last)
    }

    pub fn min(&self) -> Option<i64> {
        self.measured(&self.min)
    }

    pub fn max(&self) -> Option<i64> {
        self.measured(&self.max)
    }

    pub fn quantile(&self, quantile: f64) -> Option<f64> {
        self.sketch.quantile(quantile)
    }

    pub fn average(&self) -> Option<f64> {
        let count = self.count.load(Relaxed);
        (count > 0).then(|| self.sum.load(Relaxed) as f64 / count as f64)
    }
}

struct Activity(Mutex<IndexMap<Box<str>, [u64; 4]>>);

impl Activity {
    const fn kind(operation: Operation) -> Option<usize> {
        match operation {
            Operation::Create => Some(0),
            Operation::Update => Some(1),
            Operation::Delete => Some(2),
            Operation::Truncate => Some(3),
            Operation::Read | Operation::Message => None,
        }
    }

    fn seen(&self, operation: Operation, table: &str) {
        let Some(kind) = Self::kind(operation) else { return };
        let mut tables = self.0.lock();
        let counts = match tables.get_mut(table) {
            Some(counts) => counts,
            None => tables.entry(table.into()).or_default(),
        };
        counts[kind] = counts[kind].wrapping_add(1);
        drop(tables);
    }

    fn counts(&self, operation: Operation) -> Vec<(Box<str>, u64)> {
        let Some(kind) = Self::kind(operation) else { return Vec::new() };
        let tables = self.0.lock();
        let counts = tables
            .iter()
            .map(|(table, counts)| (table, counts[kind]))
            .filter(|&(_, count)| count > 0)
            .map(|(table, count)| (Box::from(&**table), count))
            .collect();
        drop(tables);
        counts
    }
}

pub struct Streaming {
    pub common: Common,
    activity: Option<Activity>,
    connected: AtomicBool,
    pub lag: Lag,
    transactions: AtomicU64,
    transaction: AtomicU64,
    messages: AtomicU64,
    unchanged: AtomicI64,
}

impl Streaming {
    fn new(statistics: bool, advanced: bool, unchanged: bool) -> Self {
        Self {
            common: Common::new(),
            activity: advanced.then(|| Activity(Mutex::new(IndexMap::new()))),
            connected: AtomicBool::new(false),
            lag: Lag::new(statistics),
            transactions: AtomicU64::new(0),
            transaction: AtomicU64::new(NO_TRANSACTION),
            messages: AtomicU64::new(0),
            unchanged: AtomicI64::new(if unchanged { 0 } else { -1 }),
        }
    }

    fn reset(&self) {
        self.common.reset();
        if let Some(Activity(tables)) = &self.activity {
            tables.lock().clear();
        }
        self.connected.store(false, Relaxed);
        self.lag.reset();
        self.transactions.store(0, Relaxed);
        self.transaction.store(NO_TRANSACTION, Relaxed);
        self.messages.store(0, Relaxed);
        if self.skips_unchanged() {
            self.unchanged.store(0, Relaxed);
        }
    }

    fn seen(&self, operation: Operation, metadata: Metadata, now: i64) {
        self.common.seen(operation, now);
        self.counted(operation);
        if let Some(millis) = metadata.millis {
            self.lag.offer(now - millis);
        }
        if let Some(transaction) = metadata.transaction
            && self.transaction.load(Relaxed) != transaction
        {
            self.transaction.store(transaction, Relaxed);
            add(&self.transactions, 1);
        }
    }

    fn counted(&self, operation: Operation) {
        if operation == Operation::Message {
            add(&self.messages, 1);
        }
    }

    pub fn activity(&self, operation: Operation) -> Vec<(Box<str>, u64)> {
        self.activity.as_ref().map(|activity| activity.counts(operation)).unwrap_or_default()
    }

    pub fn connected(&self, connected: bool) {
        self.connected.store(connected, Relaxed);
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Relaxed)
    }

    pub fn transactions(&self) -> u64 {
        self.transactions.load(Relaxed)
    }

    pub fn messages(&self) -> u64 {
        self.messages.load(Relaxed)
    }

    pub fn skips_unchanged(&self) -> bool {
        self.unchanged.load(Relaxed) >= 0
    }

    pub fn unchanged_skipped(&self) {
        self.unchanged.fetch_add(1, Relaxed);
    }

    pub fn unchanged(&self) -> i64 {
        self.unchanged.load(Relaxed)
    }
}

pub struct Meters {
    pub plugin: &'static str,
    pub tags: Tags,
    pub capacity: i32,
    pub max_bytes: i64,
    registered: AtomicBool,
    clashed: AtomicBool,
    queued: AtomicUsize,
    bytes: AtomicI64,
    pub snapshot: Snapshot,
    pub streaming: Streaming,
}

impl Meters {
    pub fn open(
        properties: &Properties,
        plugin: &'static str,
        problems: &mut Problems,
    ) -> Result<&'static Self, Error> {
        let settings = properties.section::<Settings>("debezium.source.")?;
        let capacity = queue_size(settings.queue.as_deref(), settings.batch);
        let capacity = problems.check(QUEUE_SIZE, capacity).unwrap_or(QUEUE);
        let bytes = problems.check(QUEUE_BYTES, queue_bytes(settings.bytes.as_deref()));
        let tags = match Tags::new(plugin, &settings.prefix, settings.tags.as_deref()) {
            Err(name @ Error::MetricName(_)) => {
                problems.refuse(name);
                None
            }
            tags => problems.check(TAGS, tags),
        };
        let tags = tags.map_or_else(|| Tags::new(plugin, &settings.prefix, None), Ok)?;
        let streaming = Streaming::new(settings.statistics, settings.advanced, settings.unchanged);
        let queue = (capacity, bytes.unwrap_or(0));
        let meters: &'static Self = Box::leak(Box::new(Self::new(plugin, tags, queue, streaming)));
        thread::Builder::new()
            .name("rivule-lag-publisher".into())
            .spawn(move || while meters.streaming.lag.publish(PUBLISH) {})
            .map_err(Error::Publisher)?;
        Ok(meters)
    }

    fn new(
        plugin: &'static str,
        tags: Tags,
        (capacity, max_bytes): (i32, i64),
        streaming: Streaming,
    ) -> Self {
        Self {
            plugin,
            tags,
            capacity,
            max_bytes,
            registered: AtomicBool::new(false),
            clashed: AtomicBool::new(false),
            queued: AtomicUsize::new(0),
            bytes: AtomicI64::new(0),
            snapshot: Snapshot::new(),
            streaming,
        }
    }

    pub fn register(&self) {
        self.snapshot.reset();
        self.streaming.reset();
        self.drained();
        self.registered.store(true, Relaxed);
    }

    pub async fn register_streaming(&self) {
        let Some(clash) = self.tags.clash() else { return };
        for attempt in 1..RETRIES {
            tracing::warn!(
                "Unable to register metrics as an old set with the same name: '{}' exists, retrying in PT5S (attempt {attempt} out of {RETRIES})",
                clash.name
            );
            sleep(RETRY).await;
        }
        tracing::error!("Failed to register metrics MBean, metrics will not be available");
        self.clashed.store(true, Relaxed);
    }

    pub fn unregister(&self) {
        self.registered.store(false, Relaxed);
        self.streaming.lag.clear();
        if let Some(clash) = self.tags.clash().filter(|_| self.clashed.swap(false, Relaxed)) {
            tracing::info!(
                "Unable to unregister metrics MBean '{}' as it was not found",
                clash.name
            );
        }
    }

    pub fn is_registered(&self) -> bool {
        self.registered.load(Relaxed)
    }

    pub fn event(&self, operation: Operation, metadata: Metadata, now: i64) {
        let read = operation == Operation::Read;
        if read {
            self.snapshot.common.seen(operation, now);
        }
        if !read || metadata.incremental {
            self.streaming.seen(operation, metadata, now);
        }
    }

    pub fn changed(&self, operation: Operation, table: &str) {
        if let Some(activity) = &self.streaming.activity {
            activity.seen(operation, table);
        }
    }

    pub fn filtered(&self, operation: Operation) {
        self.streaming.common.filtered(operation, now());
        self.streaming.counted(operation);
    }

    pub const fn measures_bytes(&self) -> bool {
        self.max_bytes > 0
    }

    pub fn enqueued(&self, size: impl FnOnce() -> u64) {
        self.queued.fetch_add(1, Relaxed);
        if !self.measures_bytes() {
            return;
        }
        let bytes = self.bytes.load(Relaxed).saturating_add_unsigned(size());
        if bytes >= self.max_bytes {
            self.drained();
        } else {
            self.bytes.store(bytes, Relaxed);
        }
    }

    pub fn drained(&self) {
        self.queued.store(0, Relaxed);
        self.bytes.store(0, Relaxed);
    }

    pub fn remaining(&self) -> i64 {
        i64::from(self.capacity) - self.queued.load(Relaxed) as i64
    }

    pub fn queued_bytes(&self) -> i64 {
        self.bytes.load(Relaxed)
    }
}

#[cfg(test)]
pub fn leaked() -> &'static Meters {
    tagged(None)
}

#[cfg(test)]
pub fn tagged(tags: Option<&str>) -> &'static Meters {
    let tags = Tags::new("test", "srv", tags).expect("valid tags");
    Box::leak(Box::new(Meters::new("test", tags, (QUEUE, 0), Streaming::new(true, false, false))))
}

#[cfg(test)]
pub fn measuring(max_bytes: i64) -> &'static Meters {
    let tags = Tags::new("test", "srv", None).expect("valid tags");
    let streaming = Streaming::new(true, false, false);
    Box::leak(Box::new(Meters::new("test", tags, (QUEUE, max_bytes), streaming)))
}

#[cfg(test)]
pub fn advanced() -> &'static Meters {
    let tags = Tags::new("test", "srv", None).expect("valid tags");
    Box::leak(Box::new(Meters::new("test", tags, (QUEUE, 0), Streaming::new(true, true, false))))
}

#[cfg(test)]
mod tests {
    use rivule_config::Properties;
    use rivule_core::{Metadata, Operation};

    use super::{Count, Meters, Phase, Problems, leaked, now};

    #[test]
    fn events_count_by_operation_and_phase() {
        let meters = leaked();
        meters.register();
        let at = now();
        let metadata = Metadata { millis: Some(at - 40), transaction: Some(7), incremental: false };
        meters.event(Operation::Read, metadata, at);
        meters.event(Operation::Create, metadata, at);
        meters.event(Operation::Update, metadata, at);
        meters.event(Operation::Message, Metadata { transaction: Some(8), ..metadata }, at);
        meters.event(Operation::Truncate, Metadata::default(), at);
        meters.filtered(Operation::Delete);
        meters.streaming.lag.settle();
        let (snapshot, streaming) = (&meters.snapshot.common, &meters.streaming.common);
        assert_eq!([Count::Total, Count::Read].map(|count| snapshot.count(count)), [1, 1]);
        let counts = [Count::Total, Count::Create, Count::Update, Count::Delete, Count::Filtered];
        assert_eq!(counts.map(|count| streaming.count(count)), [5, 1, 1, 1, 1]);
        assert_eq!((meters.streaming.transactions(), meters.streaming.messages()), (2, 1));
        assert_eq!(meters.streaming.lag.last(), Some(40));
        assert_eq!(meters.streaming.lag.average(), Some(40.0));
        assert_eq!(snapshot.since(at + 5), 5);
        meters.event(Operation::Read, Metadata { incremental: true, ..metadata }, at);
        assert_eq!([snapshot, streaming].map(|common| common.count(Count::Read)), [2, 1]);
    }

    #[test]
    fn the_queue_drains_when_its_bytes_reach_the_limit_like_java() {
        let tags = super::Tags::new("test", "srv", None).expect("valid tags");
        let streaming = super::Streaming::new(true, false, false);
        let meters = Meters::new("test", tags, (100, 250), streaming);
        meters.enqueued(|| 120);
        assert_eq!((meters.remaining(), meters.queued_bytes()), (99, 120));
        meters.enqueued(|| 120);
        assert_eq!((meters.remaining(), meters.queued_bytes()), (98, 240));
        meters.enqueued(|| 10);
        assert_eq!((meters.remaining(), meters.queued_bytes()), (100, 0));
        meters.enqueued(|| 5);
        meters.drained();
        assert_eq!((meters.remaining(), meters.queued_bytes()), (100, 0));
        let unmeasured = leaked();
        unmeasured.enqueued(|| unreachable!());
        assert_eq!((unmeasured.remaining(), unmeasured.queued_bytes()), (8191, 0));
    }

    #[test]
    fn lag_samples_pass_a_queue_of_1000_that_drops_when_full_like_java() {
        let lag = super::Lag::new(true);
        (0..1001).for_each(|lag_ms| lag.offer(lag_ms));
        lag.settle();
        assert_eq!((lag.min(), lag.max(), lag.last()), (Some(0), Some(999), Some(999)));
        lag.offer(5000);
        lag.reset();
        lag.offer(7);
        lag.settle();
        assert_eq!((lag.min(), lag.max(), lag.average()), (Some(7), Some(7), Some(7.0)));
        lag.offer(9);
        lag.clear();
        lag.settle();
        assert_eq!(lag.last(), Some(7));
    }

    #[test]
    fn fresh_meters_have_java_initial_values() {
        let meters = leaked();
        meters.register();
        assert_eq!(meters.snapshot.common.since(now()), -1);
        assert_eq!((meters.streaming.lag.last(), meters.streaming.lag.min()), (None, None));
        assert!(meters.snapshot.is(Phase::Idle) && !meters.snapshot.is_skipped());
        assert_eq!((meters.snapshot.duration(now()), meters.remaining()), (0, 8192));
    }

    #[test]
    fn snapshot_phases_follow_java() {
        let meters = leaked();
        let snapshot = &meters.snapshot;
        snapshot.skipped();
        assert!(snapshot.is_skipped() && snapshot.is(Phase::Idle));
        snapshot.started();
        assert!(!snapshot.is_skipped() && snapshot.is(Phase::Running));
        snapshot.paused();
        snapshot.resumed();
        snapshot.completed();
        assert!(snapshot.is(Phase::Completed));
        assert_eq!(snapshot.paused_duration(), 0);
        snapshot.determined(["s.a", "s.b"]);
        snapshot.scanned("s.a", 3);
        snapshot.finished("s.b", 2);
        snapshot.finished("s.c", 1);
        let counts = snapshot.with_tables(|tables| {
            let captured = tables.values().filter(|table| table.captured).count();
            let remaining = tables.values().filter(|table| table.remaining).count();
            (captured, remaining, tables.len())
        });
        assert_eq!(counts, (2, 1, 3));
    }

    #[test]
    fn unchanged_events_are_counted_only_when_skipped_like_java() {
        let unchanged = |skip| {
            let streaming = super::Streaming::new(true, false, skip);
            let before = streaming.unchanged();
            if streaming.skips_unchanged() {
                streaming.unchanged_skipped();
            }
            let counted = streaming.unchanged();
            streaming.reset();
            (before, counted, streaming.unchanged())
        };
        assert_eq!(unchanged(false), (-1, -1, -1));
        assert_eq!(unchanged(true), (0, 1, 0));
    }

    #[test]
    fn options_are_checked_like_java() {
        let open = |text: &str| {
            let properties = Properties::parse(&format!("debezium.source.topic.prefix=p\n{text}"))
                .expect("properties");
            let mut problems = Problems::default();
            let meters = Meters::open(&properties, "postgres", &mut problems);
            let meters = meters.map_err(|e| e.to_string())?;
            problems.finish().map_err(|e| e.to_string())?;
            Ok::<_, String>((meters.capacity, meters.max_bytes))
        };
        assert_eq!(open(""), Ok((8192, 0)));
        assert_eq!(open("debezium.source.max.queue.size=3000"), Ok((3000, 0)));
        assert_eq!(open("debezium.source.max.queue.size.in.bytes=10"), Ok((8192, 10)));
        assert_eq!(
            open("debezium.source.max.queue.size=2048\ndebezium.source.custom.metric.tags=k"),
            Err("Connector configuration is not valid. \
                The 'custom.metric.tags' value is invalid: A equivalent-separated map of valid key/value pairs is expected, for example: k1=v1,k2=v2 \
                The 'max.queue.size' value is invalid: Must be larger than the maximum batch size"
                .into())
        );
        assert!(open("debezium.source.max.queue.size=0").is_err());
        assert!(open("debezium.source.statistics.metrics.enabled=false").is_ok());
        assert!(open("debezium.source.advanced.metrics.enable=true").is_ok());
        assert!(open("debezium.source.max.queue.size.in.bytes=-1").is_err());
        assert!(open("debezium.source.custom.metric.tags=type=v").is_err());
        assert!(open("debezium.source.custom.metric.tags=context=v").is_ok());
        assert_eq!(
            open("debezium.source.max.queue.size.in.bytes=10\ndebezium.source.custom.metric.tags=k"),
            Err("Connector configuration is not valid. \
                The 'custom.metric.tags' value is invalid: A equivalent-separated map of valid key/value pairs is expected, for example: k1=v1,k2=v2"
                .into())
        );
    }
}
