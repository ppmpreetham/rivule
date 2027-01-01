use std::fmt::{self, Display, Formatter};
use std::time::Duration;

use pg_walstream::Lsn;
use serde::Deserialize;
use tokio::time::{Instant, sleep};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::catalog::GENERAL;
use super::config::Config;
use super::error::Error;
use super::offset::Offset;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Flush {
    #[default]
    Connector,
    Manual,
    ConnectorAndDriver,
}

impl Flush {
    pub const fn from_source(flushes: bool) -> Self {
        if flushes { Self::Connector } else { Self::Manual }
    }

    pub fn announce(self) {
        match self {
            Self::Connector => tracing::info!(
                "Using LSN flush mode 'connector': Debezium will flush LSN on event processing. The pgjdbc driver keepalive flush is DISABLED; consider using heartbeat.action.query to prevent WAL growth on low-activity databases."
            ),
            Self::Manual => tracing::warn!(
                "Using LSN flush mode 'manual': LSN will NOT be flushed to the database and WAL logs will NOT be cleared automatically. User is responsible for external LSN management."
            ),
            Self::ConnectorAndDriver => tracing::info!(
                "Using LSN flush mode 'connector_and_driver': Debezium will flush LSN on event processing. The pgjdbc driver keepalive flush is ENABLED and will automatically flush unmonitored LSNs to prevent WAL growth on low-activity databases."
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlushTimeout {
    #[default]
    Fail,
    Warn,
    Ignore,
}

impl FlushTimeout {
    pub fn expire(self, lsn: Lsn, after: Duration) -> Result<(), Error> {
        let millis = after.as_millis();
        match self {
            Self::Fail => {
                tracing::error!(
                    "LSN flush operation for LSN '{lsn}' did not complete within the configured timeout of {millis} ms. "
                );
                return Err(Error::FlushTimeout(lsn));
            }
            Self::Warn => tracing::warn!(
                "LSN flush operation for LSN '{lsn}' did not complete within the configured timeout of {millis} ms. Continuing to process as configured by lsn.flush.timeout.action configuration."
            ),
            Self::Ignore => tracing::debug!(
                "LSN flush operation for LSN '{lsn}' did not complete within the configured timeout of {millis} ms. Continuing to process as configured by lsn.flush.timeout.action configuration."
            ),
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mismatch {
    #[default]
    NoValidation,
    TrustOffset,
    TrustSlot,
    TrustGreaterLsn,
}

impl Mismatch {
    pub const fn from_seek(seeks: bool) -> Self {
        if seeks { Self::TrustOffset } else { Self::NoValidation }
    }

    pub const fn seeks_slot(self) -> bool {
        matches!(self, Self::TrustOffset | Self::TrustGreaterLsn)
    }

    pub const fn seeks_offset(self) -> bool {
        matches!(self, Self::TrustSlot | Self::TrustGreaterLsn)
    }

    pub fn announce(self) {
        match self {
            Self::NoValidation => tracing::info!(
                "Using offset mismatch strategy 'no_validation': Connector will not validate slot position and will attempt to stream from the stored offset. Slot recreation is not detected."
            ),
            Self::TrustOffset => tracing::info!(
                "Using offset mismatch strategy 'trust_offset': Validates and advances slot to offset when offset is ahead. Fails when slot is ahead, detecting slot recreation and preventing silent data issues."
            ),
            Self::TrustSlot => tracing::info!(
                "Using offset mismatch strategy 'trust_slot': Treats the replication slot as authoritative. Advances offset to slot when slot is ahead, trusting server-side tracking."
            ),
            Self::TrustGreaterLsn => tracing::info!(
                "Using offset mismatch strategy 'trust_greater_lsn': Self-healing mode that synchronizes to max(offset_lsn, slot_lsn), providing automatic recovery in either direction."
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct State {
    pub confirmed: Lsn,
    pub restart: Lsn,
    pub xmin: u32,
}

pub struct JavaLsn(pub Option<Lsn>);

impl Display for JavaLsn {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(lsn) => write!(f, "LSN{{{lsn}}}"),
            None => f.write_str("null"),
        }
    }
}

struct Obtained(Option<(bool, State)>);

impl Display for Obtained {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let (active, confirmed, xmin) = match self.0 {
            Some((active, state)) => (active, Some(state.confirmed), Some(state.xmin)),
            None => (false, None, None),
        };
        write!(
            f,
            "ReplicationSlot [active={active}, latestFlushedLsn={}, catalogXmin=",
            JavaLsn(confirmed)
        )?;
        match xmin {
            Some(xmin) => write!(f, "{xmin}]"),
            None => f.write_str("null]"),
        }
    }
}

pub async fn state(client: &Client, config: &Config) -> Result<Option<State>, Error> {
    let (slot, database) = (config.slot.as_str(), config.database.as_str());
    for attempt in 1..=SLOT_ATTEMPTS {
        if let Some(found) = read_state(client, slot, database).await? {
            tracing::info!("Obtained valid replication slot {}", Obtained(found));
            return Ok(found.map(|(_, state)| state));
        }
        tracing::warn!(
            "Cannot obtain valid replication slot '{slot}' for plugin 'pgoutput' and database '{database}' [during attempt {attempt} out of {SLOT_ATTEMPTS}, concurrent tx probably blocks taking snapshot."
        );
        sleep(SLOT_PAUSE).await;
    }
    Err(Error::NoValidSlot)
}

async fn read_state(
    client: &Client,
    slot: &str,
    database: &str,
) -> Result<Option<Option<(bool, State)>>, Error> {
    let query = "SELECT confirmed_flush_lsn::text, restart_lsn::text, \
        to_jsonb(s) ->> 'wal_status' = 'lost' OR to_jsonb(s) ->> 'invalidation_reason' IS NOT NULL, \
        active, catalog_xmin::text \
        FROM pg_replication_slots s \
        WHERE slot_name = $1 AND database = $2 AND plugin = 'pgoutput'";
    let Some(row) = client.query_opt(query, &[&slot, &database]).await? else {
        return Ok(Some(None));
    };
    if row.get::<_, Option<bool>>(2).unwrap_or_default() {
        return Err(Error::Invalidated(slot.into()));
    }
    let lsn = |at| row.get::<_, Option<&str>>(at).map(str::parse::<Lsn>).transpose();
    let restart = lsn(1)?;
    let confirmed = if let Some(confirmed) = lsn(0)? {
        Some(confirmed)
    } else {
        fallback(client, restart).await
    };
    let xmin = row.get::<_, Option<&str>>(4).map(str::parse).transpose();
    let xmin = xmin.map_err(|_| Error::Malformed)?.unwrap_or_default();
    let active = row.get::<_, Option<bool>>(3).unwrap_or_default();
    let found =
        confirmed.zip(restart).map(|(confirmed, restart)| State { confirmed, restart, xmin });
    Ok(found.map(|state| Some((active, state))))
}

async fn fallback(client: &Client, restart: Option<Lsn>) -> Option<Lsn> {
    tracing::info!("Failed to obtain valid replication slot, confirmed flush lsn is null");
    let idle = "SELECT EXISTS (SELECT FROM pg_stat_activity \
        WHERE state LIKE 'idle in transaction' AND application_name <> $1 \
        AND pid <> pg_backend_pid())";
    if client.query_one(idle, &[&GENERAL]).await.is_ok_and(|row| row.get::<_, bool>(0)) {
        return None;
    }
    tracing::info!("Unable to find confirmed_flushed_lsn, falling back to restart_lsn");
    restart
}

const SLOT_ATTEMPTS: u32 = 900;
const SLOT_PAUSE: Duration = Duration::from_secs(2);

pub async fn catalog_xmin(client: &Client, config: &Config) -> Result<Option<u32>, Error> {
    Ok(state(client, config).await?.map(|state| state.xmin))
}

pub async fn allows_failover(client: &Client) -> Result<bool, Error> {
    let query = "SELECT current_setting('server_version_num')::int4 >= 170000";
    if !client.query_one(query, &[]).await?.get::<_, bool>(0) {
        tracing::debug!(
            "Can't create a failover slot on Postgres before version 17. Continuing to create a non-failover slot"
        );
        return Ok(false);
    }
    let primary = !client.query_one("SELECT pg_is_in_recovery()", &[]).await?.get::<_, bool>(0);
    if !primary {
        tracing::debug!(
            "Can't create a failover on a replica server. Continuing to create a non-failover slot"
        );
    }
    Ok(primary)
}

const LONGEST: Duration = Duration::from_secs(1 << 32);

pub struct Schedule {
    next: Instant,
    every: Duration,
}

impl Schedule {
    pub fn new(every: Duration) -> Self {
        let every = every.min(LONGEST);
        Self { next: Instant::now() + every, every }
    }

    pub fn elapsed(&mut self) -> bool {
        self.elapsed_at(Instant::now())
    }

    pub fn restart(&mut self) {
        self.next = Instant::now();
    }

    pub fn until(&self, due: Duration) -> Duration {
        self.until_at(Instant::now(), due)
    }

    fn until_at(&self, now: Instant, due: Duration) -> Duration {
        if due.is_zero() && self.next <= now {
            return Duration::ZERO;
        }
        let late = (now + due.min(LONGEST)).saturating_duration_since(self.next);
        let steps = late.as_nanos().div_ceil(self.every.as_nanos().max(1));
        let ahead = self.every.saturating_mul(u32::try_from(steps).unwrap_or(u32::MAX));
        let turn = self.next.checked_add(ahead.min(LONGEST)).unwrap_or(now + LONGEST);
        turn.saturating_duration_since(now)
    }

    fn elapsed_at(&mut self, now: Instant) -> bool {
        if now < self.next {
            return false;
        }
        let missed = (now - self.next).as_nanos() / self.every.as_nanos().max(1) + 1;
        let ahead = self.every.saturating_mul(u32::try_from(missed).unwrap_or(u32::MAX));
        self.next = self.next.checked_add(ahead.min(LONGEST)).unwrap_or(now + LONGEST);
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resumed {
    Fresh,
    Stored,
    Mismatched,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Start {
    pub from: Lsn,
    pub seek: Option<Lsn>,
    pub resumed: Resumed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plan {
    pub created: Option<Lsn>,
    pub stored: bool,
    pub fresh: bool,
}

impl Plan {
    pub fn positions(self, found: Option<State>, created: Option<Lsn>, wal: Lsn) -> Positions {
        let created = created.or(self.created);
        let existed = found.filter(|_| created.is_none()).map(|state| state.confirmed);
        let default = created.or_else(|| existed.map(|lsn| lsn.min(wal))).unwrap_or(wal);
        Positions { existed, default, wal }
    }

    pub fn start(
        self,
        positions: &Positions,
        slot: &str,
        offset: &Offset,
        (mismatch, flush): (Mismatch, Flush),
    ) -> Start {
        let mut start = positions.start(slot, self.stored.then_some(offset), mismatch, flush);
        if self.fresh {
            start.resumed = Resumed::Fresh;
        }
        start
    }
}

pub struct Positions {
    pub existed: Option<Lsn>,
    pub default: Lsn,
    pub wal: Lsn,
}

impl Positions {
    pub fn start(
        &self,
        slot: &str,
        offset: Option<&Offset>,
        mismatch: Mismatch,
        flush: Flush,
    ) -> Start {
        let Some(offset) = offset else {
            return Start { from: self.default, seek: None, resumed: Resumed::Fresh };
        };
        let stored = offset.processed;
        let ahead = self.existed.filter(|&confirmed| {
            confirmed > stored && !mismatch.seeks_offset() && flush != Flush::ConnectorAndDriver
        });
        if let Some(confirmed) = ahead {
            tracing::warn!(
                "The replication slot '{slot}' has confirmed flushed LSN '{confirmed}', which is past the stored offset LSN '{stored}'. Changes between these positions will not be streamed again, and the search for the WAL resume position may wait until the next transaction is written to the WAL. Review the 'offset.mismatch.strategy' setting if the slot should be trusted."
            );
        }
        if stored > self.wal {
            tracing::warn!(
                "The stored offset LSN '{stored}' is past the current WAL position '{}' of the server. The database or the replication slot '{slot}' may have been restored or recreated. Streaming will not resume until the server's WAL position passes the stored offset LSN. Review the 'offset.mismatch.strategy' setting.",
                self.wal
            );
        }
        let resumed = if ahead.is_some() || stored > self.wal {
            Resumed::Mismatched
        } else {
            Resumed::Stored
        };
        let from =
            if stored < self.default && mismatch.seeks_offset() { self.default } else { stored };
        let behind = mismatch.seeks_slot() && from > self.default && flush != Flush::Manual;
        Start { from, seek: behind.then(|| offset.flushed()), resumed }
    }
}

pub async fn advance(client: &Client, slot: &str, lsn: Lsn) -> Result<(), Error> {
    let command = format!("SELECT pg_replication_slot_advance('{slot}', '{lsn}')");
    tracing::info!("Seeking to {lsn} on the replication slot with command {command}");
    let query = "SELECT FROM pg_replication_slot_advance($1, $2::text::pg_lsn)";
    let Err(error) = client.execute(query, &[&slot, &lsn.to_string()]).await else {
        return Ok(());
    };
    match error.code() {
        Some(&SqlState::UNDEFINED_FUNCTION) => tracing::info!(
            "Postgres server doesn't support the command pg_replication_slot_advance(). Not seeking to last known offset."
        ),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(
                error = cause,
                "Unable to use pg_replication_slot_advance() function. The Postgres server is likely on an old RDS version or privileges are not correctly set"
            );
        }
        Some(&SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE) => {
            let message =
                error.as_db_error().map_or_else(|| error.to_string(), |db| db.message().into());
            return Err(Error::Seek(lsn, slot.into(), message.into()));
        }
        _ => return Err(Error::Query(error)),
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub struct Feedback {
    flush: Flush,
    flushing: bool,
    received: Lsn,
    flushed: Lsn,
    applied: Lsn,
    sent: Lsn,
    last: Lsn,
}

impl Feedback {
    pub const fn new(flush: Flush, start: Lsn) -> Self {
        let none = Lsn::ZERO;
        Self {
            flush,
            flushing: false,
            received: start,
            flushed: none,
            applied: none,
            sent: none,
            last: none,
        }
    }

    pub const fn receive(&mut self, start: Lsn) {
        (self.flushing, self.received, self.last) = (true, start, start);
    }

    pub fn keepalive(&mut self, end: Lsn) {
        self.received = self.received.max(end);
        let idle = self.sent >= self.last && end > self.sent && end > self.flushed;
        if self.flush == Flush::ConnectorAndDriver && idle {
            self.flushed = end;
        }
    }

    pub fn confirm(&mut self, lsn: Lsn) {
        if self.flushing && self.flush != Flush::Manual {
            self.flushed = self.flushed.max(lsn);
            self.applied = self.applied.max(lsn);
        }
    }

    pub const fn status(&mut self) -> [Lsn; 3] {
        self.sent = self.flushed;
        [self.received, self.flushed, self.applied]
    }
}

#[cfg(test)]
mod tests {
    use pg_walstream::Lsn;

    use std::time::Duration;

    use super::{
        Error, Feedback, Flush, FlushTimeout, Mismatch, Obtained, Plan, Positions, Resumed,
        Schedule, Start, State,
    };
    use crate::offset::Offset;

    const STORED: Offset = Offset::starting(Lsn(500), Some(7), 0);

    fn start(existed: u64, default: u64, mismatch: Mismatch, flush: Flush) -> Start {
        let found = Positions { existed: Some(Lsn(existed)), default: Lsn(default), wal: Lsn(900) };
        found.start("s", Some(&STORED), mismatch, flush)
    }

    #[test]
    fn a_slot_ahead_of_the_offset_is_trusted_only_when_configured() {
        let ahead = |mismatch| start(700, 700, mismatch, Flush::Connector);
        let at = |from, resumed| Start { from: Lsn(from), seek: None, resumed };
        assert_eq!(ahead(Mismatch::NoValidation), at(500, Resumed::Mismatched));
        assert_eq!(ahead(Mismatch::TrustOffset), at(500, Resumed::Mismatched));
        assert_eq!(ahead(Mismatch::TrustSlot), at(700, Resumed::Stored));
        assert_eq!(ahead(Mismatch::TrustGreaterLsn), at(700, Resumed::Stored));
        let driver = start(700, 700, Mismatch::NoValidation, Flush::ConnectorAndDriver);
        assert_eq!(driver.resumed, Resumed::Stored);
        let matched = start(500, 500, Mismatch::NoValidation, Flush::Connector);
        assert_eq!(matched.resumed, Resumed::Stored);
    }

    #[test]
    fn without_a_saved_offset_streaming_starts_at_the_slot() {
        let found = Positions { existed: Some(Lsn(950)), default: Lsn(900), wal: Lsn(900) };
        let start = found.start("s", None, Mismatch::TrustOffset, Flush::Connector);
        assert_eq!(start, Start { from: Lsn(900), seek: None, resumed: Resumed::Fresh });
    }

    #[test]
    fn a_slot_behind_the_offset_is_advanced_unless_flushing_is_manual() {
        let behind = |mismatch, flush| start(300, 300, mismatch, flush);
        let seek = Start { from: Lsn(500), seek: Some(Lsn(500)), resumed: Resumed::Stored };
        assert_eq!(behind(Mismatch::TrustOffset, Flush::Connector), seek);
        assert_eq!(behind(Mismatch::TrustGreaterLsn, Flush::ConnectorAndDriver), seek);
        assert_eq!(behind(Mismatch::TrustOffset, Flush::Manual).seek, None);
        assert_eq!(behind(Mismatch::TrustSlot, Flush::Connector).seek, None);
        assert_eq!(behind(Mismatch::NoValidation, Flush::Connector).seek, None);
    }

    #[test]
    fn an_offset_past_the_server_wal_is_a_mismatch() {
        let found = Positions { existed: None, default: Lsn(400), wal: Lsn(450) };
        let start = found.start("s", Some(&STORED), Mismatch::NoValidation, Flush::Connector);
        assert_eq!(start.resumed, Resumed::Mismatched);
    }

    #[test]
    fn the_slot_read_is_logged_like_java_also_when_it_is_missing() {
        let state = State { confirmed: Lsn(0x1C7_D888), restart: Lsn(0x1C7_D850), xmin: 754 };
        assert_eq!(
            Obtained(Some((false, state))).to_string(),
            "ReplicationSlot [active=false, latestFlushedLsn=LSN{0/1C7D888}, catalogXmin=754]"
        );
        assert_eq!(
            Obtained(None).to_string(),
            "ReplicationSlot [active=false, latestFlushedLsn=null, catalogXmin=null]"
        );
    }

    #[test]
    fn the_stream_start_trusts_the_slot_read_again_unless_one_was_created() {
        let found = Some(State { confirmed: Lsn(700), restart: Lsn(650), xmin: 1 });
        let plan = Plan { created: None, stored: true, fresh: false };
        let read = plan.positions(found, None, Lsn(900));
        assert_eq!((read.existed, read.default, read.wal), (Some(Lsn(700)), Lsn(700), Lsn(900)));
        let behind = plan.positions(found, None, Lsn(600));
        assert_eq!((behind.existed, behind.default), (Some(Lsn(700)), Lsn(600)));
        let started = Plan { created: Some(Lsn(400)), ..plan };
        let kept = started.positions(found, None, Lsn(900));
        assert_eq!((kept.existed, kept.default), (None, Lsn(400)));
        let again = started.positions(None, Some(Lsn(800)), Lsn(900));
        assert_eq!((again.existed, again.default), (None, Lsn(800)));
        let gone = plan.positions(None, Some(Lsn(800)), Lsn(900));
        assert_eq!((gone.existed, gone.default), (None, Lsn(800)));
    }

    #[test]
    fn a_plan_resumes_only_a_streamed_offset() {
        let positions = Positions { existed: Some(Lsn(700)), default: Lsn(700), wal: Lsn(900) };
        let modes = (Mismatch::NoValidation, Flush::Connector);
        let plan = Plan { created: None, stored: true, fresh: false };
        assert_eq!(plan.start(&positions, "s", &STORED, modes).resumed, Resumed::Mismatched);
        let fresh = Plan { fresh: true, ..plan };
        let start = fresh.start(&positions, "s", &STORED, modes);
        assert_eq!((start.from, start.resumed), (Lsn(500), Resumed::Fresh));
        let unstored = Plan { stored: false, ..fresh };
        assert_eq!(unstored.start(&positions, "s", &STORED, modes).from, Lsn(700));
    }

    #[test]
    fn only_the_fail_action_stops_on_a_flush_timeout() {
        let after = Duration::from_secs(1);
        let failed = FlushTimeout::Fail.expire(Lsn(5), after);
        assert!(matches!(failed, Err(Error::FlushTimeout(Lsn(5)))));
        assert!(FlushTimeout::Warn.expire(Lsn(5), after).is_ok());
        assert!(FlushTimeout::Ignore.expire(Lsn(5), after).is_ok());
    }

    #[test]
    fn the_slot_xmin_schedule_keeps_a_fixed_rate() {
        let every = Duration::from_millis(100);
        let mut schedule = Schedule::new(every);
        let start = schedule.next - every;
        assert!(!schedule.elapsed_at(start + Duration::from_millis(99)));
        assert!(schedule.elapsed_at(start + Duration::from_millis(130)));
        assert_eq!(schedule.next, start + Duration::from_millis(200));
        assert!(schedule.elapsed_at(start + Duration::from_millis(450)));
        assert_eq!(schedule.next, start + Duration::from_millis(500));
        assert!(schedule.elapsed_at(start + Duration::from_millis(500)));
        assert_eq!(schedule.next, start + Duration::from_millis(600));
        assert!(!Schedule::new(Duration::MAX).elapsed());
    }

    #[test]
    fn a_due_time_waits_for_the_next_turn_of_the_schedule() {
        let every = Duration::from_millis(500);
        let schedule = Schedule::new(every);
        let start = schedule.next - every;
        let at = |millis| Duration::from_millis(millis);
        assert_eq!(schedule.until_at(start, at(0)), at(500));
        assert_eq!(schedule.until_at(start, at(500)), at(500));
        assert_eq!(schedule.until_at(start, at(501)), at(1000));
        assert_eq!(schedule.until_at(start + at(200), at(1300)), at(1300));
        assert_eq!(schedule.until_at(start + at(200), at(1301)), at(1800));
        assert_eq!(schedule.until_at(start + at(700), at(10)), at(300));
        assert_eq!(schedule.until_at(start + at(1000), at(0)), at(0));
        assert_eq!(schedule.until_at(start + at(700), at(0)), at(0));
    }

    #[test]
    fn the_driver_flushes_keepalives_only_when_nothing_is_pending() {
        let mut feedback = Feedback::new(Flush::ConnectorAndDriver, Lsn(10));
        feedback.keepalive(Lsn(20));
        assert_eq!(feedback.status(), [Lsn(20), Lsn(20), Lsn(0)]);
        feedback.receive(Lsn(30));
        feedback.keepalive(Lsn(40));
        assert_eq!(feedback.status(), [Lsn(40), Lsn(20), Lsn(0)]);
        feedback.confirm(Lsn(35));
        assert_eq!(feedback.status(), [Lsn(40), Lsn(35), Lsn(35)]);
        feedback.keepalive(Lsn(50));
        assert_eq!(feedback.status(), [Lsn(50), Lsn(50), Lsn(35)]);
    }

    #[test]
    fn only_the_connector_confirms_and_only_after_a_message() {
        let mut connector = Feedback::new(Flush::Connector, Lsn(10));
        connector.confirm(Lsn(15));
        connector.keepalive(Lsn(20));
        assert_eq!(connector.status(), [Lsn(20), Lsn(0), Lsn(0)]);
        connector.receive(Lsn(25));
        connector.confirm(Lsn(30));
        assert_eq!(connector.status(), [Lsn(25), Lsn(30), Lsn(30)]);
        let mut manual = Feedback::new(Flush::Manual, Lsn(10));
        manual.receive(Lsn(25));
        manual.confirm(Lsn(30));
        assert_eq!(manual.status(), [Lsn(25), Lsn(0), Lsn(0)]);
    }
}
