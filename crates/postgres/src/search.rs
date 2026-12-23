use std::fmt::Display;
use std::time::Duration;

use pg_walstream::Lsn;
use tokio::time::Instant;

pub struct Search {
    every: Duration,
    stored: Lsn,
    started: Instant,
    progressed: Instant,
    warned: Instant,
    last: Option<Lsn>,
}

impl Search {
    pub fn new(every: Duration, stored: Lsn) -> Self {
        let now = Instant::now();
        Self { every, stored, started: now, progressed: now, warned: now, last: None }
    }

    pub fn received(&mut self, lsn: Lsn) {
        if lsn != Lsn::ZERO && self.last.is_none_or(|last| lsn > last) {
            self.last = Some(lsn);
            self.progressed = Instant::now();
            self.warned = self.progressed;
        }
    }

    pub fn until_due(&self) -> Duration {
        self.every.saturating_sub(self.warned.elapsed())
    }

    pub fn check(&mut self) {
        if !self.until_due().is_zero() {
            return;
        }
        self.warned = Instant::now();
        let last: &dyn Display = match &self.last {
            Some(lsn) => lsn,
            None => &"none",
        };
        tracing::warn!(
            "The search for the WAL resume position has been running for {} ms and has not received a new LSN from the server for {} ms (last received LSN '{last}', stored offset LSN '{}'). A mismatch between the stored offset and the replication slot was reported at startup, so the search cannot end before new changes are written to the WAL; review the 'offset.mismatch.strategy' setting. Consider generating WAL traffic on a quiet database, for example with 'heartbeat.action.query'.",
            self.started.elapsed().as_millis(),
            self.progressed.elapsed().as_millis(),
            self.stored
        );
    }
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;
    use std::time::Duration;

    use pg_walstream::Lsn;

    use super::Search;

    #[test]
    fn only_a_newer_lsn_restarts_the_warning_interval() {
        let every = Duration::from_millis(40);
        let mut search = Search::new(every, Lsn(9));
        sleep(every);
        assert!(search.until_due().is_zero());
        search.received(Lsn(20));
        assert!(!search.until_due().is_zero());
        sleep(every);
        search.received(Lsn(20));
        search.received(Lsn::ZERO);
        assert!(search.until_due().is_zero());
        search.check();
        assert!(!search.until_due().is_zero());
    }
}
