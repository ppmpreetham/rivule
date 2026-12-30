use std::fmt::Display;
use std::time::Duration;

use pg_walstream::Lsn;
use tokio::time::Instant;

pub struct Search {
    every: Option<Duration>,
    stored: Lsn,
    started: Instant,
    progressed: Instant,
    warned: Instant,
    last: Option<Lsn>,
    mismatched: bool,
}

impl Search {
    pub fn new(every: Option<Duration>, stored: Lsn, mismatched: bool) -> Self {
        tracing::info!("Searching for WAL resume position");
        let now = Instant::now();
        Self { every, stored, started: now, progressed: now, warned: now, last: None, mismatched }
    }

    pub fn received(&mut self, lsn: Lsn) {
        if lsn != Lsn::ZERO && self.last.is_none_or(|last| lsn > last) {
            self.last = Some(lsn);
            self.progressed = Instant::now();
            self.warned = self.progressed;
        }
    }

    pub fn until_due(&self) -> Option<Duration> {
        self.every.map(|every| every.saturating_sub(self.warned.elapsed()))
    }

    pub fn check(&mut self) {
        if !self.until_due().is_some_and(|due| due.is_zero()) {
            return;
        }
        self.warned = Instant::now();
        let last: &dyn Display = match &self.last {
            Some(lsn) => lsn,
            None => &"none",
        };
        let cause = if self.mismatched {
            "A mismatch between the stored offset and the replication slot was reported at startup, so the search cannot end before new changes are written to the WAL; review the 'offset.mismatch.strategy' setting."
        } else {
            "No new WAL activity has been received from the server; the search ends once new changes are written to the WAL."
        };
        tracing::warn!(
            "The search for the WAL resume position has been running for {} ms and has not received a new LSN from the server for {} ms (last received LSN '{last}', stored offset LSN '{}'). {cause} Consider generating WAL traffic on a quiet database, for example with 'heartbeat.action.query'.",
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
        let mut search = Search::new(Some(every), Lsn(9), false);
        sleep(every);
        assert_eq!(search.until_due(), Some(Duration::ZERO));
        search.received(Lsn(20));
        assert_ne!(search.until_due(), Some(Duration::ZERO));
        sleep(every);
        search.received(Lsn(20));
        search.received(Lsn::ZERO);
        assert_eq!(search.until_due(), Some(Duration::ZERO));
        search.check();
        assert_ne!(search.until_due(), Some(Duration::ZERO));
    }

    #[test]
    fn without_an_interval_the_search_never_warns() {
        let search = Search::new(None, Lsn(9), true);
        assert_eq!(search.until_due(), None);
    }
}
