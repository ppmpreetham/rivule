use std::fs::{File, read, rename};
use std::io::ErrorKind;
use std::path::Path;

use pg_walstream::Lsn;
use serde::{Deserialize, Serialize};

use super::error::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Offset {
    pub lsn: Lsn,
    #[serde(rename = "lsn_proc")]
    pub processed: Lsn,
    #[serde(rename = "lsn_commit")]
    pub commit: Option<Lsn>,
    #[serde(rename = "lsn_events_processed")]
    pub events: u64,
    #[serde(rename = "txId")]
    pub xid: u32,
    #[serde(rename = "ts_usec")]
    pub micros: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    Live,
    Transaction,
    Event { last: Lsn, processed: u64 },
}

impl Offset {
    pub fn load(path: &Path) -> Result<Option<Self>, Error> {
        match read(path) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn save(&self, path: &Path) -> Result<(), Error> {
        let draft = path.with_extension("tmp");
        let mut file = File::create(&draft)?;
        serde_json::to_writer(&mut file, self)?;
        file.sync_all()?;
        Ok(rename(draft, path)?)
    }

    pub const fn starting(lsn: Lsn, xid: u32, micros: i64) -> Self {
        Self { lsn, processed: lsn, commit: None, events: 0, xid, micros }
    }

    pub fn catch_up(&mut self, lsn: Lsn) {
        self.processed = self.processed.max(lsn);
    }

    pub fn begin(&mut self, commit: Lsn, xid: u32, micros: i64) -> Resume {
        if commit < self.processed {
            return Resume::Transaction;
        }
        let resume = if self.events > 0 && self.xid == xid {
            Resume::Event { last: self.lsn, processed: self.events }
        } else {
            self.events = 0;
            Resume::Live
        };
        (self.xid, self.micros) = (xid, micros);
        resume
    }

    pub const fn commit(&mut self, lsn: Lsn) {
        (self.lsn, self.processed, self.commit, self.events) = (lsn, lsn, Some(lsn), 0);
    }

    pub fn advance(&mut self, lsn: Lsn) {
        self.events = if self.lsn == lsn { self.events + 1 } else { 1 };
        self.lsn = lsn;
    }
}

impl Resume {
    pub fn accepts(&mut self, lsn: Lsn) -> bool {
        match self {
            Self::Live => true,
            Self::Transaction => false,
            Self::Event { last, processed } => {
                let repeated = lsn < *last || lsn == *last && *processed > 0;
                *processed -= u64::from(repeated && lsn == *last);
                !repeated
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Lsn, Offset, Resume};

    const OFFSET: Offset = Offset {
        lsn: Lsn(50),
        processed: Lsn(40),
        commit: Some(Lsn(40)),
        events: 2,
        xid: 7,
        micros: 0,
    };

    #[test]
    fn finished_transactions_are_skipped() {
        let mut offset = OFFSET;
        assert_eq!(offset.begin(Lsn(39), 6, 0), Resume::Transaction);
        assert_eq!(offset, OFFSET);
    }

    #[test]
    fn a_half_read_transaction_resumes_after_its_last_event() {
        let mut offset = OFFSET;
        let mut resume = offset.begin(Lsn(60), 7, 0);
        let accepted = [45, 50, 50, 50, 55].map(|lsn| resume.accepts(Lsn(lsn)));
        assert_eq!(accepted, [false, false, false, true, true]);
    }

    #[test]
    fn idle_progress_keeps_the_last_event() {
        let mut offset = OFFSET;
        offset.catch_up(Lsn(90));
        offset.catch_up(Lsn(80));
        assert_eq!(
            (offset.processed, offset.lsn, offset.commit),
            (Lsn(90), Lsn(50), Some(Lsn(40)))
        );
    }

    #[test]
    fn events_with_one_lsn_are_counted() {
        let mut offset = OFFSET;
        offset.advance(Lsn(50));
        assert_eq!(offset.events, 3);
        offset.advance(Lsn(51));
        assert_eq!(offset.events, 1);
    }
}
