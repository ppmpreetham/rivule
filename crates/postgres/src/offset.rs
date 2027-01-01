use std::fmt::{Display, Formatter, Result as Formatted};

use arrayvec::ArrayString;
use chrono::DateTime;
use pg_walstream::Lsn;
use rivule_core::{Civil, Iso};
use rivule_engine::{Collection, Part, Position, Transaction};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::incremental::Queue;
use super::slot::JavaLsn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Offset {
    pub lsn: Lsn,
    #[serde(rename = "lsn_proc")]
    pub processed: Lsn,
    #[serde(rename = "lsn_commit")]
    pub commit: Option<Lsn>,
    #[serde(rename = "lsn_events_processed", default)]
    pub events: u64,
    #[serde(
        rename = "txId",
        default,
        deserialize_with = "known",
        skip_serializing_if = "Option::is_none"
    )]
    pub xid: Option<u64>,
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub xmin: Option<u32>,
    #[serde(rename = "ts_usec")]
    pub micros: i64,
}

fn known<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    Ok(Option::<u64>::deserialize(deserializer)?.filter(|&xid| xid != 0))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Saved {
    #[serde(flatten)]
    pub offset: Offset,
    #[serde(flatten)]
    pub queue: Queue,
    #[serde(flatten)]
    pub transaction: Transaction,
    #[serde(skip)]
    pub unsaved: bool,
}

pub enum Stored {
    Saved(Box<Saved>),
    Empty,
    Running,
}

impl Stored {
    pub fn saved(self) -> Option<Saved> {
        match self {
            Self::Saved(saved) => Some(*saved),
            Self::Empty | Self::Running => None,
        }
    }
}

impl<'de> Deserialize<'de> for Stored {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        match value.as_object() {
            Some(map) if map.is_empty() => return Ok(Self::Empty),
            Some(map) if map.contains_key("snapshot") && !map.contains_key("lsn") => {
                return Ok(Self::Running);
            }
            _ => {}
        }
        Saved::deserialize(value)
            .map(|saved| Self::Saved(Box::new(saved)))
            .map_err(D::Error::custom)
    }
}

#[derive(Serialize)]
pub struct Current<'a> {
    #[serde(flatten)]
    pub offset: Offset,
    #[serde(flatten)]
    pub queue: &'a Queue,
    #[serde(flatten)]
    pub transaction: &'a Transaction,
}

#[derive(Clone, Copy)]
pub struct Spot<'a> {
    pub offset: Offset,
    pub held: Option<Offset>,
    pub transaction: &'a Transaction,
}

impl Current<'_> {
    pub fn entries(&self) -> usize {
        self.offset.entries(false) + self.queue.stored() + self.transaction.stored()
    }
}

impl Spot<'_> {
    pub fn kept(&self, changed: bool) -> Offset {
        if changed { self.offset } else { self.held.unwrap_or(self.offset) }
    }

    pub fn current<'q>(&'q self, queue: &'q Queue) -> Current<'q> {
        Current { offset: self.kept(queue.changed), queue, transaction: self.transaction }
    }
}

#[derive(Default)]
pub struct Kept {
    pub saved: Option<Saved>,
    pub replicated: bool,
}

pub struct JavaContext<'a> {
    pub saved: &'a Saved,
    pub server: &'a str,
    pub database: &'a str,
}

struct JavaInstant(i64);

impl Display for JavaInstant {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let Some(at) = DateTime::from_timestamp_micros(self.0) else {
            return write!(f, "{}", self.0);
        };
        let fraction = self.0.rem_euclid(1_000_000);
        let width = match fraction {
            0 => None,
            _ if fraction % 1000 == 0 => Some(3),
            _ => Some(6),
        };
        let at = at.naive_utc();
        write!(f, "{}", Iso { date: Some(Civil::from(at.date())), time: at.time(), width })
    }
}

impl Display for JavaContext<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let Self { saved, server, database } = self;
        let Offset { lsn, processed, commit, xid, micros, .. } = saved.offset;
        let (lsn, processed) = (JavaLsn(Some(lsn)), JavaLsn(Some(processed)));
        let commit = JavaLsn(Some(commit.unwrap_or(saved.offset.processed)));
        write!(
            f,
            "PostgresOffsetContext [sourceInfoSchema=Schema{{io.debezium.connector.postgresql.Source:STRUCT}}, sourceInfo=source_info[server='{server}'db='{database}', lsn={lsn}"
        )?;
        if let Some(xid) = xid {
            write!(f, ", txId={xid}")?;
        }
        write!(
            f,
            ", lastCommitLsn={commit}, timestamp={}, snapshot=FALSE, schema=, table=], lastSnapshotRecord=false, lastCompletelyProcessedLsn={processed}, lastCommitLsn={commit}, streamingStoppingLsn=null, transactionContext={}, incrementalSnapshotContext={}]",
            JavaInstant(micros),
            saved.transaction.java_context(),
            saved.queue.java_context(),
        )
    }
}

impl Saved {
    pub fn settle(&mut self, offset: Offset, transaction: &Transaction) {
        self.offset = offset;
        self.transaction.assign(transaction);
    }
}

pub struct Mark {
    id: ArrayString<20>,
    lsn: Lsn,
    micros: i64,
    entries: usize,
}

impl Display for Mark {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        write!(f, ":{}", self.lsn.0)
    }
}

impl Mark {
    pub fn new(offset: &Offset, lsn: Lsn) -> Self {
        let mut id = ArrayString::new();
        if let Some(xid) = offset.xid {
            id.push_str(itoa::Buffer::new().format(xid));
        }
        Self { id, lsn, micros: offset.micros, entries: offset.entries(false) }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn position<'t>(&'t self, context: &'t mut Transaction) -> Position<'t> {
        let ts_ms = self.micros.div_euclid(1000);
        Position { context, suffix: self, ts_ms, entries: self.entries }
    }

    pub fn part<'t>(
        &'t self,
        context: &'t mut Transaction,
        transactional: bool,
        collection: Collection<'t>,
    ) -> Part<'t> {
        let id = transactional.then_some(self.id());
        Part { position: self.position(context), id, collection }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    Live,
    Transaction,
    Event { last: Lsn, processed: u64 },
}

pub const fn entries(commit: bool, xmin: bool, snapshot: bool) -> usize {
    commit as usize + xmin as usize + if snapshot { 7 } else { 6 }
}

impl Offset {
    pub const fn entries(&self, snapshot: bool) -> usize {
        let counted = self.xid.is_some() as usize + (self.events > 0) as usize;
        entries(self.commit.is_some(), self.xmin.is_some(), snapshot) + counted - 2
    }

    pub const fn starting(lsn: Lsn, xid: Option<u64>, micros: i64) -> Self {
        Self { lsn, processed: lsn, commit: None, events: 0, xid, xmin: None, micros }
    }

    pub fn flushed(&self) -> Lsn {
        self.commit.unwrap_or(self.processed)
    }

    pub fn begin(&mut self, commit: Lsn, xid: u32, micros: i64) -> Resume {
        if commit < self.processed {
            return Resume::Transaction;
        }
        let resume = if self.events > 0 && self.xid == Some(u64::from(xid)) {
            Resume::Event { last: self.lsn, processed: self.events }
        } else {
            self.events = 0;
            Resume::Live
        };
        (self.xid, self.micros) = (Some(u64::from(xid)), micros);
        resume
    }

    pub const fn commit(&mut self, lsn: Lsn) {
        (self.lsn, self.processed, self.commit, self.events) = (lsn, lsn, Some(lsn), 0);
    }

    pub const fn pass(&mut self, lsn: Lsn) {
        self.commit(lsn);
        self.processed = Lsn(lsn.0 + 1);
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
    use rivule_engine::Transaction;

    use super::{JavaContext, Lsn, Mark, Offset, Queue, Resume, Saved, Spot, Stored};

    const OFFSET: Offset = Offset {
        lsn: Lsn(50),
        processed: Lsn(40),
        commit: Some(Lsn(40)),
        events: 2,
        xid: Some(7),
        xmin: None,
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
    fn the_slot_is_confirmed_at_the_last_commit() {
        let mut offset = OFFSET;
        assert_eq!(offset.flushed(), Lsn(40));
        offset.pass(Lsn(80));
        assert_eq!(offset.flushed(), Lsn(80));
        assert_eq!(Offset::starting(Lsn(9), Some(1), 0).flushed(), Lsn(9));
    }

    #[test]
    fn the_slot_xmin_is_saved_but_not_read_back() -> Result<(), serde_json::Error> {
        let offset = Offset { xmin: Some(812), ..OFFSET };
        let text = serde_json::to_string(&offset)?;
        assert!(text.contains(r#""txId":7,"xmin":812,"#));
        assert_eq!(serde_json::from_str::<Offset>(&text)?.xmin, None);
        Ok(())
    }

    #[test]
    fn a_snapshot_keeps_the_full_xid8_until_a_streamed_transaction() -> Result<(), serde_json::Error>
    {
        let full = (1 << 32) + 7;
        let mut offset = Offset::starting(Lsn(9), Some(full), 0);
        assert!(serde_json::to_string(&offset)?.contains(r#""txId":4294967303,"#));
        assert_eq!(
            serde_json::from_str::<Offset>(&serde_json::to_string(&offset)?)?.xid,
            Some(full)
        );
        offset.begin(Lsn(10), 7, 0);
        assert_eq!(offset.xid, Some(7));
        Ok(())
    }

    #[test]
    fn a_standby_start_leaves_the_txid_out_as_java() -> Result<(), serde_json::Error> {
        let offset = Offset::starting(Lsn(9), None, 0);
        let text = serde_json::to_string(&offset)?;
        assert_eq!(
            text,
            r#"{"lsn":9,"lsn_proc":9,"lsn_commit":null,"lsn_events_processed":0,"ts_usec":0}"#
        );
        let java = r#"{"lsn_proc":9,"lsn":9,"ts_usec":0}"#;
        assert_eq!(serde_json::from_str::<Offset>(java)?.xid, None);
        let older = r#"{"lsn_proc":9,"lsn":9,"txId":0,"ts_usec":0}"#;
        assert_eq!(serde_json::from_str::<Offset>(older)?.xid, None);
        assert_eq!(Mark::new(&offset, Lsn(9)).id(), "");
        Ok(())
    }

    fn java_text(stored: &str) -> Result<String, serde_json::Error> {
        let saved = serde_json::from_str::<Saved>(stored)?;
        Ok(JavaContext { saved: &saved, server: "srv", database: "cdc" }.to_string())
    }

    #[test]
    fn the_unavailable_offset_is_shown_as_java_to_string() -> Result<(), serde_json::Error> {
        let stored = r#"{"lsn_proc":29873104,"lsn_events_processed":1,"lsn":29873104,"txId":756,"ts_usec":1798783673832706}"#;
        assert_eq!(
            java_text(stored)?,
            "PostgresOffsetContext [sourceInfoSchema=Schema{io.debezium.connector.postgresql.Source:STRUCT}, sourceInfo=source_info[server='srv'db='cdc', lsn=LSN{0/1C7D3D0}, txId=756, lastCommitLsn=LSN{0/1C7D3D0}, timestamp=2027-01-01T06:07:53.832706Z, snapshot=FALSE, schema=, table=], lastSnapshotRecord=false, lastCompletelyProcessedLsn=LSN{0/1C7D3D0}, lastCommitLsn=LSN{0/1C7D3D0}, streamingStoppingLsn=null, transactionContext=TransactionContext [currentTransactionId=null, perTableEventCount={}, totalEventCount=0], incrementalSnapshotContext=IncrementalSnapshotContext [windowOpened=false, chunkEndPosition=null, dataCollectionsToSnapshot=[], lastEventKeySent=null, maximumKey=null]]"
        );
        let stored = r#"{"lsn":80,"lsn_proc":64,"lsn_commit":48,"ts_usec":1500000,"transaction_id":"9","transaction_data_collection_order_s.a":1,"transaction_data_collection_order_s.b":2}"#;
        let text = java_text(stored)?;
        assert!(text.contains(
            "lsn=LSN{0/50}, lastCommitLsn=LSN{0/30}, timestamp=1970-01-01T00:00:01.500Z,"
        ));
        assert!(text.contains("lastCompletelyProcessedLsn=LSN{0/40}, lastCommitLsn=LSN{0/30},"));
        let context = text.split_once("transactionContext=").map(|(_, rest)| rest);
        let context = context.and_then(|rest| rest.split_once(", incrementalSnapshotContext"));
        assert_eq!(
            context.map(|(context, _)| context),
            Some(
                "TransactionContext [currentTransactionId=9, perTableEventCount={s.b=2, s.a=1}, totalEventCount=3]"
            )
        );
        let zero = java_text(r#"{"lsn":1,"lsn_proc":1,"ts_usec":0}"#)?;
        assert!(
            zero.contains("lsn=LSN{0/1}, lastCommitLsn=LSN{0/1}, timestamp=1970-01-01T00:00:00Z,")
        );
        Ok(())
    }

    #[test]
    fn an_empty_offset_of_a_notification_is_kept_apart() -> Result<(), serde_json::Error> {
        assert!(matches!(serde_json::from_str::<Stored>("{}")?, Stored::Empty));
        let running = serde_json::from_str::<Stored>(crate::snapshot::RUNNING)?;
        assert!(matches!(running, Stored::Running));
        let java = r#"{"lsn_proc":9,"lsn":9,"ts_usec":0}"#;
        let stored = serde_json::from_str::<Stored>(java)?.saved();
        assert_eq!(stored.map(|saved| saved.offset.lsn), Some(Lsn(9)));
        let error = serde_json::from_str::<Stored>(r#"{"ts_usec":0}"#).err();
        assert!(error.is_some_and(|error| error.to_string().contains("lsn")));
        Ok(())
    }

    #[test]
    fn a_notification_carries_the_position_a_checkpoint_would_save() -> Result<(), serde_json::Error>
    {
        let transaction = Transaction::default();
        let mut queue = Queue::default();
        let held = Offset { lsn: Lsn(30), ..OFFSET };
        let spot = Spot { offset: OFFSET, held: Some(held), transaction: &transaction };
        let saved = serde_json::to_value(spot.current(&queue))?;
        assert_eq!(saved["lsn"], 30);
        assert_eq!(serde_json::from_value::<Saved>(saved)?.offset, held);
        queue.changed = true;
        assert_eq!(spot.current(&queue).offset, OFFSET);
        assert_eq!((OFFSET.entries(false), held.entries(true)), (7, 8));
        assert_eq!(Offset::starting(Lsn(9), None, 0).entries(false), 4);
        assert_eq!(Offset { events: 0, ..OFFSET }.entries(false), 6);
        assert_eq!(spot.current(&queue).entries(), 7);
        Ok(())
    }

    #[test]
    fn a_passed_message_is_not_read_again() {
        let mut offset = OFFSET;
        offset.pass(Lsn(80));
        assert_eq!((offset.processed, offset.commit, offset.events), (Lsn(81), Some(Lsn(80)), 0));
    }

    #[test]
    fn events_with_one_lsn_are_counted() {
        let mut offset = OFFSET;
        offset.advance(Lsn(50));
        assert_eq!(offset.events, 3);
        offset.advance(Lsn(51));
        assert_eq!(offset.events, 1);
    }

    #[test]
    fn transaction_counters_are_saved_with_the_offset() -> Result<(), serde_json::Error> {
        let java = r#"{"transaction_id":"776","lsn_proc":40,"messageType":"INSERT","transaction_data_collection_order_s1.a":5,"lsn_commit":40,"lsn":50,"txId":776,"ts_usec":0,"lsn_events_processed":1,"transaction_data_collection_order_s2.a":2}"#;
        let saved = serde_json::from_str::<Saved>(java)?;
        assert!(saved.transaction.is_open());
        assert_eq!(
            serde_json::to_string(&saved)?,
            r#"{"lsn":50,"lsn_proc":40,"lsn_commit":40,"lsn_events_processed":1,"txId":776,"ts_usec":0,"transaction_id":"776","transaction_data_collection_order_s1.a":5,"transaction_data_collection_order_s2.a":2}"#
        );
        Ok(())
    }
}
