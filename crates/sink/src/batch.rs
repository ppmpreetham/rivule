use std::mem::take;
use std::ops::Range;
use std::str::Utf8Error;

use bytes::Bytes;

type Span = Range<usize>;

#[derive(Debug, Default)]
pub struct Batch {
    draft: Vec<u8>,
    bytes: Bytes,
    records: Vec<Record>,
    headers: Vec<(Span, Span)>,
    late: Vec<(Span, Span)>,
    null: Option<&'static [u8]>,
}

#[derive(Debug)]
struct Record {
    topic: Span,
    partition: Option<i32>,
    key: Option<Span>,
    value: Option<Span>,
    headers: Span,
}

#[derive(Debug, Clone, Copy)]
pub struct Message<'b> {
    pub topic: &'b str,
    pub partition: Option<i32>,
    pub key: Option<&'b [u8]>,
    pub value: Option<&'b [u8]>,
    headers: &'b [(Span, Span)],
    bytes: &'b Bytes,
}

pub struct Draft<'b> {
    batch: &'b mut Batch,
    record: Record,
}

impl Batch {
    #[must_use]
    pub fn new(null: Option<&'static [u8]>) -> Self {
        Self { null, ..Self::default() }
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.records.len()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn clear(&mut self) {
        self.draft = take(&mut self.bytes).into();
        self.draft.clear();
        self.records.clear();
        self.headers.clear();
    }

    pub fn seal(&mut self) {
        self.bytes = take(&mut self.draft).into();
    }

    pub fn messages(&self) -> impl ExactSizeIterator<Item = Message<'_>> + Clone {
        self.records.iter().map(|record| Message {
            topic: text(&self.bytes, &record.topic),
            partition: record.partition,
            key: record.key.as_ref().map(|key| &self.bytes[key.start..key.end]),
            value: record.value.as_ref().map(|value| &self.bytes[value.start..value.end]),
            headers: &self.headers[record.headers.start..record.headers.end],
            bytes: &self.bytes,
        })
    }

    pub fn sorted(&self, group: impl Fn(&str) -> &str) -> Vec<Message<'_>> {
        let mut messages = self.messages().collect::<Vec<_>>();
        messages.sort_by(|left, right| group(left.topic).cmp(group(right.topic)));
        messages
    }

    pub fn draft(&mut self, topic: &str) -> Draft<'_> {
        self.late.clear();
        let topic = self.append(topic.as_bytes());
        let headers = self.headers.len()..self.headers.len();
        let record = Record { topic, partition: None, key: None, value: None, headers };
        Draft { batch: self, record }
    }

    fn append(&mut self, bytes: &[u8]) -> Span {
        let start = self.draft.len();
        self.draft.extend_from_slice(bytes);
        start..self.draft.len()
    }

    fn write<E>(&mut self, write: impl FnOnce(&mut Vec<u8>) -> Result<(), E>) -> Result<Span, E> {
        let start = self.draft.len();
        write(&mut self.draft)?;
        Ok(start..self.draft.len())
    }
}

impl Draft<'_> {
    pub const fn partition(&mut self, partition: Option<i32>) {
        self.record.partition = partition;
    }

    pub fn key<E>(&mut self, write: impl FnOnce(&mut Vec<u8>) -> Result<(), E>) -> Result<(), E> {
        self.record.key = Some(self.batch.write(write)?);
        Ok(())
    }

    pub fn value<E>(&mut self, write: impl FnOnce(&mut Vec<u8>) -> Result<(), E>) -> Result<(), E> {
        self.record.value = Some(self.batch.write(write)?);
        Ok(())
    }

    pub fn header<E>(
        &mut self,
        name: &str,
        write: impl FnOnce(&mut Vec<u8>) -> Result<(), E>,
    ) -> Result<(), E> {
        let name = self.batch.append(name.as_bytes());
        let value = self.batch.write(write)?;
        if self.batch.null.is_some_and(|null| self.batch.draft[value.start..] == *null) {
            return Ok(());
        }
        self.batch.headers.push((name, value));
        Ok(())
    }

    pub fn remove_header(&mut self, name: &str) {
        let Batch { draft, headers, .. } = &mut *self.batch;
        let start = self.record.headers.start;
        let mut kept = start;
        for at in start..headers.len() {
            let (key, _) = &headers[at];
            if draft.get(key.start..key.end) != Some(name.as_bytes()) {
                headers.swap(kept, at);
                kept += 1;
            }
        }
        headers.truncate(kept);
    }

    pub fn late_header(&mut self, name: &str, value: &[u8]) {
        let name = self.batch.append(name.as_bytes());
        let value = self.batch.append(value);
        self.batch.late.push((name, value));
    }

    #[must_use]
    pub fn last_header(&self, name: &str) -> Option<&[u8]> {
        let bytes = &self.batch.draft;
        let headers = self.batch.headers.get(self.record.headers.start..).unwrap_or_default();
        headers
            .iter()
            .rev()
            .find(|(key, _)| bytes.get(key.start..key.end) == Some(name.as_bytes()))
            .and_then(|(_, value)| bytes.get(value.start..value.end))
    }

    pub fn abandon(self) {
        let Batch { draft, headers, late, .. } = &mut *self.batch;
        draft.truncate(self.record.topic.start);
        headers.truncate(self.record.headers.start);
        late.clear();
    }

    pub fn finish(mut self) {
        let Batch { headers, late, .. } = &mut *self.batch;
        headers.append(late);
        self.record.headers.end = self.batch.headers.len();
        self.batch.records.push(self.record);
    }
}

impl<'b> Message<'b> {
    pub fn key_text(&self) -> Result<Option<&'b str>, Utf8Error> {
        self.key.map(str::from_utf8).transpose()
    }

    pub fn value_text(&self) -> Result<&'b str, Utf8Error> {
        str::from_utf8(self.value.unwrap_or_default())
    }

    #[must_use]
    pub fn share(&self, part: &[u8]) -> Bytes {
        self.bytes.slice_ref(part)
    }

    pub fn unique_headers(&self) -> impl Iterator<Item = (&'b str, &'b [u8])> {
        let repeats = |at, name| self.headers().skip(at + 1).any(|(later, _)| later == name);
        self.headers()
            .enumerate()
            .filter(move |&(at, (name, _))| !repeats(at, name))
            .map(|(_, header)| header)
    }

    pub fn headers(&self) -> impl ExactSizeIterator<Item = (&'b str, &'b [u8])> {
        let bytes = &**self.bytes;
        self.headers.iter().map(|(name, value)| (text(bytes, name), &bytes[value.start..value.end]))
    }
}

fn text<'b>(bytes: &'b [u8], span: &Span) -> &'b str {
    str::from_utf8(&bytes[span.start..span.end]).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::Batch;

    fn put(text: &'static str) -> impl FnOnce(&mut Vec<u8>) -> Result<(), Infallible> {
        |out| {
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
    }

    #[test]
    fn messages_borrow_from_one_buffer() -> Result<(), Infallible> {
        let mut batch = Batch::default();
        let mut draft = batch.draft("a");
        draft.key(put("k"))?;
        draft.header("h", put("1"))?;
        draft.header("g", put("2"))?;
        draft.late_header("late", b"4");
        draft.header("h", put("3"))?;
        assert_eq!((draft.last_header("h"), draft.last_header("x")), (Some(&b"3"[..]), None));
        draft.finish();
        batch.draft("b").finish();
        let length = batch.draft.len();
        let mut dropped = batch.draft("c");
        dropped.header("h", put("5"))?;
        dropped.abandon();
        assert_eq!((batch.draft.len(), batch.headers.len()), (length, 4));
        batch.seal();
        let messages = batch.messages().collect::<Vec<_>>();
        assert_eq!(
            (messages[0].topic, messages[0].key, messages[0].value),
            ("a", Some(&b"k"[..]), None)
        );
        assert!(messages[0].headers().eq([
            ("h", &b"1"[..]),
            ("g", b"2"),
            ("h", b"3"),
            ("late", b"4")
        ]));
        assert_eq!((messages[1].topic, messages[1].headers().len()), ("b", 0));
        assert_eq!(messages.len(), 2);
        drop(messages);
        let capacity = batch.bytes.len();
        batch.clear();
        assert!(batch.is_empty() && batch.draft.capacity() >= capacity);
        Ok(())
    }

    #[test]
    fn a_null_marker_leaves_the_header_out() -> Result<(), Infallible> {
        let mut batch = Batch::new(Some(b"\xFF"));
        let mut draft = batch.draft("a");
        draft.header("gone", put("\u{FF}"))?;
        draft.header("text", put("null"))?;
        draft.header("empty", put(""))?;
        draft.header("gone", |out| {
            out.push(0xFF);
            Ok::<_, Infallible>(())
        })?;
        draft.finish();
        batch.seal();
        let message = batch.messages().next();
        let headers = message.iter().flat_map(super::Message::headers);
        assert!(headers.eq([("gone", "\u{FF}".as_bytes()), ("text", b"null"), ("empty", b"")]));
        Ok(())
    }

    #[test]
    fn removing_a_header_keeps_the_order_of_the_others() -> Result<(), Infallible> {
        let mut batch = Batch::default();
        batch.draft("a").header("h", put("0"))?;
        let mut draft = batch.draft("b");
        for (name, value) in [("h", "1"), ("g", "2"), ("h", "3"), ("f", "4")] {
            draft.header(name, put(value))?;
        }
        draft.remove_header("h");
        draft.header("h", put("5"))?;
        draft.finish();
        batch.seal();
        let message = batch.messages().next();
        let headers = message.iter().flat_map(super::Message::headers);
        assert!(headers.eq([("g", &b"2"[..]), ("f", b"4"), ("h", b"5")]));
        Ok(())
    }
}
