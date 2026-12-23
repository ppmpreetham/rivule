use pg_walstream::Lsn;
use tokio_postgres::SimpleQueryRow;

use super::error::Error;
use super::message::Logical;

const XLOG_DATA: u8 = b'w';
const EPOCH_MICROS: i64 = 946_684_800_000_000;
const KEEPALIVE: u8 = b'k';

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Datum<'a> {
    Null,
    Unchanged,
    Text(&'a str),
}

#[derive(Debug, Clone, Copy)]
pub enum Tuple<'a> {
    Wire { count: u16, body: Reader<'a> },
    Row(&'a SimpleQueryRow),
    Picked(&'a SimpleQueryRow, &'a [Option<usize>]),
}

impl<'a> Tuple<'a> {
    pub fn data(self) -> impl Iterator<Item = Datum<'a>> {
        let (count, mut body) = match self {
            Self::Wire { count, body } => (usize::from(count), body),
            Self::Row(row) => (row.len(), Reader(&[])),
            Self::Picked(_, at) => (at.len(), Reader(&[])),
        };
        (0..count).map(move |column| match self {
            Self::Wire { .. } => body.datum().unwrap_or(Datum::Null),
            Self::Row(row) => row.get(column).map_or(Datum::Null, Datum::Text),
            Self::Picked(row, at) => at
                .get(column)
                .copied()
                .flatten()
                .and_then(|at| row.get(at))
                .map_or(Datum::Null, Datum::Text),
        })
    }
}

#[derive(Debug)]
pub enum Frame<'a> {
    Wal { lsn: Lsn, message: Message<'a> },
    Keepalive { end: Lsn, reply: bool },
}

#[derive(Debug)]
pub enum Message<'a> {
    Begin { commit: Lsn, micros: i64, xid: u32 },
    Commit,
    Origin { lsn: Lsn, name: &'a str },
    Relation(Relation<'a>),
    Insert { relation: u32, new: Tuple<'a> },
    Update { relation: u32, old: Option<Tuple<'a>>, new: Tuple<'a> },
    Delete { relation: u32, old: Tuple<'a> },
    Truncate(Relations<'a>),
    Logical(Logical<'a>),
    Other,
}

impl Message<'_> {
    pub const fn is_positioned(&self) -> bool {
        !matches!(self, Self::Origin { .. } | Self::Relation(_) | Self::Other)
    }
}

#[derive(Debug)]
pub struct Relation<'a> {
    pub id: u32,
    pub schema: &'a str,
    pub name: &'a str,
    count: u16,
    body: Reader<'a>,
}

#[derive(Debug, Clone, Copy)]
pub struct RelationColumn<'a> {
    pub name: &'a str,
    pub oid: u32,
    pub modifier: i32,
}

impl<'a> Relation<'a> {
    pub fn columns(&self) -> impl Iterator<Item = Result<RelationColumn<'a>, Error>> {
        let mut body = self.body;
        (0..self.count).map(move |_| {
            body.take::<1>()?;
            Ok(RelationColumn {
                name: body.text()?,
                oid: body.u32()?,
                modifier: body.u32()?.cast_signed(),
            })
        })
    }
}

#[derive(Debug)]
pub struct Relations<'a>(&'a [u8]);

impl Relations<'_> {
    pub fn ids(&self) -> impl Iterator<Item = u32> {
        self.0.as_chunks().0.iter().map(|id| u32::from_be_bytes(*id))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (head, rest) = self.0.split_first_chunk().ok_or(Error::Malformed)?;
        self.0 = rest;
        Ok(*head)
    }

    fn u8(&mut self) -> Result<u8, Error> {
        self.take().map(u8::from_be_bytes)
    }

    fn u16(&mut self) -> Result<u16, Error> {
        self.take().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Result<u32, Error> {
        self.take().map(u32::from_be_bytes)
    }

    fn u64(&mut self) -> Result<u64, Error> {
        self.take().map(u64::from_be_bytes)
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8], Error> {
        let (head, rest) = self.0.split_at_checked(length).ok_or(Error::Malformed)?;
        self.0 = rest;
        Ok(head)
    }

    fn text(&mut self) -> Result<&'a str, Error> {
        let end = self.0.iter().position(|&byte| byte == 0).ok_or(Error::Malformed)?;
        let text = self.bytes(end)?;
        self.u8()?;
        str::from_utf8(text).map_err(|_| Error::Malformed)
    }

    fn datum(&mut self) -> Result<Datum<'a>, Error> {
        match self.u8()? {
            b'n' => Ok(Datum::Null),
            b'u' => Ok(Datum::Unchanged),
            b't' => {
                let length = self.u32()? as usize;
                let text = str::from_utf8(self.bytes(length)?).map_err(|_| Error::Malformed)?;
                Ok(Datum::Text(text))
            }
            _ => Err(Error::Malformed),
        }
    }

    fn tuple(&mut self) -> Result<Tuple<'a>, Error> {
        let count = self.u16()?;
        let body = *self;
        (0..count).try_for_each(|_| self.datum().map(drop))?;
        Ok(Tuple::Wire { count, body })
    }

    fn update(&mut self) -> Result<Message<'a>, Error> {
        let relation = self.u32()?;
        let old = if self.u8()? == b'N' {
            None
        } else {
            let old = self.tuple()?;
            self.u8()?;
            Some(old)
        };
        Ok(Message::Update { relation, old, new: self.tuple()? })
    }

    fn message(&mut self) -> Result<Message<'a>, Error> {
        Ok(match self.u8()? {
            b'B' => Message::Begin {
                commit: Lsn(self.u64()?),
                micros: self.u64()?.cast_signed() + EPOCH_MICROS,
                xid: self.u32()?,
            },
            b'C' => Message::Commit,
            b'O' => Message::Origin { lsn: Lsn(self.u64()?), name: self.text()? },
            b'R' => {
                let (id, schema, name) = (self.u32()?, self.text()?, self.text()?);
                self.u8()?;
                Message::Relation(Relation { id, schema, name, count: self.u16()?, body: *self })
            }
            b'I' => {
                let relation = self.u32()?;
                self.u8()?;
                Message::Insert { relation, new: self.tuple()? }
            }
            b'U' => self.update()?,
            b'D' => {
                let relation = self.u32()?;
                self.u8()?;
                Message::Delete { relation, old: self.tuple()? }
            }
            b'T' => {
                let count = self.u32()? as usize;
                self.u8()?;
                Message::Truncate(Relations(self.bytes(count * 4)?))
            }
            b'M' => {
                let transactional = self.u8()? == 1;
                self.u64()?;
                let (prefix, length) = (self.text()?, self.u32()? as usize);
                Message::Logical(Logical { transactional, prefix, content: self.bytes(length)? })
            }
            _ => Message::Other,
        })
    }
}

impl<'a> TryFrom<&'a [u8]> for Frame<'a> {
    type Error = Error;

    fn try_from(bytes: &'a [u8]) -> Result<Self, Error> {
        let mut reader = Reader(bytes);
        match reader.u8()? {
            XLOG_DATA => {
                let lsn = Lsn(reader.u64()?);
                reader.take::<16>()?;
                Ok(Self::Wal { lsn, message: reader.message()? })
            }
            KEEPALIVE => {
                let end = Lsn(reader.u64()?);
                reader.take::<8>()?;
                Ok(Self::Keepalive { end, reply: reader.u8()? == 1 })
            }
            _ => Err(Error::Malformed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Datum, Error, Frame, Message};

    fn wal(message: &[u8]) -> Vec<u8> {
        [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], message].concat()
    }

    #[test]
    fn update_borrows_both_tuples() {
        let bytes = wal(b"U\0\0\0\x09K\0\x02t\0\0\0\x011nN\0\x03t\0\0\0\x012ut\0\0\0\x02hi");
        let Ok(Frame::Wal {
            message: Message::Update { relation: 9, old: Some(old), new }, ..
        }) = Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        assert!(old.data().eq([Datum::Text("1"), Datum::Null]));
        assert!(new.data().eq([Datum::Text("2"), Datum::Unchanged, Datum::Text("hi")]));
    }

    #[test]
    fn logical_messages_borrow_their_content() {
        let bytes = wal(b"M\x01\0\0\0\0\0\0\0\x09tag\0\0\0\0\x02\0\xff");
        let Ok(Frame::Wal { message: Message::Logical(message), .. }) =
            Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        assert_eq!(
            (message.transactional, message.prefix, message.content),
            (true, "tag", &[0, 255][..])
        );
    }

    #[test]
    fn truncated_messages_are_errors() {
        let bytes = wal(b"I\0\0\0\x09N\0\x01t\0\0\0\x05abc");
        assert!(matches!(Frame::try_from(bytes.as_slice()), Err(Error::Malformed)));
    }
}
