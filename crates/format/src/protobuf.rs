use std::fmt::Display;
use std::slice::Iter;

use rivule_core::{SCALED, java_calendar};
use serde::ser::{
    self, Impossible, SerializeMap, SerializeSeq, SerializeStruct, SerializeTuple,
    SerializeTupleStruct,
};
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

use super::proto::{Kind, Message, Moment, Root, Slot};

const TEXT: usize = 1024;
const VARINT: u32 = 0;
const FIXED64: u32 = 1;
const DELIMITED: u32 = 2;
const FIXED32: u32 = 5;
const BILLION: u64 = 1_000_000_000;
const DAY_MILLIS: i64 = 86_400_000;
const SECONDS: std::ops::RangeInclusive<i64> = -62_135_596_800..=253_402_300_799;
const TIME: &str = "Time values must use number of millis greater than 0 and less than 86400000";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("a null cannot be an array element")]
    NullElement,
    #[error("the value does not match its schema: {0}")]
    Mismatch(&'static str),
    #[error("{0}")]
    Custom(Box<str>),
}

impl ser::Error for Error {
    fn custom<T: Display>(message: T) -> Self {
        Self::Custom(message.to_string().into())
    }
}

pub fn encode(root: &Root, value: &impl Serialize, out: &mut Vec<u8>) -> Result<(), Error> {
    out.extend_from_slice(root.index());
    let target = match root {
        Root::Record(message) => Target::Root(message),
        Root::Wrapper(Slot { kind: Kind::Decimal { scale, .. }, .. }) => Target::Decimal(*scale),
        Root::Wrapper(Slot { kind: Kind::Moment(moment), .. }) => Target::Moment(*moment),
        Root::Wrapper(slot) => Target::Field(slot),
    };
    value.serialize(Encoder { out, target })
}

pub fn raw(value: &impl Serialize, out: &mut Vec<u8>) -> Result<(), Error> {
    value.serialize(Encoder { out, target: Target::Raw })
}

#[derive(Clone, Copy)]
enum Target<'m> {
    Root(&'m Message),
    Field(&'m Slot),
    Element(&'m Slot),
    Packed(&'m Slot),
    Decimal(i32),
    Moment(Moment),
    Unscaled,
    Scale,
    Text(u32),
    Byte,
    Raw,
}

struct Encoder<'m, 'o> {
    out: &'o mut Vec<u8>,
    target: Target<'m>,
}

struct Compound<'m, 'o> {
    out: &'o mut Vec<u8>,
    shape: Shape<'m>,
    start: Option<usize>,
}

enum Shape<'m> {
    Message(Iter<'m, Slot>),
    Entries(u32),
    Elements(Target<'m>),
    Scaled(bool),
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value > 0x7f {
        out.push(value.to_le_bytes()[0] | 0x80);
        value >>= 7;
    }
    out.push(value.to_le_bytes()[0]);
}

fn key(out: &mut Vec<u8>, tag: u32, wire: u32) {
    varint(out, u64::from(tag << 3 | wire));
}

fn close(out: &mut Vec<u8>, start: usize) {
    let body = out.len() - start;
    varint(out, body as u64);
    let prefix = out.len() - start - body;
    out[start..].rotate_right(prefix);
}

fn delimited(out: &mut Vec<u8>, tag: u32, bytes: &[u8]) {
    key(out, tag, DELIMITED);
    varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn digits(value: u128) -> u64 {
    value.checked_ilog10().map_or(1, |power| u64::from(power) + 1)
}

pub(crate) fn precision(bytes: &[u8]) -> u64 {
    let negative = bytes.first().is_some_and(|byte| byte & 0x80 != 0);
    let fill = if negative { 0xff } else { 0 };
    if let Some(pad) = 16usize.checked_sub(bytes.len()) {
        let mut wide = [fill; 16];
        wide[pad..].copy_from_slice(bytes);
        return digits(i128::from_be_bytes(wide).unsigned_abs());
    }
    let mut limbs = SmallVec::<[u32; 32]>::from_elem(0, bytes.len().div_ceil(4));
    let mut carry = u16::from(negative);
    for (at, &byte) in bytes.iter().rev().enumerate() {
        let sum = u16::from(byte ^ fill) + carry;
        carry = sum >> 8;
        limbs[at / 4] |= u32::from(sum.to_le_bytes()[0]) << (at % 4 * 8);
    }
    let mut counted = 0;
    loop {
        while limbs.last() == Some(&0) {
            limbs.pop();
        }
        if limbs.len() <= 4 {
            let value = limbs.iter().rev().fold(0, |value, &limb| value << 32 | u128::from(limb));
            return counted + digits(value);
        }
        let mut rest = 0;
        for limb in limbs.iter_mut().rev() {
            let current = rest << 32 | u64::from(*limb);
            *limb = u32::try_from(current / BILLION).unwrap_or(u32::MAX);
            rest = current % BILLION;
        }
        counted += 9;
    }
}

fn unscaled(out: &mut Vec<u8>, bytes: &[u8]) {
    if !bytes.is_empty() {
        delimited(out, 1, bytes);
    }
    key(out, 2, VARINT);
    varint(out, precision(bytes));
}

fn scale(out: &mut Vec<u8>, scale: i64) {
    if scale != 0 {
        key(out, 3, VARINT);
        varint(out, scale.cast_unsigned());
    }
}

fn decimal(out: &mut Vec<u8>, bytes: &[u8], places: i32) {
    unscaled(out, bytes);
    scale(out, places.into());
}

fn moment(out: &mut Vec<u8>, moment: Moment, value: i64) -> Result<(), Error> {
    let fields = match moment {
        Moment::Date => {
            let (year, month, day) = java_calendar(value);
            [year, month, day, 0]
        }
        Moment::TimeOfDay => {
            if !(0..=DAY_MILLIS).contains(&value) {
                return Err(Error::Custom(TIME.into()));
            }
            let millis = value % DAY_MILLIS;
            [
                millis / 3_600_000,
                millis / 60_000 % 60,
                millis / 1000 % 60,
                millis % 1000 * 1_000_000,
            ]
        }
        Moment::Timestamp => {
            let (seconds, nanos) = (value.div_euclid(1000), value.rem_euclid(1000) * 1_000_000);
            if !SECONDS.contains(&seconds) {
                return Err(Error::Custom(format!("Timestamp is not valid. See proto definition for valid values. Seconds ({seconds}) must be in range [-62,135,596,800, +253,402,300,799]. Nanos ({nanos}) must be in range [0, +999,999,999].").into()));
            }
            [seconds, nanos, 0, 0]
        }
    };
    for (tag, field) in (1..).zip(fields) {
        if field != 0 {
            key(out, tag, VARINT);
            varint(out, field.cast_unsigned());
        }
    }
    Ok(())
}

impl<'m, 'o> Encoder<'m, 'o> {
    fn scalar<const N: usize>(self, wire: u32, bytes: [u8; N], varied: Option<u64>) {
        let empty = varied.map_or(bytes == [0; N], |value| value == 0);
        match self.target {
            Target::Field(_) if empty => return,
            Target::Field(slot) | Target::Element(slot) => key(self.out, slot.tag, wire),
            Target::Packed(_)
            | Target::Root(_)
            | Target::Decimal(_)
            | Target::Moment(_)
            | Target::Unscaled
            | Target::Scale
            | Target::Text(_)
            | Target::Byte
            | Target::Raw => {}
        }
        match varied {
            Some(value) => varint(self.out, value),
            None => self.out.extend_from_slice(&bytes),
        }
    }

    fn integer(self, value: i64) -> Result<(), Error> {
        match self.target {
            Target::Byte => self.out.push(value.to_le_bytes()[0]),
            Target::Scale => scale(self.out, value),
            Target::Moment(kind) => moment(self.out, kind, value)?,
            Target::Field(Slot { kind: Kind::Moment(kind), tag, .. })
            | Target::Element(Slot { kind: Kind::Moment(kind), tag, .. }) => {
                key(self.out, *tag, DELIMITED);
                let start = self.out.len();
                moment(self.out, *kind, value)?;
                close(self.out, start);
            }
            _ => self.scalar(VARINT, [], Some(value.cast_unsigned())),
        }
        Ok(())
    }

    const fn slot(&self) -> Result<&'m Slot, Error> {
        match self.target {
            Target::Field(slot) | Target::Element(slot) | Target::Packed(slot) => Ok(slot),
            Target::Root(_)
            | Target::Decimal(_)
            | Target::Moment(_)
            | Target::Unscaled
            | Target::Scale
            | Target::Text(_)
            | Target::Byte
            | Target::Raw => Err(Error::Mismatch("a record is expected")),
        }
    }

    fn blob(self, bytes: &[u8]) -> Result<(), Error> {
        if matches!(self.target, Target::Raw) {
            self.out.extend_from_slice(bytes);
            return Ok(());
        }
        match self.target {
            Target::Text(tag) => {
                if !bytes.is_empty() {
                    delimited(self.out, tag, bytes);
                }
                return Ok(());
            }
            Target::Decimal(scale) => {
                decimal(self.out, bytes, scale);
                return Ok(());
            }
            Target::Unscaled => {
                unscaled(self.out, bytes);
                return Ok(());
            }
            _ => {}
        }
        let slot = self.slot()?;
        if let Kind::Decimal { scale, .. } = slot.kind {
            key(self.out, slot.tag, DELIMITED);
            let start = self.out.len();
            decimal(self.out, bytes, scale);
            close(self.out, start);
        } else if !bytes.is_empty() || matches!(self.target, Target::Element(_)) {
            delimited(self.out, slot.tag, bytes);
        }
        Ok(())
    }

    fn compound(self) -> Result<Compound<'m, 'o>, Error> {
        if let Target::Root(message) = self.target {
            let shape = Shape::Message(message.fields.iter());
            return Ok(Compound { out: self.out, shape, start: None });
        }
        let slot = self.slot()?;
        match &slot.kind {
            Kind::Entry(_) if matches!(self.target, Target::Element(_)) => {
                Err(Error::Mismatch("a map cannot be an array element"))
            }
            Kind::Entry(_) => {
                Ok(Compound { out: self.out, shape: Shape::Entries(slot.tag), start: None })
            }
            Kind::Message(message) => {
                key(self.out, slot.tag, DELIMITED);
                let start = Some(self.out.len());
                Ok(Compound { out: self.out, shape: Shape::Message(message.fields.iter()), start })
            }
            _ => Err(Error::Mismatch("a scalar is expected")),
        }
    }
}

macro_rules! integers {
    ($($method:ident: $type:ty),+) => {
        $(fn $method(self, value: $type) -> Result<(), Error> {
            self.integer(i64::try_from(value).map_err(|_| Error::Mismatch("an integer is too big"))?)
        })+
    };
}

impl<'m, 'o> Serializer for Encoder<'m, 'o> {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Compound<'m, 'o>;
    type SerializeTuple = Compound<'m, 'o>;
    type SerializeTupleStruct = Compound<'m, 'o>;
    type SerializeTupleVariant = Impossible<(), Error>;
    type SerializeMap = Compound<'m, 'o>;
    type SerializeStruct = Compound<'m, 'o>;
    type SerializeStructVariant = Impossible<(), Error>;

    integers!(
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_u8: u8, serialize_u16: u16, serialize_u32: u32, serialize_u64: u64
    );

    fn serialize_bool(self, value: bool) -> Result<(), Error> {
        self.integer(value.into())
    }

    fn serialize_f32(self, value: f32) -> Result<(), Error> {
        self.scalar(FIXED32, value.to_le_bytes(), None);
        Ok(())
    }

    fn serialize_f64(self, value: f64) -> Result<(), Error> {
        self.scalar(FIXED64, value.to_le_bytes(), None);
        Ok(())
    }

    fn serialize_char(self, value: char) -> Result<(), Error> {
        self.blob(value.encode_utf8(&mut [0; 4]).as_bytes())
    }

    fn serialize_str(self, value: &str) -> Result<(), Error> {
        self.blob(value.as_bytes())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Error> {
        self.blob(value)
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<(), Error> {
        let mut text = arrayvec::ArrayVec::<u8, TEXT>::new();
        if std::io::Write::write_fmt(&mut text, format_args!("{value}")).is_ok() {
            return self.blob(&text);
        }
        let mut text = String::new();
        std::fmt::Write::write_fmt(&mut text, format_args!("{value}"))
            .map_err(|_| Error::Mismatch("a value cannot be written as text"))?;
        self.blob(text.as_bytes())
    }

    fn serialize_none(self) -> Result<(), Error> {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Error> {
        match self.target {
            Target::Element(_) | Target::Packed(_) => Err(Error::NullElement),
            Target::Text(_) => self.blob(&[]),
            Target::Root(_)
            | Target::Field(_)
            | Target::Decimal(_)
            | Target::Moment(_)
            | Target::Unscaled
            | Target::Scale
            | Target::Byte
            | Target::Raw => Ok(()),
        }
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<(), Error> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
    ) -> Result<(), Error> {
        self.serialize_str(name)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_seq(self, length: Option<usize>) -> Result<Compound<'m, 'o>, Error> {
        if matches!(self.target, Target::Raw) {
            let shape = Shape::Elements(Target::Byte);
            return Ok(Compound { out: self.out, shape, start: None });
        }
        let slot = self.slot()?;
        let repeated = slot.repeated && matches!(self.target, Target::Field(_));
        let (shape, start) = match slot.kind {
            _ if length == Some(0) && matches!(self.target, Target::Field(_)) => {
                (Shape::Elements(Target::Byte), None)
            }
            _ if !repeated => {
                key(self.out, slot.tag, DELIMITED);
                let length = length.ok_or(Error::Mismatch("the length of bytes is unknown"))?;
                varint(self.out, length as u64);
                (Shape::Elements(Target::Byte), None)
            }
            Kind::String
            | Kind::Bytes
            | Kind::Decimal { .. }
            | Kind::Moment(_)
            | Kind::Entry(_)
            | Kind::Message(_) => (Shape::Elements(Target::Element(slot)), None),
            _ if length == Some(0) => (Shape::Elements(Target::Packed(slot)), None),
            _ => {
                key(self.out, slot.tag, DELIMITED);
                (Shape::Elements(Target::Packed(slot)), Some(self.out.len()))
            }
        };
        Ok(Compound { out: self.out, shape, start })
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Compound<'m, 'o>, Error> {
        self.compound()
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Compound<'m, 'o>, Error> {
        self.compound()
    }

    fn serialize_tuple(self, length: usize) -> Result<Compound<'m, 'o>, Error> {
        self.serialize_seq(Some(length))
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        _: usize,
    ) -> Result<Compound<'m, 'o>, Error> {
        let start = match self.target {
            _ if name != SCALED => None,
            Target::Decimal(_) => Some(None),
            Target::Field(slot) | Target::Element(slot)
                if matches!(slot.kind, Kind::Decimal { .. }) =>
            {
                key(self.out, slot.tag, DELIMITED);
                Some(Some(self.out.len()))
            }
            _ => None,
        };
        let start = start.ok_or(Error::Mismatch("a tuple has no schema"))?;
        Ok(Compound { out: self.out, shape: Shape::Scaled(false), start })
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        Err(Error::Mismatch("a tuple has no schema"))
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        Err(Error::Mismatch("a struct variant has no schema"))
    }
}

impl Compound<'_, '_> {
    fn field<T: Serialize + ?Sized>(&mut self, name: Option<&str>, value: &T) -> Result<(), Error> {
        let target = match &mut self.shape {
            Shape::Message(fields) => fields
                .find(|slot| name.is_none_or(|name| *slot.name == *name))
                .map(Target::Field)
                .ok_or(Error::Mismatch("a field is not in the schema"))?,
            Shape::Entries(_) => Target::Text(2),
            Shape::Elements(target) => *target,
            Shape::Scaled(started) => {
                let target = if *started { Target::Scale } else { Target::Unscaled };
                *started = true;
                target
            }
        };
        value.serialize(Encoder { out: self.out, target })
    }

    fn open(&mut self, tag: u32) -> usize {
        key(self.out, tag, DELIMITED);
        self.out.len()
    }

    fn finish(self) {
        if let Some(start) = self.start {
            close(self.out, start);
        }
    }
}

impl SerializeSeq for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.field(None, value)
    }

    fn end(self) -> Result<(), Error> {
        self.finish();
        Ok(())
    }
}

impl SerializeTuple for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.field(None, value)
    }

    fn end(self) -> Result<(), Error> {
        SerializeSeq::end(self)
    }
}

impl SerializeMap for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, name: &T) -> Result<(), Error> {
        let Shape::Entries(tag) = self.shape else { return Ok(()) };
        self.start = Some(self.open(tag));
        name.serialize(Encoder { out: self.out, target: Target::Text(1) })
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.field(None, value)?;
        if let Some(start) = self.start.take_if(|_| matches!(self.shape, Shape::Entries(_))) {
            close(self.out, start);
        }
        Ok(())
    }

    fn end(self) -> Result<(), Error> {
        self.finish();
        Ok(())
    }
}

impl SerializeTupleStruct for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.field(None, value)
    }

    fn end(self) -> Result<(), Error> {
        SerializeSeq::end(self)
    }
}

impl SerializeStruct for Compound<'_, '_> {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        let Shape::Entries(tag) = self.shape else { return self.field(Some(name), value) };
        let start = self.open(tag);
        delimited(self.out, 1, name.as_bytes());
        self.field(None, value)?;
        close(self.out, start);
        Ok(())
    }

    fn end(self) -> Result<(), Error> {
        self.finish();
        Ok(())
    }
}
