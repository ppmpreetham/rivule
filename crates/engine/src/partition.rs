use std::fmt::{Display, Formatter, Result as Formatted};
use std::io::Write;

use arrayvec::ArrayVec;
use rivule_core::{Form, Operation, Row, Schema, Source, Type, java_hash};
use serde::ser::{Error as SerError, SerializeMap, SerializeSeq, SerializeStruct};
use serde::{Deserialize, Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;
use smallvec::SmallVec;

use super::Error;
use super::context::{Stamp, reference_schema};
use super::edit::{Edits, STRINGIFIED, Texted};
use super::stringify::Whole;
use super::transform::Reference;
use super::view::{Event, Single};

const SEED: u64 = 9001;
const PLACES: [&str; 2] = ["before", "after"];
const TEXT: usize = 1100;
pub const LIMBS: usize = 112;
const DAY_MILLIS: i64 = 86_400_000;
const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "partition.payload.fields")]
    fields: String,
    #[serde(rename = "partition.topic.num")]
    count: String,
    #[serde(rename = "partition.hash.function", default)]
    hash: String,
}

#[derive(Debug)]
pub struct Partitioning {
    targets: Box<[Target]>,
    count: i32,
    murmur: bool,
}

#[derive(Debug)]
enum Target {
    Key(Box<str>, Box<[Box<str>]>),
    Row(Side, Box<str>, Box<[Box<str>]>),
    Stamp(Box<str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Before,
    After,
    Change,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaf {
    Int,
    Long,
    Float,
    Double,
    Bool,
    Text,
    Decimal,
    Date,
    Moment,
    Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    One(Leaf),
    List(Leaf),
    Map(Leaf, Leaf),
}

#[derive(Debug)]
pub struct Router {
    pub step: usize,
    fields: Box<[Resolved]>,
    count: i32,
    murmur: bool,
    keys: bool,
}

#[derive(Debug)]
enum Resolved {
    Key(usize, Box<[usize]>, Kind),
    Row(Side, usize, Box<[usize]>, [Way; 2]),
    Stamp(Reference, Kind, bool),
}

#[derive(Debug, Clone, Copy)]
enum Way {
    Skip,
    Raw(Kind),
    Whole(usize, usize),
    Chain(usize, Kind),
}

#[derive(Debug)]
struct Failed;

impl Display for Failed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("not hashable")
    }
}

impl std::error::Error for Failed {}

impl SerError for Failed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

fn split(text: &str, by: char) -> SmallVec<[&str; 8]> {
    let mut parts = text.split(by).collect::<SmallVec<[&str; 8]>>();
    while parts.last().is_some_and(|part| part.is_empty()) {
        parts.pop();
    }
    parts.iter_mut().for_each(|part| *part = part.trim());
    parts
}

impl Partitioning {
    pub fn new(settings: &Settings) -> Result<Self, Error> {
        let fields = split(&settings.fields, ',');
        if fields.is_empty() || fields.iter().any(|field| field.is_empty()) {
            return Err(Error::Partition("partition.payload.fields"));
        }
        let count = settings.count.parse::<i32>().ok().filter(|&count| count > 0);
        let count = count.ok_or(Error::Partition("partition.topic.num"))?;
        let murmur = settings.hash.trim().eq_ignore_ascii_case("murmur");
        let targets = fields.into_iter().filter_map(Target::new).collect();
        Ok(Self { targets, count, murmur })
    }

    pub fn resolve<S: Source>(
        &self,
        key: Option<&Schema<'_>>,
        row: &Schema<'_>,
        (step, keys): (usize, bool),
        edits: &Edits,
    ) -> Router {
        let columns = row.fields.as_deref().unwrap_or_default();
        let column = |name: &str| columns.iter().position(|field| field.name == name);
        let fields = self.targets.iter().filter_map(|target| match target {
            Target::Key(name, path) => {
                let fields = key.and_then(|key| key.fields.as_deref()).unwrap_or_default();
                let field = fields.iter().find(|field| field.name == **name)?;
                let (picks, kind) = nested(field.schema.as_ref(), path)?;
                Some(Resolved::Key(column(name)?, picks, kind))
            }
            Target::Row(side, name, path) => column(name).and_then(|at| {
                let schema = columns[at].schema.as_ref();
                let nested = nested(schema, path);
                let ways = [0, 1].map(|index| {
                    let wanted =
                        *side == Side::Change || usize::from(*side == Side::After) == index;
                    let mut full = String::from(PLACES[index]);
                    let mut blocked = !wanted;
                    let mut parts = SmallVec::<[&str; 8]>::from_slice(&[PLACES[index]]);
                    for part in std::iter::once(name).chain(path) {
                        blocked |= edits.texted(&full, step);
                        full.push('.');
                        full.push_str(part);
                        parts.push(&**part);
                    }
                    match (blocked, edits.edited(index, at, step), &nested) {
                        (false, None, _) if edits.texted(&full, step) => edits
                            .paths()
                            .locate(&parts)
                            .map_or(Way::Skip, |(knot, depth)| Way::Whole(knot, depth)),
                        (true, ..) | (false, None, None) => Way::Skip,
                        (false, Some(_), _) if !path.is_empty() => Way::Skip,
                        (false, Some((len, true)), _) => Way::Chain(len, Kind::One(Leaf::Text)),
                        (false, Some((len, false)), _) => {
                            Kind::of(schema).map_or(Way::Skip, |kind| Way::Chain(len, kind))
                        }
                        (false, None, Some((_, kind))) => Way::Raw(*kind),
                    }
                });
                if ways.iter().all(|way| matches!(way, Way::Skip)) {
                    return None;
                }
                let picks = nested.map_or_else(Box::default, |(picks, _)| picks);
                Some(Resolved::Row(*side, at, picks, ways))
            }),
            Target::Stamp(text) => {
                let place = text.split_once('.').map(|(place, _)| place);
                if place.is_some_and(|place| edits.texted(place, step)) {
                    return None;
                }
                let of = Reference::new("", text);
                let texted = edits.texted(text, step);
                let kind = if texted {
                    Kind::One(Leaf::Text)
                } else {
                    Kind::of(&reference_schema::<S>(&of)?)?
                };
                Some(Resolved::Stamp(of, kind, texted))
            }
        });
        Router { step, fields: fields.collect(), count: self.count, murmur: self.murmur, keys }
    }
}

fn nested(schema: &Schema<'_>, path: &[Box<str>]) -> Option<(Box<[usize]>, Kind)> {
    let mut schema = schema;
    let mut picks = SmallVec::<[usize; 4]>::new();
    for name in path {
        let fields = schema.fields.as_deref().filter(|_| schema.r#type == Type::Struct)?;
        let at = fields.iter().position(|field| field.name == **name)?;
        picks.push(at);
        schema = fields[at].schema.as_ref();
    }
    Some((picks.into_iter().collect(), Kind::of(schema)?))
}

impl Target {
    fn new(text: &str) -> Option<Self> {
        let parts = split(text, '.');
        let path = |rest: &[&str]| {
            let names = rest.iter().map(|part| Box::<str>::from(*part));
            (!rest.contains(&"")).then(|| names.collect::<Box<[_]>>())
        };
        Some(match parts.as_slice() {
            ["key", field, rest @ ..] => Self::Key((*field).into(), path(rest)?),
            [field @ ("op" | "ts_ms" | "ts_us" | "ts_ns")] => Self::Stamp((*field).into()),
            [place @ ("source" | "transaction"), field] => {
                Self::Stamp(format!("{place}.{field}").into())
            }
            [side @ ("before" | "after" | "change"), field, rest @ ..] => {
                let side = match *side {
                    "before" => Side::Before,
                    "after" => Side::After,
                    _ => Side::Change,
                };
                Self::Row(side, (*field).into(), path(rest)?)
            }
            _ => return None,
        })
    }
}

impl Leaf {
    fn of(schema: &Schema<'_>) -> Option<Self> {
        Some(match (schema.name.as_deref(), schema.r#type) {
            (Some(DECIMAL), _) => Self::Decimal,
            (Some("org.apache.kafka.connect.data.Date"), _) => Self::Date,
            (
                Some(
                    "org.apache.kafka.connect.data.Time"
                    | "org.apache.kafka.connect.data.Timestamp",
                ),
                _,
            ) => Self::Moment,
            (_, Type::Int8 | Type::Int16 | Type::Int32) => Self::Int,
            (_, Type::Int64) => Self::Long,
            (_, Type::Float) => Self::Float,
            (_, Type::Double) => Self::Double,
            (_, Type::Boolean) => Self::Bool,
            (_, Type::String) => Self::Text,
            (_, Type::Bytes) => Self::Bytes,
            _ => return None,
        })
    }
}

impl Kind {
    fn of(schema: &Schema<'_>) -> Option<Self> {
        match (schema.r#type, schema.items.as_deref(), schema.keys.as_deref()) {
            (Type::Array, Some(items), _) => Leaf::of(items).map(Self::List),
            (Type::Map, _, Some(keys)) => {
                Some(Self::Map(Leaf::of(keys)?, Leaf::of(schema.values.as_deref()?)?))
            }
            _ => Leaf::of(schema).map(Self::One),
        }
    }
}

impl Router {
    pub fn partition<R: Row, S: Source>(
        &self,
        event: &Event<R>,
        stamp: &Stamp<S>,
        (edits, dead): (&Edits, bool),
    ) -> Option<i32> {
        if matches!(event.op, Operation::Truncate | Operation::Message) {
            return None;
        }
        let keys = dead || self.keys;
        let current = event.after.or(event.before);
        let change = if event.op == Operation::Delete { event.before } else { event.after };
        let on = |side| match side {
            Side::Before => event.before,
            Side::After => event.after,
            Side::Change => change,
        };
        let mut found = false;
        let mut total = 0_i32;
        for field in &self.fields {
            let hashed = match *field {
                Resolved::Key(at, ref picks, kind) => current
                    .as_ref()
                    .and_then(|row| self.pick(kind, picks, row.value(at, Form::Java)?)),
                Resolved::Row(..) | Resolved::Stamp(..) if keys => None,
                Resolved::Row(side, at, ref picks, ways) => on(side).as_ref().and_then(|row| {
                    let index = usize::from(match side {
                        Side::Change => event.op != Operation::Delete,
                        _ => side == Side::After,
                    });
                    match ways[index] {
                        Way::Skip => None,
                        Way::Raw(kind) => self.pick(kind, picks, row.value(at, Form::Java)?),
                        Way::Whole(knot, depth) => {
                            let value = &row.value(at, STRINGIFIED)?;
                            let (paths, knot) = (edits.paths(), (knot, depth));
                            let whole = Whole { value, paths, knot, form: Form::Java };
                            self.hash(Kind::One(Leaf::Text), whole)
                        }
                        Way::Chain(len, kind) => {
                            self.hash(kind, edits.column(row, (index, at, len), Form::Java))
                        }
                    }
                }),
                Resolved::Stamp(ref of, kind, false) => {
                    self.hash(kind, Single { of, stamp, form: Form::Java })
                }
                Resolved::Stamp(ref of, kind, true) => {
                    self.hash(kind, Texted(&Single { of, stamp, form: STRINGIFIED }, Form::Java))
                }
            };
            if let Some(hashed) = hashed {
                found = true;
                total = total.wrapping_add(hashed);
            }
        }
        let positive = total & i32::MAX;
        found.then(|| if positive == i32::MAX { 0 } else { positive } % self.count)
    }

    fn hash(&self, kind: Kind, value: impl Serialize) -> Option<i32> {
        value.serialize(Hasher { kind, murmur: self.murmur }).ok().flatten()
    }

    fn pick(&self, kind: Kind, picks: &[usize], value: impl Serialize) -> Option<i32> {
        descend(picks, Hasher { kind, murmur: self.murmur }, &value).ok().flatten()
    }
}

#[derive(Clone, Copy)]
struct Hasher {
    kind: Kind,
    murmur: bool,
}

type Found = Result<Option<i32>, Failed>;

const fn long(value: i64) -> i32 {
    (value ^ (value.cast_unsigned() >> 32).cast_signed()) as i32
}

const fn double(value: f64) -> i32 {
    let bits = if value.is_nan() { 0x7ff8_0000_0000_0000 } else { value.to_bits() };
    long(bits.cast_signed())
}

const fn float(value: f32) -> i32 {
    (if value.is_nan() { 0x7fc0_0000 } else { value.to_bits() }).cast_signed()
}

pub struct Magnitude {
    pub negative: bool,
    pub limbs: [u32; LIMBS],
    pub used: usize,
    pub scale: i32,
}

impl Magnitude {
    pub fn parse(text: &str) -> Option<Self> {
        let (mantissa, exponent) = text.split_once(['E', 'e']).unwrap_or((text, "0"));
        let exponent = exponent.parse::<i64>().ok()?;
        let (negative, digits) =
            mantissa.strip_prefix('-').map_or((false, mantissa), |rest| (true, rest));
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let scale = i32::try_from((fraction.len() as i64).checked_sub(exponent)?).ok()?;
        let mut limbs = [0_u32; LIMBS];
        let mut used = 0;
        for digit in whole.bytes().chain(fraction.bytes()) {
            let mut carry = u64::from(char::from(digit).to_digit(10)?);
            for limb in &mut limbs[..used] {
                let value = u64::from(*limb) * 10 + carry;
                *limb = value as u32;
                carry = value >> 32;
            }
            if carry > 0 {
                *limbs.get_mut(used)? = carry as u32;
                used += 1;
            }
        }
        Some(Self { negative, limbs, used, scale })
    }

    pub fn signed_len(&self) -> usize {
        let limbs = &self.limbs[..self.used];
        let power = self.negative
            && limbs.split_last().is_some_and(|(top, rest)| {
                top.is_power_of_two() && rest.iter().all(|&limb| limb == 0)
            });
        let bits = limbs
            .last()
            .map_or(0, |top| 32 * (self.used - 1) + (32 - top.leading_zeros() as usize));
        let bits = if power { bits - 1 } else { bits };
        bits / 8 + 1
    }
}

fn decimal(text: &str) -> Option<i32> {
    let Magnitude { negative, limbs, used, scale } = Magnitude::parse(text)?;
    let magnitude = limbs[..used]
        .iter()
        .rev()
        .fold(0_i32, |hash, &limb| hash.wrapping_mul(31).wrapping_add(limb.cast_signed()));
    let signed = if negative { magnitude.wrapping_neg() } else { magnitude };
    Some(signed.wrapping_mul(31).wrapping_add(scale))
}

impl Hasher {
    fn code(self, code: i32) -> i32 {
        if self.murmur { Murmur::of(&code.to_le_bytes()) } else { code }
    }

    const fn leaf(self) -> Option<Leaf> {
        match self.kind {
            Kind::One(leaf) => Some(leaf),
            Kind::List(_) | Kind::Map(..) => None,
        }
    }

    fn java(leaf: Leaf, value: &(impl Serialize + ?Sized)) -> Result<i32, Failed> {
        Ok(value.serialize(Self { kind: Kind::One(leaf), murmur: false })?.unwrap_or_default())
    }
}

macro_rules! integers {
    ($($method:ident: $type:ty),+) => {
        $(fn $method(self, value: $type) -> Found {
            self.serialize_i64(i64::from(value))
        })+
    };
}

impl Serializer for Hasher {
    type Ok = Option<i32>;
    type Error = Failed;
    type SerializeSeq = Sequence;
    type SerializeMap = Entries;

    integers!(
        serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_u8: u8,
        serialize_u16: u16, serialize_u32: u32
    );

    serializer_unsupported! {
        err = (Failed);
        char unit_struct newtype_variant tuple tuple_struct tuple_variant struct
        struct_variant i128 u128
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Entries, Failed> {
        match self.kind {
            Kind::Map(key, value) => {
                Ok(Entries { hasher: self, leaves: (key, value), key: 0, sum: 0 })
            }
            Kind::One(_) | Kind::List(_) => Err(Failed),
        }
    }

    fn serialize_u64(self, value: u64) -> Found {
        self.serialize_i64(value.cast_signed())
    }

    fn serialize_i64(self, value: i64) -> Found {
        Ok(match self.leaf() {
            Some(Leaf::Int) => Some(self.code(value as i32)),
            Some(Leaf::Long | Leaf::Moment) => Some(self.code(long(value))),
            Some(Leaf::Date) => Some(self.code(long(value.wrapping_mul(DAY_MILLIS)))),
            Some(Leaf::Double) => Some(self.code(double(value as f64))),
            Some(Leaf::Float) => Some(self.code(float(value as f32))),
            _ => None,
        })
    }

    fn serialize_f64(self, value: f64) -> Found {
        Ok(match self.leaf() {
            Some(Leaf::Double) => Some(self.code(double(value))),
            Some(Leaf::Float) => Some(self.code(float(value as f32))),
            _ => None,
        })
    }

    fn serialize_f32(self, value: f32) -> Found {
        self.serialize_f64(f64::from(value))
    }

    fn serialize_bool(self, value: bool) -> Found {
        Ok(Some(self.code(if value { 1231 } else { 1237 })))
    }

    fn serialize_str(self, text: &str) -> Found {
        self.collect_str(text)
    }

    fn collect_str<T: Display + ?Sized>(self, value: &T) -> Found {
        if self.leaf() == Some(Leaf::Text) {
            if self.murmur {
                let mut stream = Murmur::new();
                write!(stream, "{value}").map_err(|_| Failed)?;
                return Ok(Some(stream.finish()));
            }
            return Ok(Some(java_hash(value).map_err(|_| Failed)?));
        }
        let mut text = ArrayVec::<u8, TEXT>::new();
        write!(text, "{value}").map_err(|_| Failed)?;
        let text = str::from_utf8(&text).map_err(|_| Failed)?;
        Ok(match self.leaf() {
            Some(Leaf::Decimal) => decimal(text).map(|code| self.code(code)),
            Some(Leaf::Double) => text.parse().ok().map(|value| self.code(double(value))),
            Some(Leaf::Float) => text.parse().ok().map(|value| self.code(float(value))),
            _ => None,
        })
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Found {
        if self.murmur {
            return Ok(Some(Murmur::of(bytes)));
        }
        let code = bytes.iter().fold(1_i32, |hash, &byte| {
            hash.wrapping_mul(31).wrapping_add(i32::from(byte.cast_signed()))
        });
        Ok(Some(code))
    }

    fn serialize_none(self) -> Found {
        Ok(None)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Found {
        Ok(None)
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Found {
        self.collect_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Sequence, Failed> {
        match self.kind {
            Kind::One(Leaf::Bytes) => Ok(Sequence::Buffer { hasher: self, sum: 0, power: 1 }),
            Kind::List(leaf) => Ok(Sequence::List { hasher: self, leaf, hash: 1 }),
            Kind::One(_) | Kind::Map(..) => Err(Failed),
        }
    }
}

enum Sequence {
    Buffer { hasher: Hasher, sum: i32, power: i32 },
    List { hasher: Hasher, leaf: Leaf, hash: i32 },
}

struct Entries {
    hasher: Hasher,
    leaves: (Leaf, Leaf),
    key: i32,
    sum: i32,
}

impl SerializeMap for Entries {
    type Ok = Option<i32>;
    type Error = Failed;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Failed> {
        self.key = Hasher::java(self.leaves.0, key)?;
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        let entry = self.key ^ Hasher::java(self.leaves.1, value)?;
        self.sum = self.sum.wrapping_add(entry);
        Ok(())
    }

    fn end(self) -> Found {
        Ok(Some(self.hasher.code(self.sum)))
    }
}

struct Pick<'p> {
    picks: &'p [usize],
    hasher: Hasher,
}

fn descend(picks: &[usize], hasher: Hasher, value: &(impl Serialize + ?Sized)) -> Found {
    if picks.is_empty() { value.serialize(hasher) } else { value.serialize(Pick { picks, hasher }) }
}

impl<'p> Serializer for Pick<'p> {
    type Ok = Option<i32>;
    type Error = Failed;
    type SerializeMap = Picked<'p>;
    type SerializeStruct = Picked<'p>;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str bytes unit unit_struct unit_variant
        newtype_variant seq tuple tuple_struct tuple_variant struct_variant i128 u128
    }

    fn serialize_none(self) -> Found {
        Ok(None)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Picked<'p>, Failed> {
        Ok(Picked { pick: self, at: 0, found: None })
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Picked<'p>, Failed> {
        Ok(Picked { pick: self, at: 0, found: None })
    }
}

struct Picked<'p> {
    pick: Pick<'p>,
    at: usize,
    found: Option<i32>,
}

impl Picked<'_> {
    fn field(&mut self, value: &(impl Serialize + ?Sized)) -> Result<(), Failed> {
        if let Some((&at, rest)) = self.pick.picks.split_first()
            && at == self.at
        {
            self.found = descend(rest, self.pick.hasher, value)?;
        }
        self.at += 1;
        Ok(())
    }
}

impl SerializeMap for Picked<'_> {
    type Ok = Option<i32>;
    type Error = Failed;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Failed> {
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        self.field(value)
    }

    fn end(self) -> Found {
        Ok(self.found)
    }
}

impl SerializeStruct for Picked<'_> {
    type Ok = Option<i32>;
    type Error = Failed;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Failed> {
        self.field(value)
    }

    fn end(self) -> Found {
        Ok(self.found)
    }
}

struct Byte;

impl Serializer for Byte {
    type Ok = u8;
    type Error = Failed;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i64 u16 u32 u64 f32 f64 char str bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_u8(self, value: u8) -> Result<u8, Failed> {
        Ok(value)
    }
}

impl SerializeSeq for Sequence {
    type Ok = Option<i32>;
    type Error = Failed;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        match self {
            Self::Buffer { sum, power, .. } => {
                let byte = i32::from(value.serialize(Byte)?.cast_signed());
                *sum = sum.wrapping_add(byte.wrapping_mul(*power));
                *power = power.wrapping_mul(31);
            }
            Self::List { leaf, hash, .. } => {
                let element = Hasher { kind: Kind::One(*leaf), murmur: false };
                let code = value.serialize(element)?.unwrap_or_default();
                *hash = hash.wrapping_mul(31).wrapping_add(code);
            }
        }
        Ok(())
    }

    fn end(self) -> Found {
        Ok(Some(match self {
            Self::Buffer { hasher, sum, power } => hasher.code(power.wrapping_add(sum)),
            Self::List { hasher, hash, .. } => hasher.code(hash),
        }))
    }
}

struct Murmur {
    h1: u64,
    h2: u64,
    c1: u64,
    c2: u64,
    block: [u8; 16],
    filled: usize,
    length: u64,
}

impl Murmur {
    const fn new() -> Self {
        Self {
            h1: 0x9368_e53c_2f6a_f274 ^ SEED,
            h2: 0x586d_cd20_8f7c_d3fd ^ SEED,
            c1: 0x87c3_7b91_1142_53d5,
            c2: 0x4cf5_ad43_2745_937f,
            block: [0; 16],
            filled: 0,
            length: 0,
        }
    }

    fn of(bytes: &[u8]) -> i32 {
        let mut stream = Self::new();
        stream.push(bytes);
        stream.finish()
    }

    const fn mix(&mut self, k1: u64, k2: u64) {
        let k1 = k1.wrapping_mul(self.c1).rotate_left(23).wrapping_mul(self.c2);
        self.h1 = (self.h1 ^ k1).wrapping_add(self.h2);
        self.h2 = self.h2.rotate_left(41);
        let k2 = k2.wrapping_mul(self.c2).rotate_left(23).wrapping_mul(self.c1);
        self.h2 = (self.h2 ^ k2).wrapping_add(self.h1);
        self.h1 = self.h1.wrapping_mul(3).wrapping_add(0x52dc_e729);
        self.h2 = self.h2.wrapping_mul(3).wrapping_add(0x3849_5ab5);
        self.c1 = self.c1.wrapping_mul(5).wrapping_add(0x7b7d_159c);
        self.c2 = self.c2.wrapping_mul(5).wrapping_add(0x6bce_6396);
    }

    fn push(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.block[self.filled] = byte;
            self.filled += 1;
            self.length += 1;
            if self.filled == 16 {
                let (low, high) = self.block.split_at(8);
                let word = |half: &[u8]| {
                    half.iter().rev().fold(0, |word, &byte| word << 8 | u64::from(byte))
                };
                let (k1, k2) = (word(low), word(high));
                self.mix(k1, k2);
                self.filled = 0;
            }
        }
    }

    fn finish(mut self) -> i32 {
        if self.filled > 0 {
            let mut words = [0_u64; 2];
            for (at, &byte) in self.block[..self.filled].iter().enumerate() {
                words[at / 8] ^= i64::from(byte.cast_signed()).cast_unsigned() << (8 * (at % 8));
            }
            self.mix(words[0], words[1]);
        }
        self.h2 ^= self.length;
        self.h1 = self.h1.wrapping_add(self.h2);
        self.h2 = self.h2.wrapping_add(self.h1);
        let (h1, h2) = (finish(self.h1), finish(self.h2));
        (h1.wrapping_add(h2) >> 32) as i32
    }
}

impl Write for Murmur {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.push(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const fn finish(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ value >> 33
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use rivule_core::{Schema, Type};
    use serde::Serializer;
    use serde::ser::SerializeMap;

    use super::{Hasher, Kind, Leaf, Murmur, decimal, descend, double, float, java_hash, long};

    struct Pairs;

    impl Serialize for Pairs {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(Some(3))?;
            map.serialize_entry("a", &Some("1"))?;
            map.serialize_entry("key", &None::<&str>)?;
            map.serialize_entry("\u{e9}\u{1F600}", &Some("value"))?;
            map.end()
        }
    }

    #[derive(Serialize)]
    struct Point {
        x: f64,
        inner: Inner,
    }

    #[derive(Serialize)]
    struct Inner {
        scale: i32,
    }

    #[test]
    fn maps_and_nested_fields_hash_like_java() {
        let map = |murmur| Hasher { kind: Kind::Map(Leaf::Text, Leaf::Text), murmur };
        assert_eq!(Pairs.serialize(map(false)).ok().flatten(), Some(112_494_636));
        let murmur = Murmur::of(&112_494_636_i32.to_le_bytes());
        assert_eq!(Pairs.serialize(map(true)).ok().flatten(), Some(murmur));
        let int = Hasher { kind: Kind::One(Leaf::Int), murmur: false };
        let point = Some(Point { x: 1.5, inner: Inner { scale: 7 } });
        assert_eq!(descend(&[1, 0], int, &point).ok().flatten(), Some(7));
        assert_eq!(descend(&[1, 0], int, &None::<Point>).ok().flatten(), None);
        let column = Schema::from(Type::Struct)
            .field("x", Schema::from(Type::Double))
            .field("inner", Schema::from(Type::Struct).field("scale", Schema::from(Type::Int32)));
        let path = |names: &[&str]| names.iter().map(|name| (*name).into()).collect::<Vec<_>>();
        let found = super::nested(&column, &path(&["inner", "scale"]));
        assert!(matches!(found, Some((picks, Kind::One(Leaf::Int))) if *picks == [1, 0]));
        assert!(super::nested(&column, &path(&["x", "y"])).is_none());
        assert!(super::nested(&column, &path(&["missing"])).is_none());
        let target = super::Target::new("after.inner.scale");
        assert!(
            matches!(target, Some(super::Target::Row(super::Side::After, name, rest)) if &*name == "inner" && rest.len() == 1)
        );
        assert!(super::Target::new("key.inner. .").is_none());
    }

    #[test]
    fn hashes_match_java() {
        assert_eq!(java_hash("\u{e9}\u{1F600}"), Ok(1_996_812));
        assert_eq!((long(-5), long(9_007_199_254_740_993)), (4, 2_097_153));
        assert_eq!(
            (double(1.5), double(f64::NAN), float(0.1)),
            (1_073_217_536, 2_146_959_360, 1_036_831_949)
        );
        assert_eq!(decimal("12.50"), Some(38_752));
        assert_eq!(decimal("-0.0000001"), Some(-24));
        assert_eq!(decimal("1E-7"), Some(38));
        assert_eq!(decimal("-123456789012345678901234567890123456789012.5"), Some(-353_812_690));
        let buffer = [0_u8, 0xff, 0x10][..]
            .serialize(Hasher { kind: Kind::One(Leaf::Bytes), murmur: false });
        assert_eq!(buffer.ok().flatten(), Some(45_136));
    }

    #[test]
    fn options_follow_java_splitting() {
        let settings = |fields: &str| super::Settings {
            _type: String::new(),
            fields: fields.into(),
            count: "3".into(),
            hash: String::new(),
        };
        assert!(super::Partitioning::new(&settings("change.tags,change.nums,")).is_ok());
        assert!(super::Partitioning::new(&settings("a,,b")).is_err());
        assert!(super::Partitioning::new(&settings(",a")).is_err());
        let path = |text| super::Target::new(text);
        assert!(
            matches!(path("after.id."), Some(super::Target::Row(super::Side::After, id, _)) if &*id == "id")
        );
        assert!(
            matches!(path("after. id"), Some(super::Target::Row(super::Side::After, id, _)) if &*id == "id")
        );
        assert!(path("after.id. .").is_none());
    }

    #[test]
    fn murmur_is_the_infinispan_variant() {
        for (text, hash) in [
            ("", 89_125_410),
            ("a", -1_119_243_492),
            ("debezium", -1_727_670_965),
            ("0123456789abcdef", 26_898_387),
            ("0123456789abcdefg", -1_536_414_354),
            ("h\u{e9}llo w\u{f6}rld, more than sixteen bytes \u{ff}\u{20ac}", -1_727_024_445),
        ] {
            assert_eq!(Murmur::of(text.as_bytes()), hash, "{text}");
        }
        let bytes = [0x80, 1, 0xff, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0x90];
        assert_eq!(Murmur::of(&bytes), -2_066_433_658);
        assert_eq!(Murmur::of(&1250_i32.to_le_bytes()), 1_534_744_700);
        assert_eq!(Murmur::of(&(-7_i32).to_le_bytes()), -1_990_014_637);
    }
}
