use std::fmt::{Display, Formatter, Result as Formatted, Write};

use arrayvec::ArrayString;
use base64::display::Base64Display;
use base64::engine::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use num_bigint::BigInt;
use rivule_config::{java_double, java_int, java_trim};
use rivule_core::{Fields, Form, JavaBuffer, JavaReal, RawBytes, Schema, Type};
use rivule_storage::{ClaimSettings, Claims};
use serde::ser::{Error as SerError, SerializeMap, SerializeSeq, SerializeStruct, StdError};
use serde::{Deserialize, Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;
use smallvec::SmallVec;

use super::Error;
use super::expression::Expression;
use super::partition::Magnitude;
use super::route::KeyField;

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnforceSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "max.bytes")]
    max: Option<String>,
    #[serde(rename = "compression.ratio")]
    ratio: Option<String>,
    #[serde(rename = "min.field.size")]
    min: Option<String>,
    strategy: Option<String>,
    #[serde(rename = "claim.check.columns.include.list")]
    pub columns: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct Enforce {
    max: i64,
    ratio: f64,
    min: usize,
    pub claim: bool,
}

const STORAGE: &str = "io.debezium.storage.s3.S3OversizedRecordStorage";

pub struct Claim {
    selectors: Box<[Expression]>,
    pub store: Claims,
}

impl std::fmt::Debug for Claim {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.debug_struct("Claim").field("selectors", &self.selectors).finish_non_exhaustive()
    }
}

impl Claim {
    pub fn new(
        settings: &EnforceSettings,
        class: Option<&str>,
        storage: &ClaimSettings,
    ) -> Result<Self, Error> {
        const CLASS: &str = "claim.check.storage.class";
        const COLUMNS: &str = "claim.check.columns.include.list";
        let class = match class.map(java_trim) {
            None => {
                return Err(invalid("null", CLASS, "Must be set when strategy is 'claim_check'"));
            }
            Some("") => {
                return Err(invalid("", CLASS, "Must be set when strategy is 'claim_check'"));
            }
            Some(class) => class,
        };
        let listed = settings.columns.as_deref().map_or("", java_trim);
        let columns = listed.split(',').map(java_trim).filter(|column| !column.is_empty());
        let selectors =
            columns.map(|column| Expression::whole(column, true)).collect::<Result<Box<_>, _>>()?;
        if selectors.is_empty() {
            let message = "Must contain at least one column when strategy is 'claim_check'";
            return Err(invalid(JavaList(listed), COLUMNS, message));
        }
        if class != STORAGE {
            let message = format!(
                "Unable to instantiate claim-check storage class: Unable to find class {class}"
            );
            return Err(invalid(class, CLASS, &message));
        }
        let store = Claims::new(storage).map_err(|error| {
            invalid(
                class,
                CLASS,
                &format!("Unable to configure claim-check storage class: {error}"),
            )
        })?;
        Ok(Self { selectors, store })
    }

    pub fn matches(&self, topic: &str, name: &str) -> bool {
        let qualified = format!("{topic}.{name}");
        self.selectors.iter().any(|selector| {
            selector.is_match(name) || !java_trim(topic).is_empty() && selector.is_match(&qualified)
        })
    }
}

#[derive(Debug)]
pub struct Claimable {
    pub side: usize,
    pub at: usize,
    pub name: Box<str>,
    pub kind: &'static str,
    pub bytes: bool,
    pub supported: bool,
}

#[derive(Debug)]
pub enum Shape {
    Fixed,
    Text,
    Bytes(bool),
    Decimal,
    Struct(u64, Box<[(Box<str>, Self)]>),
    Array(Box<Self>),
    Map(Box<Self>, Box<Self>),
}

#[derive(Debug)]
pub struct Sizes {
    value: Shape,
    key: Option<Shape>,
}

#[derive(Debug)]
pub struct Enforcing {
    settings: Enforce,
    sizes: Sizes,
    fixed: u64,
    pub step: usize,
    pub topic: Box<str>,
    pub claimable: Box<[Claimable]>,
    pub identity: Option<KeyField>,
}

#[derive(Debug, Clone, Copy)]
pub struct Cut<'a> {
    side: usize,
    at: usize,
    len: usize,
    bytes: bool,
    marker: Option<&'a str>,
}

pub type Cuts<'a> = SmallVec<[Cut<'a>; 8]>;

#[derive(Debug)]
pub struct Failed;

impl Display for Failed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("the value cannot be measured")
    }
}

impl StdError for Failed {}

impl SerError for Failed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

impl<'a> Cut<'a> {
    pub const fn side(&self) -> usize {
        self.side
    }

    #[must_use]
    pub const fn marker(side: usize, at: usize, bytes: bool, marker: &'a str) -> Self {
        Self { side, at, len: usize::MAX, bytes, marker: Some(marker) }
    }

    pub fn merge(cuts: &mut Cuts<'a>, more: impl IntoIterator<Item = Self>) {
        for cut in more {
            match cuts.iter_mut().find(|old| (old.side, old.at) == (cut.side, cut.at)) {
                Some(old) if cut.marker.is_none() => old.len = old.len.min(cut.len),
                Some(old) => *old = cut,
                None => cuts.push(cut),
            }
        }
    }
}

impl Enforce {
    pub fn new(settings: &EnforceSettings) -> Result<Self, Error> {
        let int = |value: Option<&str>, name, default: Option<i32>| match value {
            None => default.ok_or_else(|| {
                let message = format!(
                    "Missing required configuration \"{name}\" which has no default value."
                );
                Error::Enforce(message.into())
            }),
            Some(text) => java_int(java_trim(text))
                .ok_or_else(|| invalid(text, name, "Not a number of type INT")),
        };
        let max = int(settings.max.as_deref(), "max.bytes", None)?;
        let ratio = match settings.ratio.as_deref() {
            None => 1.0,
            Some(text) => java_double(text)
                .ok_or_else(|| invalid(text, "compression.ratio", "Not a number of type DOUBLE"))?,
        };
        let min = int(settings.min.as_deref(), "min.field.size", Some(25_000))?;
        let claim = match settings.strategy.as_deref().map_or("truncate", java_trim) {
            "truncate" => false,
            "claim_check" => true,
            other => {
                let message = "String must be one of: truncate, claim_check";
                return Err(invalid(other, "strategy", message));
            }
        };
        if max <= 0 {
            return Err(invalid(max, "max.bytes", "Must be a positive integer"));
        }
        if ratio <= 0.0 {
            return Err(invalid(JavaReal(ratio), "compression.ratio", "Must be a positive number"));
        }
        let min = usize::try_from(min)
            .map_err(|_| invalid(min, "min.field.size", "Must be non-negative"))?;
        Ok(Self { max: max.into(), ratio, min, claim })
    }
}

fn invalid(value: impl Display, name: &str, message: &str) -> Error {
    Error::Enforce(format!("Invalid value {value} for configuration {name}: {message}").into())
}

struct JavaList<'a>(&'a str);

impl Display for JavaList<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let space = |char: char| matches!(char, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r');
        f.write_char('[')?;
        if !self.0.is_empty() {
            for (at, item) in self.0.split(',').enumerate() {
                let item = item.trim_matches(space);
                if at > 0 {
                    f.write_str(", ")?;
                }
                f.write_str(item)?;
            }
        }
        f.write_char(']')
    }
}

impl Shape {
    pub fn of(schema: &Schema<'_>) -> Self {
        let name = schema.name.as_deref();
        match schema.r#type {
            Type::Int8
            | Type::Int16
            | Type::Int32
            | Type::Int64
            | Type::Float
            | Type::Double
            | Type::Boolean => Self::Fixed,
            Type::String => Self::Text,
            Type::Bytes if name == Some(DECIMAL) => Self::Decimal,
            Type::Bytes => Self::Bytes(name.is_some()),
            Type::Array => {
                Self::Array(Box::new(schema.items.as_deref().map_or(Self::Text, Self::of)))
            }
            Type::Map => {
                let of = |part: Option<&Schema<'_>>| Box::new(part.map_or(Self::Text, Self::of));
                Self::Map(of(schema.keys.as_deref()), of(schema.values.as_deref()))
            }
            Type::Struct => {
                let fields = schema.fields.iter().flatten();
                let fields = fields
                    .map(|field| (field.name.as_ref().into(), Self::of(field.schema.as_ref())))
                    .collect::<Box<[(Box<str>, Self)]>>();
                let base = fields.iter().fold(56, |base, (_, shape)| base + 8 + shape.floor());
                Self::Struct(base, fields)
            }
        }
    }

    const fn floor(&self) -> u64 {
        if matches!(self, Self::Fixed) { 24 } else { 0 }
    }

    fn size(&self, value: &(impl Serialize + ?Sized)) -> u64 {
        match self {
            Self::Fixed => 24,
            shape => value.serialize(Sizer(shape)).unwrap_or(0),
        }
    }

    fn fields(&self) -> &[(Box<str>, Self)] {
        match self {
            Self::Struct(_, fields) => fields,
            _ => &[],
        }
    }
}

impl Sizes {
    pub fn new(value: &Schema<'_>, key: Option<&Schema<'_>>) -> Self {
        Self { value: Shape::of(value), key: key.map(Shape::of) }
    }

    pub fn size(
        &self,
        fixed: u64,
        key: Option<&(impl Serialize + ?Sized)>,
        value: Option<&(impl Serialize + ?Sized)>,
    ) -> u64 {
        let key = self.key.as_ref().zip(key).map_or(0, |(shape, key)| shape.size(key));
        fixed + key + value.map_or(0, |value| self.value.size(value))
    }
}

impl Enforcing {
    pub fn new(
        settings: Enforce,
        envelope: &Schema<'_>,
        key: Option<&Schema<'_>>,
        fixed: u64,
        (step, topic, claimable, identity): (usize, Box<str>, Box<[Claimable]>, Option<KeyField>),
    ) -> Self {
        let sizes = Sizes::new(envelope, key);
        Self { settings, sizes, fixed, step, topic, claimable, identity }
    }

    pub const fn max(&self) -> i64 {
        self.settings.max
    }

    pub const fn claims(&self) -> bool {
        self.settings.claim
    }

    pub fn excess(
        &self,
        headers: usize,
        unset: u64,
        key: Option<&(impl Serialize + ?Sized)>,
        value: &(impl Serialize + ?Sized),
    ) -> i64 {
        let size = self
            .sizes
            .size(self.fixed + headers as u64 * 100, key, Some(value))
            .saturating_sub(unset);
        (size as f64 * self.settings.ratio).ceil() as i64 - self.settings.max
    }

    pub fn cuts<'c, F: Fields>(
        &self,
        headers: usize,
        unset: u64,
        key: Option<&(impl Serialize + ?Sized)>,
        value: &(impl Serialize + ?Sized),
        rows: &[Option<F>; 2],
    ) -> Result<Cuts<'c>, Error> {
        let mut cuts = Cuts::new();
        let excess = self.excess(headers, unset, key, value);
        if excess <= 0 {
            return Ok(cuts);
        }
        let fields = self.sizes.value.fields();
        let row =
            |name: &str| fields.iter().find(|(field, _)| **field == *name).map(|(_, shape)| shape);
        for (side, row_of) in rows.iter().enumerate() {
            let (Some(row_of), Some(shape)) = (row_of, row(["before", "after"][side])) else {
                continue;
            };
            let mut measure = Measure {
                shapes: shape.fields(),
                at: 0,
                side,
                min: self.settings.min,
                cuts: &mut cuts,
                named: false,
            };
            let _ = row_of.write(Form::Java, &mut measure);
            if measure.named {
                return Err(Error::EnforceDecimal);
            }
        }
        let totals = [0, 1].map(|side| {
            cuts.iter().filter(|cut| cut.side == side).map(|cut| cut.len as u64).sum::<u64>()
        });
        let total = totals[0] + totals[1];
        if total == 0 {
            cuts.clear();
            return Ok(cuts);
        }
        let excesses =
            totals.map(|part| (part as f64 / total as f64 * excess as f64).ceil() as i64);
        for cut in &mut cuts {
            let (part, over) = (totals[cut.side], excesses[cut.side]);
            let remove = if over > 0 {
                (cut.len as f64 / part as f64 * over as f64).ceil() as i32
            } else {
                0
            };
            cut.len = cut.len.saturating_sub(usize::try_from(remove).unwrap_or(0));
        }
        Ok(cuts)
    }
}

struct Measure<'a, 'c> {
    shapes: &'a [(Box<str>, Shape)],
    at: usize,
    side: usize,
    min: usize,
    cuts: &'a mut Cuts<'c>,
    named: bool,
}

impl SerializeMap for Measure<'_, '_> {
    type Ok = ();
    type Error = Failed;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Failed> {
        self.at += 1;
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        let at = self.at - 1;
        let bytes = match self.shapes.get(at).map(|(_, shape)| shape) {
            Some(Shape::Text) => false,
            Some(Shape::Bytes(false)) => true,
            Some(Shape::Bytes(true) | Shape::Decimal) => {
                self.named |= value.serialize(Units).ok().flatten().is_some();
                return Ok(());
            }
            _ => return Ok(()),
        };
        let Some(len) = value.serialize(Units).ok().flatten() else { return Ok(()) };
        if len > self.min {
            self.cuts.push(Cut { side: self.side, at, len, bytes, marker: None });
        }
        Ok(())
    }

    fn end(self) -> Result<(), Failed> {
        Ok(())
    }
}

struct Units;

impl Serializer for Units {
    type Ok = Option<usize>;
    type Error = Failed;
    type SerializeSeq = Counted;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char unit unit_struct unit_variant
        newtype_variant tuple tuple_struct tuple_variant map struct struct_variant i128 u128
    }

    fn serialize_str(self, text: &str) -> Result<Self::Ok, Failed> {
        Ok(Some(text.encode_utf16().count()))
    }

    fn collect_str<T: Display + ?Sized>(self, text: &T) -> Result<Self::Ok, Failed> {
        let mut count = Count::default();
        write!(count, "{text}").map_err(|_| Failed)?;
        Ok(Some(count.units))
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<Self::Ok, Failed> {
        Ok(Some(bytes.len()))
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Counted, Failed> {
        Ok(Counted(0))
    }

    fn serialize_none(self) -> Result<Self::Ok, Failed> {
        Ok(None)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Self::Ok, Failed> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Failed> {
        value.serialize(self)
    }
}

struct Counted(usize);

impl SerializeSeq for Counted {
    type Ok = Option<usize>;
    type Error = Failed;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Failed> {
        self.0 += 1;
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Failed> {
        Ok(Some(self.0))
    }
}

#[derive(Default)]
struct Count {
    bytes: usize,
    units: usize,
}

impl Write for Count {
    fn write_str(&mut self, text: &str) -> Formatted {
        self.bytes += text.len();
        self.units += text.encode_utf16().count();
        Ok(())
    }
}

fn unscaled_len(text: &str) -> Option<usize> {
    if let Some(magnitude) = Magnitude::parse(text) {
        return Some(magnitude.signed_len());
    }
    let mantissa = text.split_once(['E', 'e']).map_or(text, |(mantissa, _)| mantissa);
    let digits = mantissa.bytes().filter(|&byte| byte != b'.').collect::<Vec<_>>();
    Some(BigInt::parse_bytes(&digits, 10)?.to_signed_bytes_be().len())
}

#[derive(Clone, Copy)]
struct Sizer<'a>(&'a Shape);

impl Sizer<'_> {
    fn text(self, bytes: usize, decimal: Option<&str>) -> Result<u64, Failed> {
        match self.0 {
            Shape::Decimal => Ok(24 + decimal.and_then(unscaled_len).ok_or(Failed)? as u64),
            Shape::Bytes(_) => Ok(24 + bytes as u64),
            _ => Ok(56 + bytes as u64),
        }
    }
}

impl<'a> Serializer for Sizer<'a> {
    type Ok = u64;
    type Error = Failed;
    type SerializeSeq = Items<'a>;
    type SerializeMap = Entries<'a>;
    type SerializeStruct = Entries<'a>;

    serializer_unsupported! {
        err = (Failed);
        char newtype_variant tuple tuple_struct tuple_variant struct_variant i128 u128
    }

    fn serialize_bool(self, _: bool) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_i8(self, _: i8) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_i16(self, _: i16) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_i32(self, _: i32) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_i64(self, _: i64) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_u8(self, _: u8) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_u16(self, _: u16) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_u32(self, _: u32) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_u64(self, _: u64) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_f32(self, _: f32) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_f64(self, _: f64) -> Result<u64, Failed> {
        Ok(24)
    }

    fn serialize_str(self, text: &str) -> Result<u64, Failed> {
        self.text(text.len(), Some(text))
    }

    fn collect_str<T: Display + ?Sized>(self, text: &T) -> Result<u64, Failed> {
        if matches!(self.0, Shape::Decimal) {
            let mut buffer = ArrayString::<1200>::new();
            if write!(buffer, "{text}").is_ok() {
                return self.text(buffer.len(), Some(&buffer));
            }
            let text = text.to_string();
            return self.text(text.len(), Some(&text));
        }
        let mut count = Count::default();
        write!(count, "{text}").map_err(|_| Failed)?;
        self.text(count.bytes, None)
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<u64, Failed> {
        Ok(24 + bytes.len() as u64)
    }

    fn serialize_none(self) -> Result<u64, Failed> {
        Ok(0)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<u64, Failed> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<u64, Failed> {
        Ok(0)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<u64, Failed> {
        Ok(0)
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<u64, Failed> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<u64, Failed> {
        value.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Items<'a>, Failed> {
        match self.0 {
            Shape::Array(item) => Ok(Items { item: Some(item), total: 64 }),
            Shape::Bytes(_) => Ok(Items { item: None, total: 24 }),
            _ => Err(Failed),
        }
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Entries<'a>, Failed> {
        let total = match self.0 {
            Shape::Struct(base, _) => *base,
            Shape::Map(..) => 88,
            _ => return Err(Failed),
        };
        Ok(Entries { shape: self.0, total, at: 0, field: None })
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Entries<'a>, Failed> {
        self.serialize_map(None)
    }
}

struct Items<'a> {
    item: Option<&'a Shape>,
    total: u64,
}

impl SerializeSeq for Items<'_> {
    type Ok = u64;
    type Error = Failed;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        self.total += self.item.map_or(1, |item| 8 + item.size(value));
        Ok(())
    }

    fn end(self) -> Result<u64, Failed> {
        Ok(self.total)
    }
}

struct Entries<'a> {
    shape: &'a Shape,
    total: u64,
    at: usize,
    field: Option<&'a Shape>,
}

impl SerializeMap for Entries<'_> {
    type Ok = u64;
    type Error = Failed;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Failed> {
        match self.shape {
            Shape::Map(keys, _) => self.total += 16 + keys.size(key),
            Shape::Struct(_, fields) => {
                let named =
                    |(name, _): &&(Box<str>, Shape)| key.serialize(Named(name)).unwrap_or(false);
                let found = fields.get(self.at).filter(named);
                let found = found.or_else(|| fields.iter().find(named));
                self.at = found.map_or(self.at, |found| {
                    fields.iter().position(|field| std::ptr::eq(field, found)).unwrap_or(self.at)
                }) + 1;
                self.field = found.map(|(_, shape)| shape);
            }
            _ => {}
        }
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        match self.shape {
            Shape::Map(_, values) => self.total += values.size(value),
            _ => {
                if let Some(field) =
                    self.field.take().filter(|field| !matches!(field, Shape::Fixed))
                {
                    self.total += field.size(value);
                }
            }
        }
        Ok(())
    }

    fn end(self) -> Result<u64, Failed> {
        Ok(self.total)
    }
}

impl SerializeStruct for Entries<'_> {
    type Ok = u64;
    type Error = Failed;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Failed> {
        SerializeMap::serialize_entry(self, key, value)
    }

    fn end(self) -> Result<u64, Failed> {
        Ok(self.total)
    }
}

struct Named<'a>(&'a str);

impl Serializer for Named<'_> {
    type Ok = bool;
    type Error = Failed;

    serializer_unsupported! {
        err = (Failed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_str(self, text: &str) -> Result<bool, Failed> {
        Ok(text == self.0)
    }
}

pub struct CutMap<'m, M> {
    pub map: &'m mut M,
    pub cuts: &'m [Cut<'m>],
    pub side: usize,
    pub form: Form,
    pub at: usize,
    pub cut: Option<Cut<'m>>,
}

impl<M: SerializeMap> SerializeMap for CutMap<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        let at = self.at;
        self.cut = self.cuts.iter().find(|cut| cut.side == self.side && cut.at == at).copied();
        self.at += 1;
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        match self.cut {
            None => self.map.serialize_value(value),
            Some(Cut { marker: Some(marker), bytes: true, len: usize::MAX, .. }) => {
                self.map.serialize_value(&RawBytes(marker.as_bytes(), self.form))
            }
            Some(Cut { marker: Some(marker), len: usize::MAX, .. }) => {
                self.map.serialize_value(marker)
            }
            Some(Cut { marker: Some(marker), len, bytes: true, .. }) => {
                let value = &RawBytes(marker.as_bytes(), self.form);
                self.map.serialize_value(&Truncated { value, len, bytes: true, form: self.form })
            }
            Some(Cut { marker: Some(marker), len, .. }) => {
                let value = marker;
                self.map.serialize_value(&Truncated { value, len, bytes: false, form: self.form })
            }
            Some(Cut { len, bytes, .. }) => {
                self.map.serialize_value(&Truncated { value, len, bytes, form: self.form })
            }
        }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

struct Truncated<'a, T: ?Sized> {
    value: &'a T,
    len: usize,
    bytes: bool,
    form: Form,
}

impl<T: Serialize + ?Sized> Serialize for Truncated<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { len, bytes, form, .. } = *self;
        self.value.serialize(Truncating { inner: serializer, len, bytes, form })
    }
}

struct Truncating<S> {
    inner: S,
    len: usize,
    bytes: bool,
    form: Form,
}

impl<S: Serializer> Serializer for Truncating<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Head<S::SerializeSeq>;

    serializer_unsupported! {
        err = (S::Error::custom("only text and bytes can be truncated"));
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char unit unit_struct unit_variant
        newtype_variant tuple tuple_struct tuple_variant map struct struct_variant i128 u128
    }

    fn serialize_seq(self, size: Option<usize>) -> Result<Head<S::SerializeSeq>, S::Error> {
        let size = size.map(|size| size.min(self.len));
        Ok(Head { inner: self.inner.serialize_seq(size)?, left: self.len })
    }

    fn serialize_str(self, text: &str) -> Result<S::Ok, S::Error> {
        let mut left = self.len;
        let end = text
            .char_indices()
            .find(|(_, char)| {
                let units = char.len_utf16();
                let over = units > left;
                left = left.saturating_sub(units);
                over
            })
            .map_or(text.len(), |(at, _)| at);
        self.inner.serialize_str(&text[..end])
    }

    fn collect_str<T: Display + ?Sized>(self, text: &T) -> Result<S::Ok, S::Error> {
        match (self.bytes, self.form) {
            (true, Form::String) => self.inner.collect_str(&JavaBuffer(self.len)),
            (true, _) => self.inner.collect_str(&Encoded { text, len: self.len }),
            (false, _) => self.inner.collect_str(&Prefix { text, len: self.len }),
        }
    }

    fn serialize_bytes(self, bytes: &[u8]) -> Result<S::Ok, S::Error> {
        let bytes = &bytes[..self.len.min(bytes.len())];
        match self.form {
            Form::String => self.inner.collect_str(&JavaBuffer(bytes.len())),
            form => RawBytes(bytes, form).serialize(self.inner),
        }
    }

    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.inner.serialize_none()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }
}

struct Head<Q> {
    inner: Q,
    left: usize,
}

impl<Q: SerializeSeq> SerializeSeq for Head<Q> {
    type Ok = Q::Ok;
    type Error = Q::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Q::Error> {
        if self.left == 0 {
            return Ok(());
        }
        self.left -= 1;
        self.inner.serialize_element(value)
    }

    fn end(self) -> Result<Q::Ok, Q::Error> {
        self.inner.end()
    }
}

struct Encoded<'a, T: ?Sized> {
    text: &'a T,
    len: usize,
}

impl<T: Display + ?Sized> Display for Encoded<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let mut out = Groups { out: f, whole: self.len / 3 * 4, tail: ArrayString::new() };
        write!(out, "{}", self.text)?;
        let rest = self.len % 3;
        if rest == 0 {
            return Ok(());
        }
        let mut bytes = [0; 3];
        STANDARD_NO_PAD
            .decode_slice_unchecked(out.tail.trim_end_matches('='), &mut bytes)
            .map_err(|_| std::fmt::Error)?;
        Base64Display::new(&bytes[..rest], &STANDARD).fmt(out.out)
    }
}

struct Groups<'a, 'b> {
    out: &'a mut Formatter<'b>,
    whole: usize,
    tail: ArrayString<4>,
}

impl Write for Groups<'_, '_> {
    fn write_str(&mut self, text: &str) -> Formatted {
        for char in text.chars() {
            if self.whole > 0 {
                self.whole -= 1;
                self.out.write_char(char)?;
            } else if self.tail.try_push(char).is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

struct Prefix<'a, T: ?Sized> {
    text: &'a T,
    len: usize,
}

impl<T: Display + ?Sized> Display for Prefix<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        write!(Limit { out: f, left: self.len }, "{}", self.text)
    }
}

struct Limit<'a, 'b> {
    out: &'a mut Formatter<'b>,
    left: usize,
}

impl Write for Limit<'_, '_> {
    fn write_str(&mut self, text: &str) -> Formatted {
        for char in text.chars() {
            let units = char.len_utf16();
            if units > self.left {
                self.left = 0;
                return Ok(());
            }
            self.left -= units;
            self.out.write_char(char)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use base64::engine::Engine;
    use base64::engine::general_purpose::STANDARD;

    use rivule_storage::ClaimSettings;
    use serde_json::{Value, json};

    use super::{Claim, Cut, Cuts, Encoded, Enforce, EnforceSettings, Magnitude, Prefix, Shape};

    fn refused(options: Value, class: Option<&str>) -> String {
        let mut settings = json!({"type": "io.debezium.transforms.EnforceRecordSize"});
        if let (Some(settings), Value::Object(options)) = (settings.as_object_mut(), options) {
            settings.extend(options);
        }
        let settings = serde_json::from_value::<EnforceSettings>(settings).expect("settings");
        let storage = serde_json::from_value::<ClaimSettings>(json!({})).expect("storage");
        match Enforce::new(&settings) {
            Err(error) => error.to_string(),
            Ok(_) => Claim::new(&settings, class, &storage)
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default(),
        }
    }

    #[test]
    fn config_errors_read_like_kafka() {
        let invalid = |value: &str, name: &str, message: &str| {
            format!("Invalid value {value} for configuration {name}: {message}")
        };
        let cases = [
            (
                json!({}),
                "Missing required configuration \"max.bytes\" which has no default value."
                    .to_owned(),
            ),
            (json!({"max.bytes": " 1x"}), invalid(" 1x", "max.bytes", "Not a number of type INT")),
            (json!({"max.bytes": "0"}), invalid("0", "max.bytes", "Must be a positive integer")),
            (
                json!({"max.bytes": "9", "compression.ratio": "a"}),
                invalid("a", "compression.ratio", "Not a number of type DOUBLE"),
            ),
            (
                json!({"max.bytes": "9", "compression.ratio": "-2"}),
                invalid("-2.0", "compression.ratio", "Must be a positive number"),
            ),
            (
                json!({"max.bytes": "9", "min.field.size": "-1"}),
                invalid("-1", "min.field.size", "Must be non-negative"),
            ),
            (
                json!({"max.bytes": "9", "strategy": "Truncate"}),
                invalid("Truncate", "strategy", "String must be one of: truncate, claim_check"),
            ),
            (
                json!({"max.bytes": "9", "strategy": "claim_check"}),
                invalid(
                    "null",
                    "claim.check.storage.class",
                    "Must be set when strategy is 'claim_check'",
                ),
            ),
        ];
        for (options, message) in cases {
            assert_eq!(refused(options, None), message);
        }
        let claim = json!({"max.bytes": "9", "strategy": "claim_check", "claim.check.columns.include.list": " , "});
        let message = "Must contain at least one column when strategy is 'claim_check'";
        assert_eq!(
            refused(claim, Some("x.Y")),
            invalid("[, ]", "claim.check.columns.include.list", message)
        );
        let claim = json!({"max.bytes": "9", "strategy": "claim_check", "claim.check.columns.include.list": "doc"});
        let message = "Unable to instantiate claim-check storage class: Unable to find class x.Y";
        assert_eq!(
            refused(claim, Some(" x.Y ")),
            invalid("x.Y", "claim.check.storage.class", message)
        );
    }

    #[test]
    fn decimals_of_any_length_are_measured() {
        let big = format!("1{}", "0".repeat(1100));
        assert_eq!(Shape::Decimal.size(big.as_str()), 24 + 457);
        assert_eq!(Shape::Decimal.size(&format_args!("-{big}")), 24 + 457);
        assert_eq!(Shape::Decimal.size(&format_args!("{big}.5")), 24 + 458);
    }

    #[test]
    fn later_steps_cut_what_earlier_steps_left() {
        let cut = |side, at, len| Cut { side, at, len, bytes: false, marker: None };
        let mut cuts = Cuts::new();
        Cut::merge(&mut cuts, [cut(1, 0, 9)]);
        Cut::merge(&mut cuts, [cut(1, 0, 4), Cut::marker(0, 2, false, "marker")]);
        Cut::merge(&mut cuts, [cut(0, 2, 3), cut(1, 3, 7)]);
        Cut::merge(&mut cuts, [Cut::marker(1, 3, true, "m")]);
        let seen = cuts.iter().map(|cut| (cut.side, cut.at, cut.len, cut.marker));
        let seen = seen.collect::<Vec<_>>();
        let expected = [(1, 0, 4, None), (0, 2, 3, Some("marker")), (1, 3, usize::MAX, Some("m"))];
        assert_eq!(seen, expected);
    }

    #[test]
    fn decimals_are_measured_like_big_integer_bytes() {
        let cases = [
            ("0", 1),
            ("127", 1),
            ("128", 2),
            ("-128", 1),
            ("-129", 2),
            ("32767", 2),
            ("-32768", 2),
            ("32768", 3),
            ("1.50", 2),
            ("-4294967296", 5),
            ("4294967296", 5),
        ];
        for (text, len) in cases {
            assert_eq!(Magnitude::parse(text).map(|value| value.signed_len()), Some(len), "{text}");
        }
    }

    #[test]
    fn prefixes_keep_whole_characters_and_bytes() {
        let bytes = [0, 255, 7, 9, 200];
        let text = STANDARD.encode(bytes);
        for len in 0..=bytes.len() {
            let cut = Encoded { text: &text, len }.to_string();
            assert_eq!(cut, STANDARD.encode(&bytes[..len]), "{len}");
        }
        assert_eq!(Prefix { text: "a😀b", len: 2 }.to_string(), "a");
        assert_eq!(Prefix { text: "a😀b", len: 3 }.to_string(), "a😀");
    }
}
