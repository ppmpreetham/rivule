use std::fmt::{self, Display, Formatter, Write};

use chrono::Timelike;
use num_bigint::{BigInt, BigUint, Sign};
use rivule_core::{
    JavaBytes, JavaDecimal, JavaReal, Stamp, Structure, parse_date, parse_timestamp,
};
use uuid::Uuid;

use super::queue::Edge;
use super::serial::{
    BIG_DECIMAL, BIG_INTEGER, BOOLEAN, DOUBLE, Element, FLOAT, INTEGER, Item, LONG, Malformed,
    PG_OBJECT, Reader, SPECIAL_DECIMAL, SPECIAL_VALUE, Shared, TIME, UUID, Writer,
};
use crate::kind::{Kind, Text, Width};
use crate::literal::Money;
use crate::table::Column;

const LOCAL_DATE: u8 = 3;
const MAX_SCALE: usize = 1 << 18;
const LOCAL_DATE_TIME: u8 = 5;
const OFFSET_DATE_TIME: u8 = 10;
const DATE_INFINITY: [Moment; 2] = [
    Moment { year: 5_877_611, month: 6, day: 21, hour: 0, minute: 0, second: 0, nano: 0 },
    Moment { year: -5_877_611, month: 6, day: 22, hour: 0, minute: 0, second: 0, nano: 0 },
];
const TIME_INFINITY: [Moment; 2] = [
    Moment { year: 292_278_994, month: 8, day: 16, hour: 23, minute: 0, second: 0, nano: 0 },
    Moment { year: -292_275_055, month: 5, day: 16, hour: 23, minute: 0, second: 0, nano: 0 },
];
const INFINITIES: [&str; 2] = ["infinity", "-infinity"];
const SPECIALS: [(&str, &str); 3] =
    [("NaN", "NAN"), ("Infinity", "POSITIVE_INFINITY"), ("-Infinity", "NEGATIVE_INFINITY")];

#[derive(Debug, PartialEq, Eq)]
pub enum Class {
    Integer,
    Long,
    Float,
    Double,
    Boolean,
    Text,
    Decimal,
    Money,
    Uuid,
    Bytes,
    Date,
    DateTime,
    Instant,
    Object(Box<str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Moment {
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    nano: u32,
}

impl Class {
    pub fn of(column: &Column) -> Option<Self> {
        let (kind, array, type_name) = column.shape()?;
        if array {
            return None;
        }
        Some(match kind {
            Kind::Int(Width::Tiny | Width::Short | Width::Int) => Self::Integer,
            Kind::Int(Width::Long | Width::Oid) => Self::Long,
            Kind::Bool => Self::Boolean,
            Kind::Real => Self::Float,
            Kind::Double => Self::Double,
            Kind::Numeric { .. } | Kind::Loose { .. } => Self::Decimal,
            Kind::Money => Self::Money,
            Kind::Bytes => Self::Bytes,
            Kind::Text(Text::Uuid) => Self::Uuid,
            Kind::Text(Text::Plain | Text::Padded | Text::Internal | Text::Enum)
            | Kind::Bit
            | Kind::Bits { .. }
            | Kind::Time(_)
            | Kind::TimeTz
            | Kind::Structured(Structure::Time(_) | Structure::ZonedTime(_)) => Self::Text,
            Kind::Text(
                Text::Json | Text::Other | Text::Ltree | Text::TsVector | Text::Citext | Text::Isbn,
            ) => Self::Object(type_name.into()),
            Kind::Date(_) | Kind::Structured(Structure::Date) => Self::Date,
            Kind::Timestamp(_) | Kind::Structured(Structure::Timestamp(_)) => Self::DateTime,
            Kind::TimestampTz { .. } | Kind::Structured(Structure::ZonedTimestamp(_)) => {
                Self::Instant
            }
            _ => return None,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Shown<'a>(pub Option<&'a str>, pub &'a Class);

impl Display for Shown<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self(value, class) = *self;
        let Some(text) = value else { return f.write_str("<null>") };
        let shown = match class {
            Class::Boolean => {
                return f.write_str(if matches!(text, "t" | "true") { "true" } else { "false" });
            }
            Class::Float => text.parse::<f32>().ok().map(|value| JavaReal(value).fmt(f)),
            Class::Double => text.parse::<f64>().ok().map(|value| JavaReal(value).fmt(f)),
            Class::Decimal => SPECIALS
                .iter()
                .find(|(name, _)| *name == text)
                .map(|(_, constant)| f.write_str(constant)),
            Class::Money => Money { text, scale: None }
                .amount()
                .map(|amount| JavaDecimal { text: &amount, scale: 0 }.fmt(f)),
            Class::Bytes => bytes(text).map(|bytes| JavaBytes::new(bytes).fmt(f)),
            Class::Date => date(text).map(|at| local_date(f, at)),
            Class::DateTime => stamp(text).map(|at| local_date_time(f, at)),
            Class::Instant => {
                stamp(text).map(|at| local_date_time(f, at).and_then(|()| f.write_str("Z")))
            }
            _ => None,
        };
        shown.unwrap_or_else(|| f.write_str(text))
    }
}

fn local_date(f: &mut Formatter<'_>, at: Moment) -> fmt::Result {
    match at.year {
        year @ 10_000.. => write!(f, "+{year}")?,
        year @ ..0 => write!(f, "-{:04}", year.unsigned_abs())?,
        year => write!(f, "{year:04}")?,
    }
    write!(f, "-{:02}-{:02}", at.month, at.day)
}

fn local_date_time(f: &mut Formatter<'_>, at: Moment) -> fmt::Result {
    local_date(f, at)?;
    write!(f, "T{:02}:{:02}", at.hour, at.minute)?;
    if at.second == 0 && at.nano == 0 {
        return Ok(());
    }
    write!(f, ":{:02}", at.second)?;
    match at.nano {
        0 => Ok(()),
        nano if nano % 1_000_000 == 0 => write!(f, ".{:03}", nano / 1_000_000),
        nano if nano % 1000 == 0 => write!(f, ".{:06}", nano / 1000),
        nano => write!(f, ".{nano:09}"),
    }
}

pub fn serialize(edge: Option<&Edge>, classes: &[Class]) -> String {
    let mut writer = Writer::new();
    match edge {
        None => writer.null(),
        Some(edge) => {
            writer.array(edge.len());
            for (at, value) in edge.iter().enumerate() {
                let class = classes.get(at).unwrap_or(&Class::Text);
                match value {
                    None => writer.null(),
                    Some(text) => write(&mut writer, class, text),
                }
            }
        }
    }
    let bytes = writer.finish();
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(hex, "{byte:02x}").unwrap_or_default();
    }
    hex
}

fn write<'k>(writer: &mut Writer<'k>, class: &'k Class, text: &str) {
    let written = match class {
        Class::Integer => text.parse().map(|value| integer(writer, value)).is_ok(),
        Class::Long => text.parse().map(|value| long(writer, value)).is_ok(),
        Class::Boolean => {
            let value = matches!(text, "t" | "true");
            if !writer.shared(&BOOLEAN, Shared::Boolean(value)) {
                writer.byte(u8::from(value));
            }
            true
        }
        Class::Float => text.parse::<f32>().map(|value| float(writer, value)).is_ok(),
        Class::Double => text.parse::<f64>().map(|value| double(writer, value)).is_ok(),
        Class::Text => {
            writer.string(text);
            true
        }
        Class::Decimal => decimal(writer, text),
        Class::Money => {
            Money { text, scale: None }.amount().is_some_and(|amount| big_decimal(writer, &amount))
        }
        Class::Uuid => Uuid::parse_str(text).map(|uuid| unique(writer, uuid)).is_ok(),
        Class::Bytes => bytes(text).map(|bytes| writer.bytes(&bytes)).is_some(),
        Class::Date => date(text).map(|date| time(writer, LOCAL_DATE, date, None)).is_some(),
        Class::DateTime => stamp(text).map(|at| time(writer, LOCAL_DATE_TIME, at, None)).is_some(),
        Class::Instant => {
            stamp(text).map(|at| time(writer, OFFSET_DATE_TIME, at, Some(0))).is_some()
        }
        Class::Object(kind) => {
            writer.object(&PG_OBJECT);
            if !writer.recall(Shared::TypeName(kind)) {
                let handle = writer.string(kind);
                writer.remember(Shared::TypeName(kind), handle);
            }
            writer.string(text);
            true
        }
    };
    if !written {
        writer.string(text);
    }
}

fn integer(writer: &mut Writer<'_>, value: i32) {
    if !writer.shared(&INTEGER, Shared::Integer(value)) {
        writer.int(value);
    }
}

fn long(writer: &mut Writer<'_>, value: i64) {
    if !writer.shared(&LONG, Shared::Long(value)) {
        writer.long(value);
    }
}

fn float(writer: &mut Writer<'_>, value: f32) {
    writer.object(&FLOAT);
    let value = if value.is_nan() { f32::NAN } else { value };
    writer.int(value.to_bits().cast_signed());
}

fn double(writer: &mut Writer<'_>, value: f64) {
    writer.object(&DOUBLE);
    let value = if value.is_nan() { f64::NAN } else { value };
    writer.long(value.to_bits().cast_signed());
}

fn unique(writer: &mut Writer<'_>, uuid: Uuid) {
    let (most, least) = uuid.as_u64_pair();
    writer.object(&UUID);
    writer.long(least.cast_signed());
    writer.long(most.cast_signed());
}

fn decimal(writer: &mut Writer<'_>, text: &str) -> bool {
    let special = SPECIALS.iter().find(|(name, _)| *name == text).map(|(_, constant)| *constant);
    if special.is_none() && parse_decimal(text).is_none() {
        return false;
    }
    if let Some(constant) = special {
        if writer.recall(Shared::Special(constant)) {
            return true;
        }
        let handle = writer.object(&SPECIAL_DECIMAL);
        writer.remember(Shared::Special(constant), handle);
        writer.null();
        writer.enumeration(&SPECIAL_VALUE, constant);
    } else {
        writer.object(&SPECIAL_DECIMAL);
        big_decimal(writer, text);
        writer.null();
    }
    true
}

fn parse_decimal(text: &str) -> Option<(BigInt, i32)> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = whole.bytes().chain(fraction.bytes()).filter(|&byte| byte != b'+');
    let digits = digits.collect::<Vec<_>>();
    let scale = i32::try_from(fraction.len()).ok()?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((BigInt::parse_bytes(&digits, 10)?, scale))
}

fn big_decimal(writer: &mut Writer<'_>, text: &str) -> bool {
    let Some((unscaled, scale)) = parse_decimal(text) else { return false };
    let (sign, magnitude) = unscaled.to_bytes_be();
    let (signum, magnitude) = match sign {
        Sign::Minus => (-1, magnitude),
        Sign::NoSign => (0, Vec::new()),
        Sign::Plus => (1, magnitude),
    };
    let compact = text.strip_prefix(['-', '+']).unwrap_or(text).len() <= 18;
    let small = i8::try_from(&unscaled).ok().filter(|value| compact && (-16..=16).contains(value));
    let small = small.map(Shared::BigInteger);
    writer.object(&BIG_DECIMAL);
    writer.int(scale);
    if !small.is_some_and(|small| writer.recall(small)) {
        let handle = writer.object(&BIG_INTEGER);
        if let Some(small) = small {
            writer.remember(small, handle);
        }
        for value in [-1, -1, -2, -2, signum] {
            writer.int(value);
        }
        writer.bytes(&magnitude);
        writer.end();
    }
    writer.end();
    true
}

fn bytes(text: &str) -> Option<Vec<u8>> {
    let hex = text.strip_prefix("\\x")?;
    let digits = hex.as_bytes().chunks(2);
    digits.map(|pair| u8::from_str_radix(str::from_utf8(pair).ok()?, 16).ok()).collect()
}

const DATE_TIME: Moment =
    Moment { year: 0, month: 0, day: 0, hour: 0, minute: 0, second: 0, nano: 0 };

fn date(text: &str) -> Option<Moment> {
    if let Some(at) = INFINITIES.iter().position(|infinite| *infinite == text) {
        return Some(DATE_INFINITY[at]);
    }
    let date = parse_date(text)?;
    let (month, day) = (u8::try_from(date.month()).ok()?, u8::try_from(date.day()).ok()?);
    Some(Moment { year: date.year(), month, day, ..DATE_TIME })
}

fn stamp(text: &str) -> Option<Moment> {
    if let Some(at) = INFINITIES.iter().position(|infinite| *infinite == text) {
        return Some(TIME_INFINITY[at]);
    }
    moment(parse_timestamp(text)?)
}

fn moment(at: Stamp) -> Option<Moment> {
    let part = |value: u32| u8::try_from(value).ok();
    let (date, time) = (at.date(), at.time());
    Some(Moment {
        year: date.year(),
        month: part(date.month())?,
        day: part(date.day())?,
        hour: part(time.hour())?,
        minute: part(time.minute())?,
        second: part(time.second())?,
        nano: time.nanosecond(),
    })
}

fn time(writer: &mut Writer<'_>, kind: u8, at: Moment, offset: Option<i32>) {
    let infinities = if kind == LOCAL_DATE { &DATE_INFINITY } else { &TIME_INFINITY };
    let infinite = infinities.iter().position(|infinite| *infinite == at);
    let infinite = infinite.map(|at| Shared::Infinity(kind, at));
    if infinite.is_some_and(|infinite| writer.recall(infinite)) {
        return;
    }
    let mut data = Vec::with_capacity(20);
    data.push(kind);
    data.extend(at.year.to_be_bytes());
    data.extend([at.month, at.day]);
    if kind != LOCAL_DATE {
        let (hour, minute, second) = (at.hour, at.minute, at.second);
        match (at.nano, second, minute) {
            (0, 0, 0) => data.push(!hour),
            (0, 0, _) => data.extend([hour, !minute]),
            (0, ..) => data.extend([hour, minute, !second]),
            (nano, ..) => {
                data.extend([hour, minute, second]);
                data.extend(nano.to_be_bytes());
            }
        }
    }
    if let Some(seconds) = offset {
        if let Some(quarters) = i8::try_from(seconds / 900).ok().filter(|_| seconds % 900 == 0) {
            data.push(quarters.cast_unsigned());
        } else {
            data.push(127);
            data.extend(seconds.to_be_bytes());
        }
    }
    let handle = writer.object(&TIME);
    if let Some(infinite) = infinite {
        writer.remember(infinite, handle);
    }
    writer.block(&data);
}

pub type Keys = (Edge, Box<[Class]>);

pub fn deserialize(hex: &str) -> Result<Option<Keys>, Malformed> {
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| hex.get(at..at + 2).and_then(|pair| u8::from_str_radix(pair, 16).ok()))
        .collect::<Option<Vec<_>>>()
        .ok_or(Malformed::Ended)?;
    let (reader, root) = Reader::read(&bytes)?;
    let Some(Item::Array(elements)) = reader.item(root) else {
        return match root {
            Element::Null => Ok(None),
            _ => Err(Malformed::Unsupported("a value that is not an array".into())),
        };
    };
    let mut edge = Vec::with_capacity(elements.len());
    let mut classes = Vec::with_capacity(elements.len());
    for &element in elements {
        let (class, text) = read(&reader, element)?.unzip();
        edge.push(text.map(Into::into));
        classes.push(class.unwrap_or(Class::Text));
    }
    Ok(Some((edge.into(), classes.into())))
}

fn field(fields: &[(String, Element)], name: &str) -> Option<Element> {
    fields.iter().rev().find(|(field, _)| field == name).map(|(_, value)| *value)
}

fn read(reader: &Reader<'_>, element: Element) -> Result<Option<(Class, String)>, Malformed> {
    let unsupported = |name: &str| Malformed::Unsupported(name.into());
    let item = match element {
        Element::Null => return Ok(None),
        element => reader.item(element).ok_or_else(|| unsupported("a primitive value"))?,
    };
    let (class, fields, block) = match item {
        Item::Text(text) => return Ok(Some((Class::Text, text.as_str().into()))),
        Item::Bytes(bytes) => {
            let mut text = String::from("\\x");
            bytes.iter().for_each(|byte| write!(text, "{byte:02x}").unwrap_or_default());
            return Ok(Some((Class::Bytes, text)));
        }
        Item::Object { class, fields, block } => (reader.class_name(*class), fields, block),
        Item::Enum { class, .. } => return Err(unsupported(reader.class_name(*class))),
        Item::Class(_) | Item::Array(_) => return Err(unsupported("a nested array or class")),
    };
    let number = |name| match field(fields, name) {
        Some(Element::Integer(value)) => Ok(value),
        _ => Err(unsupported(class)),
    };
    let real = || match field(fields, "value") {
        Some(Element::Real(value)) => Ok(value),
        _ => Err(unsupported(class)),
    };
    Ok(Some(match class {
        "java.lang.Integer" | "java.lang.Short" | "java.lang.Byte" => {
            (Class::Integer, number("value")?.to_string())
        }
        "java.lang.Long" => (Class::Long, number("value")?.to_string()),
        "java.lang.Boolean" => (Class::Boolean, (number("value")? != 0).to_string()),
        #[expect(clippy::cast_possible_truncation, reason = "a Java float was widened on read")]
        "java.lang.Float" => (Class::Float, real_text(real()? as f32)),
        "java.lang.Double" => (Class::Double, real_text(real()?)),
        "java.util.UUID" => {
            let (most, least) = (number("mostSigBits")?, number("leastSigBits")?);
            let uuid = Uuid::from_u64_pair(most.cast_unsigned(), least.cast_unsigned());
            (Class::Uuid, uuid.hyphenated().to_string())
        }
        "java.math.BigDecimal" => (Class::Money, decimal_text(reader, element)?),
        "io.debezium.data.SpecialValueDecimal" => {
            let special = field(fields, "specialValue").and_then(|value| reader.item(value));
            let text = if let Some(Item::Enum { name, .. }) = special {
                let found = SPECIALS.iter().find(|(_, constant)| constant == name);
                found.map(|(text, _)| (*text).into()).ok_or_else(|| unsupported(name))?
            } else {
                let value = field(fields, "decimalValue").ok_or_else(|| unsupported(class))?;
                decimal_text(reader, value)?
            };
            (Class::Decimal, text)
        }
        "java.time.Ser" => time_text(block).ok_or_else(|| unsupported(class))?,
        _ => {
            let text = |name| match field(fields, name).and_then(|value| reader.item(value)) {
                Some(Item::Text(text)) => Some(text.as_str()),
                _ => None,
            };
            let value = text("value").ok_or_else(|| unsupported(class))?;
            (Class::Object(text("type").unwrap_or_default().into()), value.into())
        }
    }))
}

fn real_text<T: Copy + Into<f64> + ToString>(value: T) -> String {
    match value.into() {
        wide if wide.is_nan() => "NaN".into(),
        f64::INFINITY => "Infinity".into(),
        f64::NEG_INFINITY => "-Infinity".into(),
        _ => value.to_string(),
    }
}

fn decimal_text(reader: &Reader<'_>, element: Element) -> Result<String, Malformed> {
    let unsupported = || Malformed::Unsupported("java.math.BigDecimal".into());
    let Some(Item::Object { fields, .. }) = reader.item(element) else { return Err(unsupported()) };
    let Some(Element::Integer(scale)) = field(fields, "scale") else { return Err(unsupported()) };
    let integer = field(fields, "intVal").and_then(|value| reader.item(value));
    let Some(Item::Object { fields, .. }) = integer else { return Err(unsupported()) };
    let Some(Element::Integer(signum)) = field(fields, "signum") else { return Err(unsupported()) };
    let magnitude = field(fields, "magnitude").and_then(|value| reader.item(value));
    let Some(Item::Bytes(magnitude)) = magnitude else { return Err(unsupported()) };
    let digits = BigUint::from_bytes_be(magnitude).to_string();
    let sign = if signum < 0 { "-" } else { "" };
    let width = usize::try_from(scale.unsigned_abs()).map_err(|_| unsupported())?;
    if width > MAX_SCALE {
        return Err(unsupported());
    }
    Ok(match scale {
        0 => format!("{sign}{digits}"),
        ..0 => format!("{sign}{digits}{}", "0".repeat(width)),
        _ => {
            let padded = format!("{digits:0>length$}", length = width + 1);
            let (whole, fraction) = padded.split_at(padded.len() - width);
            format!("{sign}{whole}.{fraction}")
        }
    })
}

fn time_text(block: &[u8]) -> Option<(Class, String)> {
    let (&kind, rest) = block.split_first()?;
    let mut data = rest.iter().copied();
    let mut next = || data.next();
    let year = i32::from_be_bytes([next()?, next()?, next()?, next()?]);
    let (month, day) = (next()?, next()?);
    let mut at = Moment { year, month, day, ..DATE_TIME };
    if kind == LOCAL_DATE {
        let infinite = DATE_INFINITY.iter().position(|infinite| *infinite == at);
        return Some((Class::Date, infinite.map_or_else(|| civil(at, false), infinity)));
    }
    let hour = next()?;
    if hour >= 0x80 {
        at.hour = !hour;
    } else {
        at.hour = hour;
        let minute = next()?;
        if minute >= 0x80 {
            at.minute = !minute;
        } else {
            at.minute = minute;
            let second = next()?;
            if second >= 0x80 {
                at.second = !second;
            } else {
                at.second = second;
                at.nano = u32::from_be_bytes([next()?, next()?, next()?, next()?]);
            }
        }
    }
    let infinite = TIME_INFINITY.iter().position(|infinite| *infinite == at);
    match kind {
        LOCAL_DATE_TIME => {
            Some((Class::DateTime, infinite.map_or_else(|| civil(at, true), infinity)))
        }
        OFFSET_DATE_TIME => {
            let quarters = next()?.cast_signed();
            let seconds = match quarters {
                127 => i32::from_be_bytes([next()?, next()?, next()?, next()?]),
                quarters => i32::from(quarters) * 900,
            };
            let text = match infinite {
                Some(at) if seconds == 0 => infinity(at),
                _ => zoned(at, seconds),
            };
            Some((Class::Instant, text))
        }
        _ => None,
    }
}

fn infinity(at: usize) -> String {
    INFINITIES[at].into()
}

fn civil(at: Moment, clock: bool) -> String {
    era(body(at, clock), at)
}

fn body(at: Moment, clock: bool) -> String {
    let mut text = String::with_capacity(40);
    let year = if at.year > 0 { at.year } else { 1 - at.year };
    write!(text, "{year:04}-{:02}-{:02}", at.month, at.day).unwrap_or_default();
    if clock {
        write!(text, " {:02}:{:02}:{:02}", at.hour, at.minute, at.second).unwrap_or_default();
        if at.nano > 0 {
            let fraction = format!("{:09}", at.nano);
            write!(text, ".{}", fraction.trim_end_matches('0')).unwrap_or_default();
        }
    }
    text
}

fn era(mut text: String, at: Moment) -> String {
    if at.year <= 0 {
        text.push_str(" BC");
    }
    text
}

fn zoned(at: Moment, seconds: i32) -> String {
    let mut text = body(at, true);
    let sign = if seconds < 0 { '-' } else { '+' };
    let seconds = seconds.unsigned_abs();
    write!(text, "{sign}{:02}:{:02}", seconds / 3600, seconds / 60 % 60).unwrap_or_default();
    if !seconds.is_multiple_of(60) {
        write!(text, ":{:02}", seconds % 60).unwrap_or_default();
    }
    era(text, at)
}
#[cfg(test)]
mod tests {
    use super::Class::{
        Boolean, Bytes, Date, DateTime, Decimal, Double, Float, Instant, Integer, Long, Money,
        Text, Uuid,
    };
    use super::{Class, Malformed, deserialize, serialize};
    use crate::incremental::queue::Edge;

    fn edge(values: &str) -> Edge {
        let values = serde_json::from_str::<Vec<Option<String>>>(values).expect("a list");
        values.into_iter().map(|value| value.map(Into::into)).collect()
    }

    fn texts(hex: &str) -> Edge {
        deserialize(hex).expect("java data").expect("an array").0
    }

    const GOLDEN: [(&str, &[Class], &str, &str); 15] = [
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000004737200116a6176612e6c616e672e496e746567657212e2a0a4f781873802000149000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b02000078700000000771007e00047371007e0002000003e87371007e0002000003e8",
            &[Integer, Integer, Integer, Integer],
            r#"["7","7","1000","1000"]"#,
            r#"["7","7","1000","1000"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000027372000e6a6176612e6c616e672e4c6f6e673b8be490cc8f23df0200014a000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000000000000057371007e0002ffffffffffffff38",
            &[Long, Long],
            r#"["5","-200"]"#,
            r#"["5","-200"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000037400026162740004c3a9c08070",
            &[Text, Text, Text],
            r#"["ab","é\u0000",null]"#,
            r#"["ab","é\u0000",null]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000003737200116a6176612e6c616e672e426f6f6c65616ecd207280d59cfaee0200015a000576616c75657870017371007e00020071007e0003",
            &[Boolean, Boolean, Boolean],
            r#"["t","f","t"]"#,
            r#"["true","false","true"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000037372000f6a6176612e6c616e672e466c6f6174daedc9a2db3cf0ec02000146000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b02000078703fc00000737200106a6176612e6c616e672e446f75626c6580b3c24a296bfb0402000144000576616c75657871007e00037ff80000000000007371007e00054002000000000000",
            &[Float, Double, Double],
            r#"["1.5","NaN","2.25"]"#,
            r#"["1.5","NaN","2.25"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000017372000e6a6176612e7574696c2e55554944bc9903f7986d852f0200024a000c6c65617374536967426974734a000b6d6f7374536967426974737870a456426614174000123e4567e89b12d3",
            &[Uuid],
            r#"["123e4567-e89b-12d3-a456-426614174000"]"#,
            r#"["123e4567-e89b-12d3-a456-426614174000"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000001757200025b42acf317f8060854e002000078700000000201ff",
            &[Bytes],
            r#"["\\x01ff"]"#,
            r#"["\\x01ff"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000273720024696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c00000000000000010200024c000c646563696d616c56616c75657400164c6a6176612f6d6174682f426967446563696d616c3b4c000c7370656369616c56616c75657400334c696f2f646562657a69756d2f646174612f5370656369616c56616c7565446563696d616c245370656369616c56616c75653b7870737200146a6176612e6d6174682e426967446563696d616c54c71557f981284f0300024900057363616c654c0006696e7456616c7400164c6a6176612f6d6174682f426967496e74656765723b787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000002737200146a6176612e6d6174682e426967496e74656765728cfc9f1fa93bfb1d030006490008626974436f756e744900096269744c656e67746849001366697273744e6f6e7a65726f427974654e756d49000c6c6f776573745365744269744900067369676e756d5b00096d61676e69747564657400025b427871007e0008fffffffffffffffffffffffefffffffeffffffff757200025b42acf317f8060854e002000078700000000204e27878707371007e00027371007e0006000000007371007e000afffffffffffffffffffffffefffffffe000000007571007e000d00000000787870",
            &[Decimal, Decimal],
            r#"["-12.50","0"]"#,
            r#"["-12.50","0"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000373720024696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c00000000000000010200024c000c646563696d616c56616c75657400164c6a6176612f6d6174682f426967446563696d616c3b4c000c7370656369616c56616c75657400334c696f2f646562657a69756d2f646174612f5370656369616c56616c7565446563696d616c245370656369616c56616c75653b7870707e720031696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c245370656369616c56616c756500000000000000001200007872000e6a6176612e6c616e672e456e756d000000000000000012000078707400034e414e7371007e0002707e71007e0006740011504f5349544956455f494e46494e4954597371007e0002707e71007e00067400114e454741544956455f494e46494e495459",
            &[Decimal, Decimal, Decimal],
            r#"["NaN","Infinity","-Infinity"]"#,
            r#"["NaN","Infinity","-Infinity"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000002737200146a6176612e6d6174682e426967446563696d616c54c71557f981284f0300024900057363616c654c0006696e7456616c7400164c6a6176612f6d6174682f426967496e74656765723b787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000002737200146a6176612e6d6174682e426967496e74656765728cfc9f1fa93bfb1d030006490008626974436f756e744900096269744c656e67746849001366697273744e6f6e7a65726f427974654e756d49000c6c6f776573745365744269744900067369676e756d5b00096d61676e69747564657400025b427871007e0004fffffffffffffffffffffffefffffffe00000001757200025b42acf317f8060854e00200007870000000030186a078787371007e0002000000007371007e0006fffffffffffffffffffffffefffffffe000000017571007e00090000000d018ee90ff6c373e0ee4e3f0ad27878",
            &[Money, Money],
            r#"["$1,000.00","123456789012345678901234567890"]"#,
            r#"["1000.00","123456789012345678901234567890"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000027372000d6a6176612e74696d652e536572955d84ba1b2248b20c00007870770703000007e80102787371007e0002770703ffffffd5030f78",
            &[Date, Date],
            r#"["2024-01-02","0044-03-15 BC"]"#,
            r#"["2024-01-02","0044-03-15 BC"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000047372000d6a6176612e74696d652e536572955d84ba1b2248b20c00007870770e05000007e80102030405075bca00787371007e0002770805000007e80102fc787371007e0002770905000007e8010203fb787371007e0002770a05000007e801020304fa78",
            &[DateTime, DateTime, DateTime, DateTime],
            r#"["2024-01-02 03:04:05.123456","2024-01-02 03:00:00","2024-01-02 03:04:00","2024-01-02 03:04:05"]"#,
            r#"["2024-01-02 03:04:05.123456","2024-01-02 03:00:00","2024-01-02 03:04:00","2024-01-02 03:04:05"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000017372000d6a6176612e74696d652e536572955d84ba1b2248b20c00007870770f0a000007e8010203040500001b580078",
            &[Instant],
            r#"["2024-01-02 05:04:05.000007+02"]"#,
            r#"["2024-01-02 03:04:05.000007+00:00"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c020000787000000005737200116a6176612e6c616e672e496e746567657212e2a0a4f781873802000149000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000001740001787372000e6a6176612e6c616e672e4c6f6e673b8be490cc8f23df0200014a000576616c75657871007e0003000000000000000173720024696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c00000000000000010200024c000c646563696d616c56616c75657400164c6a6176612f6d6174682f426967446563696d616c3b4c000c7370656369616c56616c75657400334c696f2f646562657a69756d2f646174612f5370656369616c56616c7565446563696d616c245370656369616c56616c75653b7870737200146a6176612e6d6174682e426967446563696d616c54c71557f981284f0300024900057363616c654c0006696e7456616c7400164c6a6176612f6d6174682f426967496e74656765723b7871007e000300000000737200146a6176612e6d6174682e426967496e74656765728cfc9f1fa93bfb1d030006490008626974436f756e744900096269744c656e67746849001366697273744e6f6e7a65726f427974654e756d49000c6c6f776573745365744269744900067369676e756d5b00096d61676e69747564657400025b427871007e0003fffffffffffffffffffffffefffffffe00000001757200025b42acf317f8060854e0020000787000000001017878707371007e000c000000007371007e000ffffffffffffffffffffffffefffffffe000000017571007e001200000001027878",
            &[Integer, Text, Long, Decimal, Money],
            r#"["1","x","1","1","2"]"#,
            r#"["1","x","1","1","2"]"#,
        ),
        (
            "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000047372000d6a6176612e74696d652e536572955d84ba1b2248b20c00007870770805116bd2d20810e8787371007e000277090aee943c910510e800787371007e00027707030059af6b0615787371007e0002770703ffa65095061678",
            &[DateTime, Instant, Date, Date],
            r#"["infinity","-infinity","infinity","-infinity"]"#,
            r#"["infinity","-infinity","infinity","-infinity"]"#,
        ),
    ];

    #[test]
    fn keys_are_written_like_java_object_output_stream() {
        assert_eq!(serialize(None, &[]), "aced000570");
        for (java, classes, values, _) in GOLDEN {
            assert_eq!(serialize(Some(&edge(values)), classes), java, "{values}");
        }
    }

    #[test]
    fn java_keys_are_read_as_postgres_text() {
        assert!(deserialize("aced000570").expect("java data").is_none());
        for (java, classes, _, values) in GOLDEN {
            let (read, read_classes) = deserialize(java).expect("java data").expect("an array");
            assert_eq!(read, edge(values));
            let mut known = classes.iter().zip(&read_classes).filter(|(_, read)| **read != Text);
            assert!(known.all(|(class, read)| class == read), "{values}");
        }
    }

    #[test]
    fn keys_are_shown_as_the_java_objects_to_string() {
        let shown = |class: &Class, text: Option<&str>| super::Shown(text, class).to_string();
        let cases: [(Class, &str, &str); 24] = [
            (Boolean, "t", "true"),
            (Boolean, "f", "false"),
            (Integer, "-7", "-7"),
            (Float, "1", "1.0"),
            (Float, "1e+20", "1.0E20"),
            (Double, "0.0001", "1.0E-4"),
            (Double, "-Infinity", "-Infinity"),
            (Double, "NaN", "NaN"),
            (Decimal, "0.0000001", "0.0000001"),
            (Decimal, "NaN", "NAN"),
            (Decimal, "-Infinity", "NEGATIVE_INFINITY"),
            (Money, "-$1,000.50", "-1000.50"),
            (Bytes, "\\x01ff", "[B@3df"),
            (Date, "2024-01-02", "2024-01-02"),
            (Date, "0044-03-15 BC", "-0043-03-15"),
            (Date, "infinity", "+5877611-06-21"),
            (DateTime, "2024-01-02 03:00:00", "2024-01-02T03:00"),
            (DateTime, "2024-01-02 03:04:05", "2024-01-02T03:04:05"),
            (DateTime, "2024-01-02 03:04:05.12", "2024-01-02T03:04:05.120"),
            (DateTime, "2024-01-02 03:04:00.1234", "2024-01-02T03:04:00.123400"),
            (DateTime, "-infinity", "-292275055-05-16T23:00"),
            (Instant, "2024-01-02 05:04:05.000000007+02", "2024-01-02T03:04:05.000000007Z"),
            (Uuid, "123e4567-e89b-12d3-a456-426614174000", "123e4567-e89b-12d3-a456-426614174000"),
            (Text, "x", "x"),
        ];
        for (class, text, java) in cases {
            assert_eq!(shown(&class, Some(text)), java, "{text}");
        }
        assert_eq!(shown(&Text, None), "<null>");
        assert_eq!(shown(&Date, Some("garbage")), "garbage");
    }

    #[test]
    fn pg_objects_keep_their_type_and_value() {
        let (read, classes) = deserialize("aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000173720005496e662431a5c24e000ff398c40200007872001c6f72672e706f737467726573716c2e7574696c2e50476f626a6563744bf895caac6f64440200024c0004747970657400124c6a6176612f6c616e672f537472696e673b4c000576616c756571007e000478707400046d6f6f647400056861707079").expect("java data").expect("an array");
        assert_eq!(read, edge(r#"["happy"]"#));
        assert_eq!(*classes, [Class::Object("mood".into())]);
        assert_eq!(
            texts(
                "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000173720005496e662431a5c24e000ff398c40200007872001c6f72672e706f737467726573716c2e7574696c2e50476f626a6563744bf895caac6f64440200024c0004747970657400124c6a6176612f6c616e672f537472696e673b4c000576616c756571007e000478707400046d6f6f647400056861707079"
            ),
            edge(r#"["happy"]"#)
        );
    }

    #[test]
    fn objects_java_writes_once_are_referred_back_to() {
        let json = || Class::Object("json".into());
        let cases: [(&str, Vec<Class>, &str); 4] = [
            (
                "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000473720024696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c00000000000000010200024c000c646563696d616c56616c75657400164c6a6176612f6d6174682f426967446563696d616c3b4c000c7370656369616c56616c75657400334c696f2f646562657a69756d2f646174612f5370656369616c56616c7565446563696d616c245370656369616c56616c75653b7870737200146a6176612e6d6174682e426967446563696d616c54c71557f981284f0300024900057363616c654c0006696e7456616c7400164c6a6176612f6d6174682f426967496e74656765723b787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000012737200146a6176612e6d6174682e426967496e74656765728cfc9f1fa93bfb1d030006490008626974436f756e744900096269744c656e67746849001366697273744e6f6e7a65726f427974654e756d49000c6c6f776573745365744269744900067369676e756d5b00096d61676e69747564657400025b427871007e0008fffffffffffffffffffffffefffffffe00000001757200025b42acf317f8060854e0020000787000000001017878707371007e00027371007e0006000000007371007e000afffffffffffffffffffffffefffffffe000000017571007e000d00000001017878707371007e00027371007e0006000000117371007e000afffffffffffffffffffffffefffffffe000000017571007e000d00000001017878707371007e00027371007e0006000000117371007e000afffffffffffffffffffffffefffffffeffffffff7571007e000d0000000101787870",
                vec![Decimal, Decimal, Decimal, Decimal],
                r#"["0.000000000000000001","1","0.00000000000000001","-0.00000000000000001"]"#,
            ),
            (
                "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000673720024696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c00000000000000010200024c000c646563696d616c56616c75657400164c6a6176612f6d6174682f426967446563696d616c3b4c000c7370656369616c56616c75657400334c696f2f646562657a69756d2f646174612f5370656369616c56616c7565446563696d616c245370656369616c56616c75653b7870707e720031696f2e646562657a69756d2e646174612e5370656369616c56616c7565446563696d616c245370656369616c56616c756500000000000000001200007872000e6a6176612e6c616e672e456e756d000000000000000012000078707400034e414e7371007e0002737200146a6176612e6d6174682e426967446563696d616c54c71557f981284f0300024900057363616c654c0006696e7456616c7400164c6a6176612f6d6174682f426967496e74656765723b787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b020000787000000000737200146a6176612e6d6174682e426967496e74656765728cfc9f1fa93bfb1d030006490008626974436f756e744900096269744c656e67746849001366697273744e6f6e7a65726f427974654e756d49000c6c6f776573745365744269744900067369676e756d5b00096d61676e69747564657400025b427871007e000dfffffffffffffffffffffffefffffffe00000001757200025b42acf317f8060854e00200007870000000010178787071007e00057371007e00027371007e000b0000000171007e001178707371007e00027371007e000b000000007371007e000ffffffffffffffffffffffffefffffffe000000017571007e001200000001117878707371007e00027371007e000b000000007371007e000ffffffffffffffffffffffffefffffffe000000017571007e00120000000111787870",
                vec![Decimal, Decimal, Decimal, Decimal, Decimal, Decimal],
                r#"["NaN","1","NaN","0.1","17","17"]"#,
            ),
            (
                "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000067372000d6a6176612e74696d652e536572955d84ba1b2248b20c000078707707030059af6b06157871007e00037371007e0002770805ee943c910510e87871007e00047371007e000277090a116bd2d20810e8007871007e0005",
                vec![Date, Date, DateTime, DateTime, Instant, Instant],
                r#"["infinity","infinity","-infinity","-infinity","infinity","infinity"]"#,
            ),
            (
                "aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c0200007870000000037372001c6f72672e706f737467726573716c2e7574696c2e50476f626a6563744bf895caac6f64440200024c0004747970657400124c6a6176612f6c616e672f537472696e673b4c000576616c756571007e000378707400046a736f6e740001317371007e000271007e0005740001327371007e00027400056a736f6e6274000133",
                vec![json(), json(), Class::Object("jsonb".into())],
                r#"["1","2","3"]"#,
            ),
        ];
        for (java, classes, values) in cases {
            assert_eq!(serialize(Some(&edge(values)), &classes), java, "{values}");
            assert_eq!(texts(java), edge(values), "{values}");
        }
    }

    #[test]
    fn broken_data_is_refused() {
        let cycle = "aced0005737200016100000000000000000200007871007e000078";
        assert!(deserialize(cycle).is_err());
        let array =
            "757200135b4c6a6176612e6c616e672e4f626a6563743b90ce589f1073296c02000078700000000170";
        assert!(deserialize(&format!("aced0005{array}")).is_ok());
        let head = &array[..array.len() - 2];
        let nested = |levels| format!("aced0005{head}{}70", "7571007e000000000001".repeat(levels));
        assert!(matches!(deserialize(&nested(10)), Err(Malformed::Unsupported(_))));
        assert!(matches!(deserialize(&nested(200)), Err(Malformed::Nested)));
        assert!(matches!(deserialize(cycle), Err(Malformed::Nested)));
        assert!(deserialize("aced00").is_err());
        assert!(deserialize("zz").is_err());
        assert!(deserialize("aced0005757200135b4c6a6176612e6c616e672e4f626a6563743b").is_err());
    }
}
