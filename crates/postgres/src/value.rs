use std::fmt::{self, Display, Formatter};
use std::iter::from_fn;

use arrayvec::ArrayVec;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use chrono::NaiveTime;
use md5::{Digest, Md5};
use rivule_core::{
    Blob, Circle, Civil, Ewkb, Form, Geometry, HexText, Iso, IsoDate, JavaBuffer, JavaDate,
    JavaDecimal, JavaFloat, JsonNumber, Line, Point, Reshape, Scaled, Shape, Span, Structure,
    Structured, bits, java_hash, parse_date, parse_time, parse_timestamp, serialize_text,
    skipped_ewkb, unscaled,
};
use serde::ser::{Error as _, SerializeSeq};
use serde::{Serialize, Serializer};
use smallvec::SmallVec;
use uuid::{Builder, Uuid};

use super::array::Array;
use super::config::{BinaryMode, Config, DecimalMode, HstoreMode, IntervalMode};
use super::kind::{Calendar, Clock, Kind, Placeholder, Spatial, Unit, Vector, Width};
use super::literal::{Hstore, HstoreText, JavaMap, Money, Unescaped, elements};
use super::structured::structured;
use super::table::Field;
use super::vector::{Dense, Json, Sparse};

const DAY_NANOS: i64 = 86_400_000_000_000;
const LAST_NANOS: i64 = DAY_NANOS - 1;
const END_OF_DAY: &str = "24:00:00";
const INFINITE_DAYS: [i64; 2] = [2_146_033_979, -2_147_472_691];
const INFINITE_ISO_DATES: [&str; 2] = ["+5877611-06-21Z", "-5877611-06-22Z"];
const INFINITE_MILLIS: [i64; 2] = [9_223_372_036_825_200_000, -9_223_372_036_832_400_000];
const INFINITE_ISO_TIMESTAMPS: [&str; 2] =
    ["+292278994-08-16T23:00:00Z", "-292275055-05-16T23:00:00Z"];
const UNBOUNDED_DAYS: [i64; 2] = [169_560_311, -170_999_002];
const UNBOUNDED_ISO_DATES: [&str; 2] = ["+999999999-12-31Z", "-999999999-01-01Z"];
const UNBOUNDED_MICROS: [i64; 2] = [i64::MAX.wrapping_add(999_999), i64::MIN];
const UNBOUNDED_ISO_TIMESTAMPS: [&str; 2] =
    ["+999999999-12-31T23:59:59.999999999Z", "-999999999-01-01T00:00:00Z"];

#[derive(Debug, Clone, Copy)]
pub struct Setup<'a> {
    pub config: &'a Config,
    pub form: Form,
}

#[derive(Debug, Clone, Copy)]
pub struct Site<'a> {
    pub table: &'a str,
    pub column: &'a str,
    pub setup: Setup<'a>,
}

#[derive(Debug, Clone, Copy)]
pub enum Fault {
    Convert,
    Missing,
    Unexpected,
    Binary,
    Required,
    NoDefault,
    Interval,
}

impl Fault {
    pub fn of(kind: Kind, array: bool, text: &str) -> Self {
        let span = matches!(kind, Kind::Interval | Kind::Structured(Structure::Duration(_)));
        let overflows = |text: &str| Span::parse(text).is_some_and(|span| span.hours().is_none());
        let overflown = match Array::body(text) {
            _ if !span => false,
            Some((body, false)) if array => elements(body, ',').any(|(text, _)| overflows(text)),
            _ if array => false,
            _ => overflows(text),
        };
        let number = text.strip_prefix('-').unwrap_or(text);
        let number =
            !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.');
        let rounded = match kind {
            Kind::Numeric { scale: Some(scale), .. } => {
                number && JavaDecimal::exact(text, scale).is_none()
            }
            _ => false,
        };
        let special = matches!(kind, Kind::Numeric { .. } | Kind::Loose { .. })
            && matches!(text, "NaN" | "Infinity" | "-Infinity");
        match () {
            () if overflown => Self::Interval,
            () if array || rounded || special || kind.throws() => Self::Convert,
            () => Self::Unexpected,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Failed<'a> {
    pub field: &'a Field,
    pub site: Site<'a>,
    pub fault: Fault,
}

impl Display for Failed<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Site { table, column, setup } = self.site;
        match self.fault {
            Fault::Convert | Fault::Missing => write!(
                f,
                "Failed to properly convert data value for '{table}.{column}' of type {}",
                self.field.type_name()
            ),
            Fault::Required => match self.field.schema(None, setup.config) {
                Ok(schema) => write!(
                    f,
                    "Invalid value: null used for required field: \"{column}\", schema type: {}",
                    schema.r#type.name()
                ),
                Err(error) => error.fmt(f),
            },
            Fault::NoDefault => f.write_str(
                "Conversion error: null value for field that is required and has no default value",
            ),
            Fault::Unexpected => write!(
                f,
                "Unexpected value for JDBC type {} and column '{table}.{column}', it is written as null",
                self.field.type_name()
            ),
            Fault::Binary => write!(
                f,
                "Unexpected JDBC BINARY value for field {column} with schema Schema{{STRING}}: class=class java.lang.Object, value=java.lang.Object@{:x}",
                java_hash(table).unwrap_or_default() & i32::MAX
            ),
            Fault::Interval => {
                f.write_str("org.postgresql.util.PSQLException: Conversion of interval failed")
            }
        }
    }
}

impl Serialize for Failed<'_> {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(S::Error::custom(self))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Mismatch {
    schema: i32,
    value: i32,
}

impl Serialize for Mismatch {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(S::Error::custom(format_args!(
            "Decimal value has mismatching scale for given Decimal schema. Schema has scale {}, value has scale {}.",
            self.schema, self.value
        )))
    }
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Value<'a> {
    Failed(Failed<'a>),
    Null,
    Bool(bool),
    Int(i64),
    Real(JavaFloat<f32>),
    Double(JavaFloat<f64>),
    Text(&'a str),
    Unescaped(Unescaped<'a>),
    Blob(Blob),
    Hex(HexText<'a>),
    Decimal { scale: i32, value: Blob },
    Iso(Iso),
    IsoDate(IsoDate),
    JavaDate(JavaDate),
    Span(Span),
    Structured(Structured),
    Point(Point),
    Circle(Circle),
    Line(Line),
    Geometry(Geometry),
    Ewkb(Ewkb<'a>),
    Dense(Dense<'a>),
    Sparse(Sparse<'a>),
    Array(Array<'a>),
    Hstore(Hstore<'a>),
    HstoreText(HstoreText<'a>),
    Money(Money<'a>),
    Padded(Padded<'a>),
    Mismatch(Mismatch),
    Scaled(Scaled),
    JavaDecimal(JavaDecimal<'a>),
    Number(JsonNumber<JavaDecimal<'a>>),
    MoneyNumber(JsonNumber<Money<'a>>),
    JavaMap(JavaMap<'a>),
    Marker([Marker<'a>; 1]),
    Single(Marker<'a>),
    Codes(&'a [u8]),
    Unknown(Unknown<'a>),
}

pub struct Reshaped<'v, 'a, 's> {
    value: &'v Value<'a>,
    reshape: Reshape<'s>,
}

impl Serialize for Reshaped<'_, '_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match (self.value, self.reshape) {
            (Value::Ewkb(ewkb), Reshape::Spatial(steps)) => {
                ewkb.reshaped(steps).serialize(serializer)
            }
            (Value::Geometry(geometry), Reshape::Spatial(steps)) => {
                skipped_ewkb(steps);
                geometry.serialize(serializer)
            }
            (Value::Array(array), reshape) => array.write(serializer, Some(reshape)),
            (Value::Dense(dense), Reshape::Json) => serializer.collect_str(&Json(*dense)),
            (Value::Sparse(sparse), Reshape::Json) => serializer.collect_str(&Json(*sparse)),
            (value, _) => value.serialize(serializer),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Unknown<'a> {
    bytes: &'a [u8],
    escaped: bool,
    limit: usize,
    mode: BinaryMode,
    form: Form,
}

impl<'a> Unknown<'a> {
    pub const fn new(text: &'a str, escaped: bool, setup: Setup<'_>) -> Self {
        let (mode, form) = (setup.config.binary, setup.form);
        Self { bytes: text.as_bytes(), escaped, limit: usize::MAX, mode, form }
    }

    pub fn truncated(self, limit: usize) -> Option<Self> {
        let limit = self.limit.min(limit);
        (self.mode == BinaryMode::Bytes).then_some(Self { limit, ..self })
    }

    fn octets(&self) -> impl Iterator<Item = u8> + '_ {
        let mut bytes = self.bytes.iter().copied();
        let unescaped = from_fn(move || match bytes.next()? {
            b'\\' if self.escaped => bytes.next(),
            byte => Some(byte),
        });
        unescaped.take(self.limit)
    }
}

impl Display for Unknown<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.mode == BinaryMode::Hex {
            return self.octets().try_for_each(|byte| write!(f, "{byte:02x}"));
        }
        let mut chunk = ArrayVec::<u8, 48>::new();
        for byte in self.octets() {
            chunk.push(byte);
            if chunk.is_full() {
                Base64Display::new(&chunk, &STANDARD).fmt(f)?;
                chunk.clear();
            }
        }
        Base64Display::new(&chunk, &STANDARD).fmt(f)
    }
}

impl Serialize for Unknown<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match (self.mode, self.form) {
            (BinaryMode::Bytes, Form::String) => {
                serializer.collect_str(&JavaBuffer(self.octets().count()))
            }
            (BinaryMode::Bytes, Form::Binary | Form::Proto | Form::Java) => {
                let mut seq = serializer.serialize_seq(Some(self.octets().count()))?;
                self.octets().try_for_each(|byte| seq.serialize_element(&byte))?;
                seq.end()
            }
            _ => serialize_text(self, serializer),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Padded<'a> {
    text: &'a str,
    zeros: usize,
}

impl<'a> Padded<'a> {
    fn value(text: &'a str, scale: i32) -> Option<Value<'a>> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let Ok(scale) = usize::try_from(scale) else {
            return JavaDecimal::exact(text, scale).map(|_| Value::Text(whole));
        };
        match scale.checked_sub(fraction.len()) {
            Some(0) => Some(Value::Text(text)),
            Some(zeros) => Some(Value::Padded(Self { text, zeros })),
            None => {
                let kept = whole.len() + if scale == 0 { 0 } else { scale + 1 };
                fraction[scale..]
                    .bytes()
                    .all(|digit| digit == b'0')
                    .then(|| Value::Text(&text[..kept]))
            }
        }
    }
}

impl Display for Padded<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.text)?;
        if !self.text.contains('.') {
            f.write_str(".")?;
        }
        (0..self.zeros).try_for_each(|_| f.write_str("0"))
    }
}

impl Serialize for Padded<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JsonPair<'a>(pub &'a str);

impl Display for JsonPair<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, r#"{{"{0}":"{0}"}}"#, self.0)
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Marker<'a> {
    Text(&'a str),
    Bytes(&'a str, Form),
    Json(&'a str),
    Map(&'a str, Form),
    Uuid(&'a str),
}

impl Serialize for Marker<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match *self {
            Self::Text(text) => serializer.serialize_str(text),
            Self::Bytes(text, form) => {
                Blob { bytes: SmallVec::from_slice(text.as_bytes()), form }.serialize(serializer)
            }
            Self::Json(text) => serialize_text(&JsonPair(text), serializer),
            Self::Map(text, Form::String) => {
                serializer.collect_str(&format_args!("{{{text}={text}}}"))
            }
            Self::Map(text, _) => serializer.collect_map([(text, text)]),
            Self::Uuid(text) => {
                let digest = Md5::digest(text.as_bytes()).into();
                let mut buffer = Uuid::encode_buffer();
                let uuid = Builder::from_md5_bytes(digest).into_uuid();
                serializer.serialize_str(uuid.hyphenated().encode_lower(&mut buffer))
            }
        }
    }
}

impl<'a> Value<'a> {
    pub const fn reshaped<'s>(&self, reshape: Reshape<'s>) -> Reshaped<'_, 'a, 's> {
        Reshaped { value: self, reshape }
    }

    pub fn new(kind: Kind, array: bool, text: &'a str, setup: Setup<'a>) -> Option<Self> {
        if array { Array::value(kind, text, setup) } else { Self::scalar(kind, text, setup) }
    }

    pub fn scalar(kind: Kind, text: &'a str, setup: Setup<'a>) -> Option<Self> {
        Some(match kind {
            Kind::Bool => Self::Bool(text.starts_with('t')),
            Kind::Int(Width::Tiny) => Self::Int(tiny(text)?),
            Kind::Int(_) => Self::Int(text.parse().ok()?),
            Kind::Real => Self::Real(JavaFloat(text.parse().ok()?, setup.form)),
            Kind::Double => Self::double(text, setup.form)?,
            Kind::Numeric { scale, .. } => {
                Self::numeric(text, scale, setup.config.decimal, setup.form)?
            }
            Kind::Loose { scale, padded, .. } => {
                Self::loose(text, (scale, padded), setup.config.decimal, setup.form)?
            }
            Kind::Money => Self::money(text, setup)?,
            Kind::Text(_) | Kind::Unstreamed => Self::Text(text),
            Kind::Unknown => Self::Unknown(Unknown::new(text, false, setup)),
            Kind::RowId => return None,
            Kind::Bytes => match setup.config.binary {
                BinaryMode::Hex => Self::Text(text.strip_prefix("\\x")?),
                BinaryMode::Bytes => {
                    Self::Hex(HexText { text: text.strip_prefix("\\x")?, form: setup.form })
                }
                BinaryMode::Base64 => {
                    Self::Hex(HexText { text: text.strip_prefix("\\x")?, form: Form::TEXT })
                }
            },
            Kind::Bit => Self::Bool(text == "1"),
            Kind::Bits { .. } => Self::Blob(Blob { bytes: bits(text), form: setup.form }),
            Kind::Date(calendar) => Self::date(text, calendar, setup.form)?,
            Kind::Time(clock) => Self::time(time_of_day(text)?, clock, setup.form)?,
            Kind::TimeTz if text.starts_with(END_OF_DAY) => {
                text.trim_start_matches(END_OF_DAY).eq("+00").then_some(Self::Text("24:00:00Z"))?
            }
            Kind::TimeTz => {
                let (time, offset) = parse_time(text)?;
                Self::Iso(Iso { date: None, time: time - offset, width: None })
            }
            Kind::Timestamp(clock) => Self::timestamp(text, clock, setup.form)?,
            Kind::TimestampTz { .. } if text.ends_with("infinity") => Self::Text(text),
            Kind::TimestampTz { width } => {
                let moment = parse_timestamp(text)?;
                Self::Iso(Iso { date: Some(moment.date()), time: moment.time(), width })
            }
            Kind::Interval => {
                let span = Span::parse(text).filter(|span| span.hours().is_some())?;
                match setup.config.interval {
                    IntervalMode::Numeric => Self::Int(span.total_micros()),
                    IntervalMode::String => Self::Span(span),
                }
            }
            Kind::Structured(structure) => {
                let infinite = infinity(text).map(|at| at == 0);
                Self::Structured(structured(structure, text, infinite)?)
            }
            Kind::Hstore => Self::hstore(text, false, setup),
            Kind::Spatial(spatial) => {
                Self::Ewkb(Ewkb::parse(text, spatial == Spatial::Geometry, setup.form)?)
            }
            Kind::Vector(Vector::Double) => Self::Dense(Dense::parse(text, false)?),
            Kind::Vector(Vector::Float) => Self::Dense(Dense::parse(text, true)?),
            Kind::Vector(Vector::Sparse) => Self::Sparse(Sparse::parse(text, setup.form)?),
            _ => Self::geometric(kind, text, setup.form)?,
        })
    }

    pub fn hstore(text: &'a str, nested: bool, setup: Setup<'a>) -> Self {
        let hstore = Hstore::new(text, nested);
        match setup.config.hstore {
            HstoreMode::Json => Self::HstoreText(HstoreText(hstore)),
            HstoreMode::Map if setup.form == Form::String => Self::JavaMap(JavaMap(hstore)),
            HstoreMode::Map if setup.form == Form::Java => Self::Codes(&[]),
            HstoreMode::Map => Self::Hstore(hstore),
        }
    }

    pub fn declared(kind: Kind, array: bool, text: &'a str, setup: Setup<'a>) -> Option<Self> {
        let form = setup.form;
        match (kind, infinity(text)) {
            _ if array => Self::new(kind, array, text, setup),
            (Kind::Date(Calendar::Days), Some(at)) => Some(Self::Int(UNBOUNDED_DAYS[at])),
            (Kind::Date(Calendar::Iso), Some(at)) => Some(Self::Text(UNBOUNDED_ISO_DATES[at])),
            (Kind::Date(Calendar::Connect), Some(at)) => {
                Some(Self::JavaDate(JavaDate::days(UNBOUNDED_DAYS[at], form)))
            }
            (Kind::Timestamp(Clock::Epoch(Unit::Micros)), Some(at)) => {
                Some(Self::Int(UNBOUNDED_MICROS[at]))
            }
            (Kind::Timestamp(Clock::Iso), Some(at)) => {
                Some(Self::Text(UNBOUNDED_ISO_TIMESTAMPS[at]))
            }
            (Kind::Timestamp(_) | Kind::TimestampTz { .. }, Some(_)) => None,
            (Kind::Time(clock), _) if text == END_OF_DAY => Self::time(LAST_NANOS, clock, form),
            (Kind::Bytes, _)
                if text == "\\x"
                    && form == Form::String
                    && setup.config.binary == BinaryMode::Bytes =>
            {
                Some(Self::Blob(Blob { bytes: SmallVec::new(), form }))
            }
            _ => Self::new(kind, array, text, setup),
        }
    }

    pub fn unchanged(kind: Kind, array: bool, setup: Setup<'a>) -> Result<Self, Fault> {
        let text = setup.config.placeholder.as_str();
        Ok(match (kind, array) {
            (_, true) if kind.placeholder() == Placeholder::Text => {
                Self::Marker([Marker::Text(text)])
            }
            (_, true) if kind.placeholder() == Placeholder::Uuid => {
                Self::Marker([Marker::Uuid(text)])
            }
            (Kind::Bytes | Kind::Unknown, false) => match setup.config.binary {
                BinaryMode::Bytes => Self::Single(Marker::Bytes(text, setup.form)),
                BinaryMode::Hex => Self::Text(text),
                BinaryMode::Base64 => return Err(Fault::Binary),
            },
            (Kind::Text(_), false) => Self::Text(text),
            (Kind::RowId, false) => return Err(Fault::Unexpected),
            (Kind::Bytes, true) => Self::Marker([Marker::Bytes(text, setup.form)]),
            (Kind::Int(Width::Int | Width::Long) | Kind::Date(Calendar::Days), true) => {
                Self::Codes(text.as_bytes())
            }
            (Kind::Hstore, false) => match setup.config.hstore {
                HstoreMode::Json => Self::Single(Marker::Json(text)),
                HstoreMode::Map => Self::Single(Marker::Map(text, setup.form)),
            },
            _ => return Err(Fault::Convert),
        })
    }

    fn date(text: &str, calendar: Calendar, form: Form) -> Option<Self> {
        Some(match calendar {
            Calendar::Days => Self::Int(days(text)?),
            Calendar::Connect => Self::JavaDate(JavaDate::days(days(text)?, form)),
            Calendar::Iso => match infinity(text) {
                Some(at) => Self::Text(INFINITE_ISO_DATES[at]),
                None => Self::IsoDate(IsoDate(parse_date(text)?)),
            },
        })
    }

    fn time(nanos: i64, clock: Clock, form: Form) -> Option<Self> {
        Some(match clock {
            Clock::Epoch(Unit::Millis) => Self::Int(nanos / 1_000_000),
            Clock::Epoch(Unit::Micros) => Self::Int(nanos / 1000),
            Clock::Epoch(Unit::Nanos) => Self::Int(nanos),
            Clock::Connect => Self::JavaDate(JavaDate::millis(nanos / 1_000_000, form)),
            Clock::Iso => {
                let nanos = nanos % DAY_NANOS;
                let seconds = u32::try_from(nanos / 1_000_000_000).ok()?;
                let nanos = u32::try_from(nanos % 1_000_000_000).ok()?;
                let time = NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)?;
                Self::Iso(Iso { date: None, time, width: None })
            }
        })
    }

    fn timestamp(text: &str, clock: Clock, form: Form) -> Option<Self> {
        Some(match (clock, infinity(text)) {
            (Clock::Iso, Some(at)) => Self::Text(INFINITE_ISO_TIMESTAMPS[at]),
            (Clock::Iso, None) => {
                let moment = parse_timestamp(text)?;
                Self::Iso(Iso { date: Some(moment.date()), time: moment.time(), width: None })
            }
            (Clock::Connect, _) => {
                Self::JavaDate(JavaDate::millis(epoch(text, Unit::Millis)?, form))
            }
            (Clock::Epoch(unit), _) => Self::Int(epoch(text, unit)?),
        })
    }

    fn double(text: &str, form: Form) -> Option<Self> {
        Some(Self::Double(JavaFloat(text.parse().ok()?, form)))
    }

    fn numeric(text: &'a str, scale: Option<i32>, mode: DecimalMode, form: Form) -> Option<Self> {
        match (mode, scale) {
            (DecimalMode::Double, Some(scale)) => {
                let special = matches!(text, "NaN" | "Infinity" | "-Infinity");
                let fits = special || Padded::value(text, scale).is_some();
                fits.then(|| Self::double(text, form))?
            }
            (DecimalMode::Double, _) => Self::double(text, form),
            (DecimalMode::String, scale) => Some(Self::Text(match (text, scale) {
                ("NaN", _) => "NAN",
                ("Infinity", _) => "POSITIVE_INFINITY",
                ("-Infinity", _) => "NEGATIVE_INFINITY",
                (_, Some(scale)) => return Padded::value(text, scale),
                (_, None) => text,
            })),
            (DecimalMode::Precise, Some(_)) if matches!(text, "NaN" | "Infinity" | "-Infinity") => {
                None
            }
            (DecimalMode::Precise, Some(scale)) if form.is_java() => {
                Padded::value(text, scale)?;
                Some(Self::JavaDecimal(JavaDecimal { text, scale }))
            }
            (DecimalMode::Precise, Some(scale)) if form.is_numeric() => {
                JavaDecimal::exact(text, scale).map(|decimal| Self::Number(JsonNumber(decimal)))
            }
            (DecimalMode::Precise, Some(scale)) => {
                Some(Self::Blob(Blob { bytes: unscaled(text, scale)?, form }))
            }
            (DecimalMode::Precise, None) => {
                let text = match text.split_once('.') {
                    Some(_) => text.trim_end_matches('0').trim_end_matches('.'),
                    None => text,
                };
                let scale = text.split_once('.').map_or(0, |(_, fraction)| fraction.len());
                let scale = i32::try_from(scale).ok()?;
                Some(Self::Decimal { scale, value: Blob { bytes: unscaled(text, scale)?, form } })
            }
        }
    }

    fn loose(text: &'a str, listed: (i32, bool), mode: DecimalMode, form: Form) -> Option<Self> {
        let (schema, padded) = listed;
        let own = text.split_once('.').map_or(0, |(_, fraction)| fraction.len());
        let own = i32::try_from(own).ok()?;
        let scale = if padded { own.max(schema) } else { own };
        match mode {
            DecimalMode::Double => return Self::double(text, form),
            DecimalMode::String if JavaDecimal::exact(text, scale).is_none() => {
                return Self::numeric(text, None, mode, form);
            }
            DecimalMode::String => return Padded::value(text, scale),
            DecimalMode::Precise => {}
        }
        let decimal = JavaDecimal::exact(text, scale)?;
        Some(match () {
            () if form.is_java() => Self::JavaDecimal(decimal),
            () if form.is_numeric() => Self::Number(JsonNumber(decimal)),
            () if scale == schema => Self::Blob(Blob { bytes: unscaled(text, scale)?, form }),
            () if form == Form::Proto => {
                Self::Scaled(Scaled { value: Blob { bytes: unscaled(text, scale)?, form }, scale })
            }
            () => Self::Mismatch(Mismatch { schema, value: scale }),
        })
    }

    fn money(text: &'a str, setup: Setup<'_>) -> Option<Self> {
        let scale = setup.config.money_scale();
        let money = Money { text, scale: None };
        match setup.config.decimal {
            DecimalMode::Precise if setup.form.is_numeric() => {
                let money = Money { scale: Some(scale), ..money };
                money.amount()?;
                Some(Self::MoneyNumber(JsonNumber(money)))
            }
            DecimalMode::Precise if !setup.form.is_java() => {
                let amount = Money { scale: Some(scale), ..money }.amount()?;
                let bytes = unscaled(&amount, scale)?;
                Some(Self::Blob(Blob { bytes, form: setup.form }))
            }
            DecimalMode::Double => Self::double(&money.amount()?, setup.form),
            DecimalMode::Precise => Some(Self::Money(Money { scale: Some(scale), ..money })),
            DecimalMode::String => Some(Self::Money(money)),
        }
    }

    fn geometric(kind: Kind, text: &str, form: Form) -> Option<Self> {
        let numbers = text
            .split(|c: char| "()[]{}<>,".contains(c))
            .filter(|part| !part.is_empty())
            .map(|part| part.parse().ok())
            .collect::<Option<SmallVec<[f64; 32]>>>()?;
        let mut points = numbers
            .as_chunks()
            .0
            .iter()
            .map(|&[x, y]| (x, y))
            .collect::<SmallVec<[(f64, f64); 17]>>();
        Some(match (kind, numbers.as_slice()) {
            (Kind::Point, &[x, y]) => Self::Point(Point::new(x, y, form)),
            (Kind::Circle, &[x, y, radius]) => Self::Circle(Circle {
                center: Point::new(x, y, form),
                radius: JavaFloat(radius, form),
            }),
            (Kind::Line, &[a, b, c]) => {
                let [a, b, c] = [a, b, c].map(|part| JavaFloat(part, form));
                Self::Line(Line { a, b, c })
            }
            (Kind::Box, &[x1, y1, x2, y2]) => {
                let ring = [(x1, y1), (x1, y2), (x2, y2), (x2, y1), (x1, y1)];
                Self::Geometry(Geometry::new("box", None, Shape::Polygon, &ring, form))
            }
            (Kind::Segment, _) => {
                Self::Geometry(Geometry::new("lseg", None, Shape::LineString, &points, form))
            }
            (Kind::Path, _) => {
                let closed = Some(text.starts_with('('));
                Self::Geometry(Geometry::new("path", closed, Shape::LineString, &points, form))
            }
            (Kind::Polygon, _) => {
                points.extend(points.first().copied().filter(|first| points.last() != Some(first)));
                Self::Geometry(Geometry::new("polygon", None, Shape::Polygon, &points, form))
            }
            _ => return None,
        })
    }
}

fn tiny(text: &str) -> Option<i64> {
    let wide = match text {
        "t" => 1,
        "f" => 0,
        _ => text
            .parse::<i64>()
            .ok()
            .or_else(|| text.parse::<f64>().ok().map(|number| i64::from(number as i32)))?,
    };
    Some(i64::from(wide as i8))
}

fn infinity(text: &str) -> Option<usize> {
    ["infinity", "-infinity"].iter().position(|infinite| *infinite == text)
}

fn days(text: &str) -> Option<i64> {
    match infinity(text) {
        Some(at) => Some(INFINITE_DAYS[at]),
        None => parse_date(text).map(Civil::epoch_days),
    }
}

fn time_of_day(text: &str) -> Option<i64> {
    if text == END_OF_DAY {
        return Some(DAY_NANOS);
    }
    let (time, _) = parse_time(text)?;
    time.signed_duration_since(NaiveTime::MIN).num_nanoseconds()
}

fn epoch(text: &str, unit: Unit) -> Option<i64> {
    match (infinity(text), unit) {
        (Some(at), Unit::Millis) => Some(INFINITE_MILLIS[at]),
        (Some(at), _) => Some([i64::MAX, i64::MIN][at]),
        (None, Unit::Millis) => parse_timestamp(text)?.epoch_millis(),
        (None, Unit::Micros) => Some(parse_timestamp(text)?.epoch_micros()),
        (None, Unit::Nanos) => parse_timestamp(text)?.epoch_nanos(),
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Blob, Decimals, Form, JavaDate, JsonOptions};
    use serde_json::{Value as Json, json, to_value};
    use tokio_postgres::types::Type;

    use super::super::config::{TimeMode, sample};
    use super::super::kind::Width;
    use super::{Fault, Kind, Setup, Value};

    #[test]
    fn tiny_ints_wrap_like_byte_value_and_row_ids_are_unexpected() {
        let config = sample("");
        let setup = Setup { config: &config, form: Form::TEXT };
        let tiny = |text| {
            Value::scalar(Kind::Int(Width::Tiny), text, setup)
                .and_then(|value| to_value(value).ok())
        };
        for (text, expected) in
            [("7", 7), ("300", 44), ("-129", 127), ("t", 1), ("f", 0), ("1.9", 1), ("1e10", -1)]
        {
            assert_eq!(tiny(text), Some(json!(expected)), "{text}");
        }
        assert_eq!(tiny("x"), None);
        assert!(matches!(Fault::of(Kind::Int(Width::Tiny), false, "x"), Fault::Convert));
        assert!(Value::scalar(Kind::RowId, "\\x01", setup).is_none());
        assert!(matches!(Fault::of(Kind::RowId, false, "a"), Fault::Unexpected));
        assert!(matches!(Value::unchanged(Kind::RowId, false, setup), Err(Fault::Unexpected)));
        let (kind, text) = Kind::RowId.zero();
        let zero = Value::declared(kind, false, text, setup).and_then(|value| to_value(value).ok());
        assert_eq!(zero, Some(json!("")));
    }

    #[test]
    fn string_decimals_take_the_column_scale_like_set_scale() {
        let config = sample("debezium.source.decimal.handling.mode=string");
        let setup = Setup { config: &config, form: Form::TEXT };
        let text =
            |kind, text| Value::scalar(kind, text, setup).and_then(|value| to_value(value).ok());
        let fixed = Kind::Numeric { precision: 7, scale: Some(2) };
        for (number, expected) in [
            ("1.5", "1.50"),
            ("1.50", "1.50"),
            ("-12", "-12.00"),
            ("1.500", "1.50"),
            ("NaN", "NAN"),
        ] {
            assert_eq!(text(fixed, number), Some(json!(expected)), "{number}");
        }
        assert_eq!(text(fixed, "1.555"), None);
        let whole = Kind::Numeric { precision: 3, scale: Some(0) };
        assert_eq!(text(whole, "7.00"), Some(json!("7")));
        let variable = Kind::Numeric { precision: 0, scale: None };
        assert_eq!(text(variable, "1.50"), Some(json!("1.50")));
        let negative = Kind::Numeric { precision: 5, scale: Some(-2) };
        for (number, expected) in
            [("12300", "12300"), ("-12300", "-12300"), ("1200.00", "1200"), ("0", "0")]
        {
            assert_eq!(text(negative, number), Some(json!(expected)), "{number}");
        }
        assert_eq!(text(negative, "12345"), None);
        assert_eq!(text(negative, "1200.5"), None);
        assert!(matches!(Fault::of(negative, false, "12345"), Fault::Convert));
        assert!(matches!(Fault::of(fixed, false, "1.555"), Fault::Convert));
        assert!(matches!(Fault::of(negative, false, "NaN"), Fault::Convert));
    }

    #[test]
    fn numeric_json_writes_precise_decimals_as_big_decimal_numbers() {
        let config = sample("debezium.source.money.fraction.digits=2");
        let numeric = JsonOptions { decimals: Decimals::Numeric, replaces_null: true };
        let setup = Setup { config: &config, form: Form::Text(numeric) };
        let written = |kind, text| {
            let value = Value::scalar(kind, text, setup)?;
            serde_json::to_string(&value).ok()
        };
        let fixed = Kind::Numeric { precision: 9, scale: Some(7) };
        for (number, expected) in
            [("12.3", "12.3000000"), ("0.0000001", "1E-7"), ("-7", "-7.0000000"), ("0", "0E-7")]
        {
            assert_eq!(written(fixed, number).as_deref(), Some(expected), "{number}");
        }
        assert_eq!(written(fixed, "NaN"), None);
        assert_eq!(written(fixed, "1.000000001"), None);
        let variable = Kind::Numeric { precision: 0, scale: None };
        assert_eq!(written(variable, "1.5").as_deref(), Some(r#"{"scale":1,"value":"Dw=="}"#));
        assert_eq!(written(Kind::Money, "-$1,234.5").as_deref(), Some("-1234.50"));
        let base64 = Setup { form: Form::TEXT, ..setup };
        let blob = Value::scalar(fixed, "12.3", base64).and_then(|value| to_value(value).ok());
        assert_eq!(blob, Some(json!("B1TUwA==")));
        let negative = Kind::Numeric { precision: 5, scale: Some(-2) };
        assert_eq!(written(negative, "12300").as_deref(), Some("1.23E+4"));
        assert_eq!(written(negative, "0").as_deref(), Some("0E+2"));
        assert_eq!(written(negative, "12345"), None);
        let blob = Value::scalar(negative, "12300", base64).and_then(|value| to_value(value).ok());
        assert_eq!(blob, Some(json!("ew==")));
        let java = Setup { form: Form::Java, ..setup };
        let java = Value::scalar(negative, "-12300", java).and_then(|value| to_value(value).ok());
        assert_eq!(java, Some(json!("-1.23E+4")));
        let java = Setup { form: Form::Java, ..setup };
        assert!(Value::scalar(negative, "12345", java).is_none());
    }

    #[test]
    fn listed_numerics_keep_the_value_scale_like_with_scale_adjusted_if_needed() {
        let written = |options: &str, kind, text, form| {
            let config = sample(options);
            let value = Value::scalar(kind, text, Setup { config: &config, form })?;
            Some(serde_json::to_string(&value).map_err(|error| error.to_string()))
        };
        let numeric = Form::Text(JsonOptions { decimals: Decimals::Numeric, replaces_null: true });
        let unscaled = Kind::Loose { precision: 7, scale: 0, padded: true };
        let variable = Kind::Loose { precision: 131_089, scale: 2, padded: true };
        let jdbc = Kind::Loose { precision: 9, scale: 2, padded: false };
        let precise = "";
        for (kind, text, number, java) in [
            (unscaled, "12.345", "12.345", r#""12.345""#),
            (unscaled, "7.000", "7.000", r#""7.000""#),
            (variable, "3.5", "3.50", r#""3.50""#),
            (variable, "1.2345", "1.2345", r#""1.2345""#),
            (jdbc, "3.5", "3.5", r#""3.5""#),
            (unscaled, "0.0000001", "1E-7", r#""1E-7""#),
        ] {
            assert_eq!(written(precise, kind, text, numeric), Some(Ok(number.into())), "{text}");
            assert_eq!(written(precise, kind, text, Form::String), Some(Ok(java.into())), "{text}");
        }
        let mismatch = "Decimal value has mismatching scale for given Decimal schema. Schema has scale 0, value has scale 3.";
        assert_eq!(written(precise, unscaled, "12.345", Form::TEXT), Some(Err(mismatch.into())));
        assert_eq!(written(precise, unscaled, "12.345", Form::Binary), Some(Err(mismatch.into())));
        assert_eq!(written(precise, unscaled, "1.50", Form::Proto), Some(Ok("[[0,150],2]".into())));
        assert_eq!(written(precise, unscaled, "12", Form::Proto), Some(Ok("[12]".into())));
        assert_eq!(written(precise, unscaled, "12", Form::TEXT), Some(Ok(r#""DA==""#.into())));
        assert_eq!(written(precise, variable, "3.5", Form::TEXT), Some(Ok(r#""AV4=""#.into())));
        assert_eq!(written(precise, unscaled, "NaN", Form::String), None);
        assert!(matches!(Fault::of(unscaled, false, "NaN"), Fault::Convert));
        let string = "debezium.source.decimal.handling.mode=string";
        assert_eq!(written(string, variable, "3.5", Form::TEXT), Some(Ok(r#""3.50""#.into())));
        assert_eq!(written(string, unscaled, "7.000", Form::TEXT), Some(Ok(r#""7.000""#.into())));
        assert_eq!(written(string, unscaled, "NaN", Form::TEXT), Some(Ok(r#""NAN""#.into())));
        let double = "debezium.source.decimal.handling.mode=double";
        assert_eq!(written(double, variable, "1.2345", Form::TEXT), Some(Ok("1.2345".into())));
        let fixed = Kind::Numeric { precision: 5, scale: Some(2) };
        assert_eq!(written(precise, fixed, "NaN", Form::String), None);
        assert_eq!(written(precise, fixed, "NaN", Form::Java), None);
        assert!(matches!(Fault::of(fixed, false, "NaN"), Fault::Convert));
    }

    #[test]
    fn negative_money_fraction_digits_round_half_up_like_set_scale() {
        let config = sample("debezium.source.money.fraction.digits=-1");
        let numeric = Form::Text(JsonOptions { decimals: Decimals::Numeric, replaces_null: true });
        let written = |text, form| {
            let value = Value::scalar(Kind::Money, text, Setup { config: &config, form })?;
            serde_json::to_string(&value).ok()
        };
        assert_eq!(written("$1,234.56", numeric).as_deref(), Some("1.23E+3"));
        assert_eq!(written("-$1,235.00", Form::String).as_deref(), Some(r#""-1.24E+3""#));
        assert_eq!(written("$5.00", Form::TEXT).as_deref(), Some(r#""AQ==""#));
        assert_eq!(written("$0.50", Form::TEXT).as_deref(), Some(r#""AA==""#));
    }

    #[test]
    fn the_largest_money_fraction_digits_write_a_huge_decimal_like_java() {
        let config = sample("debezium.source.money.fraction.digits=32767");
        let numeric = Form::Text(JsonOptions { decimals: Decimals::Numeric, replaces_null: true });
        let written = |text, form| {
            let value = Value::scalar(Kind::Money, text, Setup { config: &config, form })?;
            serde_json::to_string(&value).ok()
        };
        let base64 = written("$1,234.56", Form::TEXT).unwrap_or_default();
        assert_eq!(base64.len(), 18146);
        assert!(base64.starts_with(r#""Ds0rsfJIkXfkD07NtkH40h8i4bJji/"#), "{}", &base64[..40]);
        assert!(base64.ends_with(r#"AAAAAAAAAA""#));
        let negative = written("-$0.50", Form::TEXT).unwrap_or_default();
        assert!(negative.starts_with(r#""/nci4okNk8EjrTGPGdO8Q+1glJfn4I"#), "{}", &negative[..40]);
        assert!(negative.ends_with(r#"AAAAAAAAA=""#));
        let bytes =
            Value::scalar(Kind::Money, "$1,234.56", Setup { config: &config, form: Form::Binary });
        assert!(
            matches!(bytes, Some(Value::Blob(Blob { ref bytes, .. })) if bytes.len() == 13_608)
        );
        let number = written("$1,234.56", numeric).unwrap_or_default();
        assert_eq!((number.len(), &number[..12]), (32_772, "1234.5600000"));
        assert_eq!(written("$0.00", numeric).as_deref(), Some("0E-32767"));
        let text = written("$1,234.56", Form::String).unwrap_or_default();
        assert_eq!((text.len(), &text[..12]), (32_774, r#""1234.560000"#));
    }

    #[test]
    fn not_finite_floats_print_java_text_like_json_converter() {
        let config = sample("debezium.source.decimal.handling.mode=double");
        let written = |kind, text, form| {
            let value = Value::scalar(kind, text, Setup { config: &config, form })?;
            serde_json::to_string(&value).ok()
        };
        let text = |kind, text| written(kind, text, Form::TEXT);
        assert_eq!(text(Kind::Real, "NaN").as_deref(), Some(r#""NaN""#));
        assert_eq!(text(Kind::Real, "-Infinity").as_deref(), Some(r#""-Infinity""#));
        assert_eq!(text(Kind::Double, "Infinity").as_deref(), Some(r#""Infinity""#));
        assert_eq!(text(Kind::Double, "1.5").as_deref(), Some("1.5"));
        let numeric = Kind::Numeric { precision: 0, scale: None };
        assert_eq!(text(numeric, "NaN").as_deref(), Some(r#""NaN""#));
        let negative = Kind::Numeric { precision: 5, scale: Some(-2) };
        assert_eq!(text(negative, "12300").as_deref(), Some("12300.0"));
        assert_eq!(text(negative, "NaN").as_deref(), Some(r#""NaN""#));
        assert_eq!(text(negative, "12345"), None);
        let fixed = Kind::Numeric { precision: 5, scale: Some(1) };
        assert_eq!(text(fixed, "1.50").as_deref(), Some("1.5"));
        assert_eq!(text(fixed, "1.25"), None);
        assert_eq!(written(Kind::Double, "NaN", Form::Binary).as_deref(), Some("null"));
        let point = text(Kind::Point, "(NaN,-Infinity)").unwrap_or_default();
        assert!(point.starts_with(r#"{"x":"NaN","y":"-Infinity","wkb":"#), "{point}");
        let circle = text(Kind::Circle, "<(1,2),Infinity>").unwrap_or_default();
        assert!(circle.ends_with(r#""radius":"Infinity"}"#), "{circle}");
        let line = text(Kind::Line, "{NaN,1,-Infinity}");
        assert_eq!(line.as_deref(), Some(r#"{"a":"NaN","b":1.0,"c":"-Infinity"}"#));
    }

    fn converted(mode: &str, oid: u32, modifier: i32, text: &str, form: Form) -> Option<Json> {
        let config = sample(&format!("debezium.source.time.precision.mode={mode}"));
        let kind = Kind::resolve(oid, "", 0, modifier, config.time)?;
        let value = Value::new(kind, false, text, Setup { config: &config, form })?;
        to_value(value).ok()
    }

    fn named(mode: TimeMode, oid: u32, modifier: i32) -> Option<String> {
        let config = sample("");
        let schema = Kind::resolve(oid, "", 0, modifier, mode)?.schema(None, &config);
        schema.name.map(Into::into)
    }

    #[test]
    fn only_int_and_bigint_arrays_get_the_toast_code_list() {
        let config = sample("");
        let setup = Setup { config: &config, form: Form::TEXT };
        let unchanged = |oid: u32| {
            let kind = Kind::resolve(oid, "", 0, -1, config.time).expect("a kind");
            Value::unchanged(kind, true, setup).ok().map(|value| to_value(value).expect("json"))
        };
        let codes = json!([
            95, 95, 100, 101, 98, 101, 122, 105, 117, 109, 95, 117, 110, 97, 118, 97, 105, 108, 97,
            98, 108, 101, 95, 118, 97, 108, 117, 101
        ]);
        assert_eq!(unchanged(Type::INT8.oid()).as_ref(), Some(&codes));
        assert_eq!(unchanged(Type::INT4.oid()).as_ref(), Some(&codes));
        assert_eq!(unchanged(Type::OID.oid()), None);
    }

    #[test]
    fn modes_pick_the_logical_types_of_java() {
        let (date, time, stamp) = (Type::DATE.oid(), Type::TIME.oid(), Type::TIMESTAMP.oid());
        for (mode, oid, modifier, name) in [
            (TimeMode::Adaptive, time, 3, "io.debezium.time.Time"),
            (TimeMode::AdaptiveTimeMicroseconds, time, 3, "io.debezium.time.MicroTime"),
            (TimeMode::AdaptiveTimeMicroseconds, stamp, 3, "io.debezium.time.Timestamp"),
            (TimeMode::Microseconds, stamp, 0, "io.debezium.time.MicroTimestamp"),
            (TimeMode::Nanoseconds, time, -1, "io.debezium.time.NanoTime"),
            (TimeMode::Nanoseconds, date, -1, "io.debezium.time.Date"),
            (TimeMode::Isostring, date, -1, "io.debezium.time.IsoDate"),
            (TimeMode::Isostring, time, 2, "io.debezium.time.IsoTime"),
            (TimeMode::Isostring, stamp, 2, "io.debezium.time.IsoTimestamp"),
            (TimeMode::Connect, date, -1, "org.apache.kafka.connect.data.Date"),
            (TimeMode::Connect, time, -1, "org.apache.kafka.connect.data.Time"),
            (TimeMode::Connect, stamp, -1, "org.apache.kafka.connect.data.Timestamp"),
        ] {
            assert_eq!(named(mode, oid, modifier).as_deref(), Some(name), "{mode:?} {oid}");
        }
    }

    #[test]
    fn values_follow_the_mode() {
        let (date, time, stamp) = (Type::DATE.oid(), Type::TIME.oid(), Type::TIMESTAMP.oid());
        for (mode, oid, text, expected) in [
            ("isostring", date, "2020-01-02", json!("2020-01-02Z")),
            ("isostring", date, "0044-03-15 BC", json!("-0043-03-15Z")),
            ("isostring", date, "infinity", json!("+5877611-06-21Z")),
            ("isostring", time, "12:34:56.789000", json!("12:34:56.789Z")),
            ("isostring", time, "24:00:00", json!("00:00:00Z")),
            ("isostring", stamp, "2020-01-02 03:04:05", json!("2020-01-02T03:04:05Z")),
            ("isostring", stamp, "-infinity", json!("-292275055-05-16T23:00:00Z")),
            ("connect", date, "1970-01-02", json!(1)),
            ("connect", time, "24:00:00", json!(86_400_000)),
            ("connect", stamp, "1970-01-01 00:00:01.999999", json!(1999)),
            ("connect", stamp, "infinity", json!(9_223_372_036_825_200_000_i64)),
            ("nanoseconds", time, "00:00:01.5", json!(1_500_000_000)),
            ("nanoseconds", stamp, "1970-01-01 00:00:00.000001", json!(1000)),
            ("nanoseconds", stamp, "infinity", json!(i64::MAX)),
            ("microseconds", stamp, "1970-01-01 00:00:00.001", json!(1000)),
        ] {
            assert_eq!(converted(mode, oid, -1, text, Form::TEXT), Some(expected), "{mode} {text}");
        }
    }

    #[test]
    fn defaults_follow_the_jdbc_driver() {
        let config = sample("debezium.source.time.precision.mode=isostring");
        let setup = Setup { config: &config, form: Form::TEXT };
        let declared = |oid: u32, mode: TimeMode, text| {
            let kind = Kind::resolve(oid, "", 0, -1, mode)?;
            to_value(Value::declared(kind, false, text, setup)?).ok()
        };
        let (date, time, stamp) = (Type::DATE.oid(), Type::TIME.oid(), Type::TIMESTAMP.oid());
        for (oid, mode, text, expected) in [
            (date, TimeMode::Adaptive, "infinity", Some(json!(169_560_311))),
            (date, TimeMode::Isostring, "-infinity", Some(json!("-999999999-01-01Z"))),
            (time, TimeMode::Nanoseconds, "24:00:00", Some(json!(86_399_999_999_999_i64))),
            (time, TimeMode::Isostring, "24:00:00", Some(json!("23:59:59.999999999Z"))),
            (
                stamp,
                TimeMode::Microseconds,
                "infinity",
                Some(json!(-9_223_372_036_853_775_810_i64)),
            ),
            (stamp, TimeMode::Connect, "infinity", None),
            (Type::TIMESTAMPTZ.oid(), TimeMode::Adaptive, "infinity", None),
        ] {
            assert_eq!(declared(oid, mode, text), expected, "{mode:?} {text}");
        }
    }

    #[test]
    fn structured_mode_writes_debezium_structs_and_ignores_the_interval_mode() {
        let (zoned, interval) = (Type::TIMETZ.oid(), Type::INTERVAL.oid());
        for (oid, modifier, name) in [
            (Type::DATE.oid(), -1, "io.debezium.time.StructuredDate"),
            (Type::TIME.oid(), 3, "io.debezium.time.StructuredTime"),
            (Type::TIMESTAMP.oid(), -1, "io.debezium.time.StructuredTimestamp"),
            (zoned, -1, "io.debezium.time.StructuredZonedTime"),
            (Type::TIMESTAMPTZ.oid(), 0, "io.debezium.time.StructuredZonedTimestamp"),
            (interval, -1, "io.debezium.time.StructuredDuration"),
        ] {
            assert_eq!(named(TimeMode::Structured, oid, modifier).as_deref(), Some(name));
        }
        let mode = "structured\ndebezium.source.interval.handling.mode=string";
        let precision = |modifier| {
            converted(mode, interval, modifier, "1 day", Form::TEXT)
                .and_then(|value| value["precision"].as_i64())
        };
        assert_eq!(precision(-1), Some(6));
        assert_eq!(precision(0x7fff_0003), Some(3));
        assert_eq!(precision(0x0400_ffff), Some(65535));
        let hours = |text| converted("structured", interval, -1, text, Form::TEXT);
        assert_eq!(
            hours("-2147483648:00:00").map(|value| value["hours"].as_i64()),
            Some(Some(i64::from(i32::MIN)))
        );
        assert_eq!(hours("2147483648:00:00"), None);
        let text = converted("structured", zoned, 2, "01:02:03.45+05:30", Form::String);
        let expected = json!({"hour": 1, "minute": 2, "second": 3, "nanos": 450_000_000,
            "offsetSeconds": 19800, "precision": 2});
        assert_eq!(text, Some(expected));
        assert_eq!(converted("structured", Type::TIME.oid(), -1, "24:00:00", Form::TEXT), None);
    }

    #[test]
    fn years_past_chrono_convert_as_in_java() {
        let (date, stamp, zoned) =
            (Type::DATE.oid(), Type::TIMESTAMP.oid(), Type::TIMESTAMPTZ.oid());
        let last = "294276-12-31 23:59:59.999999";
        for (mode, oid, text, expected) in [
            ("isostring", date, "5874897-12-31", json!("+5874897-12-31Z")),
            ("adaptive", date, "5874897-12-31", json!(2_145_042_905)),
            ("connect", date, "262144-03-01", json!(95_026_662)),
            ("isostring", stamp, last, json!("+294276-12-31T23:59:59.999999Z")),
            (
                "isostring",
                zoned,
                "294276-12-31 23:59:59.999999+00",
                json!("+294276-12-31T23:59:59.999999Z"),
            ),
            ("connect", stamp, "294276-12-31 23:59:59.999", json!(9_224_318_015_999_999_i64)),
            ("microseconds", stamp, last, json!(-9_223_372_036_853_775_810_i64)),
            (
                "structured",
                date,
                "300000-02-29",
                json!({"year": 300_000, "month": 2, "day": 29, "specialValue": null}),
            ),
        ] {
            assert_eq!(converted(mode, oid, 6, text, Form::TEXT), Some(expected), "{mode} {text}");
        }
        assert_eq!(converted("nanoseconds", stamp, -1, last, Form::TEXT), None);
        assert_eq!(
            converted("isostring", date, -1, "300001-02-29", Form::TEXT),
            Some(json!("+300001-02-28Z"))
        );
    }

    #[test]
    fn zoned_timestamps_from_any_session_zone_convert_to_utc() {
        let zoned = Type::TIMESTAMPTZ.oid();
        for (mode, text, expected) in [
            ("isostring", "2024-01-01 05:30:00+05:30", json!("2024-01-01T00:00:00.000000Z")),
            ("isostring", "1900-01-01 05:53:28.5+05:53:28", json!("1900-01-01T00:00:00.500000Z")),
            ("isostring", "2023-12-31 21:00:00-03", json!("2024-01-01T00:00:00.000000Z")),
            ("isostring", "0044-03-15 05:53:28+05:53:28 BC", json!("-0043-03-15T00:00:00.000000Z")),
            (
                "isostring",
                "294277-01-01 05:29:59.999999+05:30",
                json!("+294276-12-31T23:59:59.999999Z"),
            ),
            (
                "structured",
                "2024-01-01 05:30:00+05:30",
                json!({"year": 2024, "month": 1, "day": 1, "hour": 0, "minute": 0, "second": 0,
                    "nanos": 0, "offsetSeconds": 0, "zoneId": "Z", "precision": 6,
                    "specialValue": null}),
            ),
        ] {
            assert_eq!(converted(mode, zoned, -1, text, Form::TEXT), Some(expected), "{text}");
        }
        let config = sample("");
        let kind = Kind::resolve(zoned, "", 0, -1, config.time).expect("a kind");
        let array = Value::new(
            kind,
            true,
            r#"{"2024-01-01 05:30:00+05:30",NULL}"#,
            Setup { config: &config, form: Form::TEXT },
        );
        assert_eq!(
            array.and_then(|value| to_value(value).ok()),
            Some(json!(["2024-01-01T00:00:00.000000Z", null]))
        );
    }

    #[test]
    fn nanoseconds_outside_the_long_range_fail() {
        let stamp = Type::TIMESTAMP.oid();
        assert_eq!(converted("nanoseconds", stamp, -1, "1677-09-21 00:12:44", Form::TEXT), None);
        assert_eq!(converted("nanoseconds", stamp, -1, "2262-04-12 00:00:00", Form::TEXT), None);
    }

    #[test]
    fn a_missing_required_bytea_is_a_byte_array_like_javas_fallback() {
        let config = sample("");
        let (kind, text) = Kind::Bytes.zero();
        let zero = |form| {
            Value::declared(kind, false, text, Setup { config: &config, form })
                .and_then(|value| to_value(value).ok())
        };
        assert_eq!(zero(Form::String), Some(json!([])));
        assert_eq!(zero(Form::TEXT), Some(json!("")));
        let value = Value::new(kind, false, text, Setup { config: &config, form: Form::String });
        let buffer = value.and_then(|value| to_value(value).ok());
        assert_eq!(buffer, Some(json!("java.nio.HeapByteBuffer[pos=0 lim=0 cap=0]")));
    }

    #[test]
    fn connect_values_print_as_java_dates_in_simple_strings() {
        let date = Type::DATE.oid();
        let text = converted("connect", date, -1, "1582-10-14", Form::String);
        let java = JavaDate::millis(-12_219_379_200_000, Form::String).to_string();
        assert_eq!(text, Some(json!(java)));
        let java = converted("connect", date, -1, "1582-10-14", Form::Java);
        assert_eq!(java, Some(json!(-141_428)));
    }
}
