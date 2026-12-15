use std::io::Write;

use rivule_core::{
    Blob, Circle, Geometry, HexText, Iso, Line, Point, Shape, Span, bits, parse_date, parse_time,
    parse_timestamp, unscaled,
};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use serde_json::{Value as Json, json};
use smallvec::SmallVec;

use super::config::{BinaryMode, Config, DecimalMode, HstoreMode, IntervalMode};
use super::kind::Kind;
use super::literal::{Hstore, HstoreText, Money, Unescaped, elements};

const DAY_MICROS: i64 = 86_400_000_000;
const END_OF_DAY: &str = "24:00:00";

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Value<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Real(f32),
    Double(f64),
    Text(&'a str),
    Unescaped(Unescaped<'a>),
    Raw(&'a RawValue),
    Blob(Blob),
    Hex(HexText<'a>),
    Decimal { scale: usize, value: Blob },
    Iso(Iso),
    Span(Span),
    Point(Point),
    Circle(Circle),
    Line(Line),
    Geometry(Geometry),
    Array(Array<'a>),
    Hstore(Hstore<'a>),
    HstoreText(HstoreText<'a>),
    Money(Money<'a>),
}

impl<'a> Value<'a> {
    pub fn new(kind: Kind, array: bool, text: &'a str, config: &'a Config) -> Option<Self> {
        if array {
            Array::new(kind, text, config).map(Self::Array)
        } else {
            Self::scalar(kind, text, config)
        }
    }

    pub fn scalar(kind: Kind, text: &'a str, config: &'a Config) -> Option<Self> {
        Some(match kind {
            Kind::Bool => Self::Bool(text.starts_with('t')),
            Kind::Int => Self::Int(text.parse().ok()?),
            Kind::Real => match text.parse::<f32>().ok()? {
                value if value.is_finite() => Self::Real(value),
                _ => Self::Text(text),
            },
            Kind::Double => Self::double(text)?,
            Kind::Numeric { scale } => Self::numeric(text, scale, config.decimal)?,
            Kind::Money => Self::money(text, config)?,
            Kind::Text | Kind::Unstreamed => Self::Text(text),
            Kind::Bytes => match config.binary {
                BinaryMode::Hex => Self::Text(text.strip_prefix("\\x")?),
                BinaryMode::Bytes | BinaryMode::Base64 => {
                    Self::Hex(HexText(text.strip_prefix("\\x")?))
                }
            },
            Kind::Bit => Self::Bool(text == "1"),
            Kind::Bits => Self::Blob(bits(text)),
            Kind::Date => Self::Int(days(text)?),
            Kind::Time { millis } => Self::Int(time_of_day(text)? / if millis { 1000 } else { 1 }),
            Kind::TimeTz if text.starts_with(END_OF_DAY) => {
                text.trim_start_matches(END_OF_DAY).eq("+00").then_some(Self::Text("24:00:00Z"))?
            }
            Kind::TimeTz => {
                let (time, offset) = parse_time(text)?;
                Self::Iso(Iso { date: None, time: time - offset, width: None })
            }
            Kind::Timestamp { millis } => Self::Int(timestamp(text, millis)?),
            Kind::TimestampTz { .. } if text.ends_with("infinity") => Self::Text(text),
            Kind::TimestampTz { width } => {
                let moment = parse_timestamp(text)?;
                Self::Iso(Iso { date: Some(moment.date()), time: moment.time(), width })
            }
            Kind::Interval => {
                let span = Span::parse(text)?;
                match config.interval {
                    IntervalMode::Numeric => Self::Int(span.total_micros()),
                    IntervalMode::String => Self::Span(span),
                }
            }
            Kind::Hstore => match config.hstore {
                HstoreMode::Json => Self::HstoreText(HstoreText(Hstore(text))),
                HstoreMode::Map => Self::Hstore(Hstore(text)),
            },
            _ => Self::geometric(kind, text)?,
        })
    }

    fn double(text: &'a str) -> Option<Self> {
        text.parse::<f64>()
            .ok()
            .map(|value| if value.is_finite() { Self::Double(value) } else { Self::Text(text) })
    }

    fn numeric(text: &'a str, scale: Option<usize>, mode: DecimalMode) -> Option<Self> {
        match (mode, scale) {
            (DecimalMode::Double, _) => Self::double(text),
            (DecimalMode::String, _) => Some(Self::Text(match text {
                "NaN" => "NAN",
                "Infinity" => "POSITIVE_INFINITY",
                "-Infinity" => "NEGATIVE_INFINITY",
                _ => text,
            })),
            (DecimalMode::Precise, Some(scale)) => unscaled(text, scale).map(Self::Blob),
            (DecimalMode::Precise, None) => {
                let text = match text.split_once('.') {
                    Some(_) => text.trim_end_matches('0').trim_end_matches('.'),
                    None => text,
                };
                let scale = text.split_once('.').map_or(0, |(_, fraction)| fraction.len());
                Some(Self::Decimal { scale, value: unscaled(text, scale)? })
            }
        }
    }

    fn money(text: &'a str, config: &Config) -> Option<Self> {
        let money = Money(text);
        let mut buffer = [0; 32];
        let mut rest = &mut buffer[..];
        write!(rest, "{money}").ok()?;
        let unused = rest.len();
        let amount = str::from_utf8(&buffer[..buffer.len() - unused]).ok()?;
        match config.decimal {
            DecimalMode::Precise => unscaled(amount, config.money_fraction_digits).map(Self::Blob),
            DecimalMode::Double => amount.parse().ok().map(Self::Double),
            DecimalMode::String => Some(Self::Money(money)),
        }
    }

    fn geometric(kind: Kind, text: &str) -> Option<Self> {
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
            (Kind::Point, &[x, y]) => Self::Point(Point::from((x, y))),
            (Kind::Circle, &[x, y, radius]) => {
                Self::Circle(Circle { center: Point::from((x, y)), radius })
            }
            (Kind::Line, &[a, b, c]) => Self::Line(Line { a, b, c }),
            (Kind::Box, &[x1, y1, x2, y2]) => {
                let ring = [(x1, y1), (x1, y2), (x2, y2), (x2, y1), (x1, y1)];
                Self::Geometry(Geometry::new("box", None, Shape::Polygon, &ring))
            }
            (Kind::Segment, _) => {
                Self::Geometry(Geometry::new("lseg", None, Shape::LineString, &points))
            }
            (Kind::Path, _) => {
                let closed = Some(text.starts_with('('));
                Self::Geometry(Geometry::new("path", closed, Shape::LineString, &points))
            }
            (Kind::Polygon, _) => {
                points.extend(points.first().copied().filter(|first| points.last() != Some(first)));
                Self::Geometry(Geometry::new("polygon", None, Shape::Polygon, &points))
            }
            _ => return None,
        })
    }
}

#[derive(Debug)]
pub struct Array<'a> {
    kind: Kind,
    body: &'a str,
    config: &'a Config,
}

impl<'a> Array<'a> {
    pub fn new(kind: Kind, text: &'a str, config: &'a Config) -> Option<Self> {
        let text = if text.starts_with('[') { text.split_once('=')?.1 } else { text };
        let body = text.strip_prefix('{')?.strip_suffix('}')?;
        (!body.starts_with('{')).then_some(Self { kind, body, config })
    }

    fn element(&self, text: &'a str, quoted: bool) -> Value<'a> {
        match self.kind {
            _ if !quoted && text == "NULL" => Value::Null,
            Kind::Text if quoted && text.contains('\\') => Value::Unescaped(Unescaped(text)),
            Kind::Bytes => {
                Value::scalar(Kind::Bytes, text.strip_prefix('\\').unwrap_or(text), self.config)
                    .unwrap_or(Value::Null)
            }
            kind => Value::scalar(kind, text, self.config).unwrap_or(Value::Null),
        }
    }
}

impl Serialize for Array<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let delimiter = if self.kind == Kind::Box { ';' } else { ',' };
        serializer.collect_seq(
            elements(self.body, delimiter).map(|(text, quoted)| self.element(text, quoted)),
        )
    }
}

fn days(text: &str) -> Option<i64> {
    match text {
        "infinity" => Some(2_146_033_979),
        "-infinity" => Some(-2_147_472_691),
        _ => parse_date(text).map(|date| i64::from(date.to_epoch_days())),
    }
}

fn time_of_day(text: &str) -> Option<i64> {
    if text == END_OF_DAY {
        return Some(DAY_MICROS);
    }
    let (time, _) = parse_time(text)?;
    time.signed_duration_since(chrono::NaiveTime::MIN).num_microseconds()
}

fn timestamp(text: &str, millis: bool) -> Option<i64> {
    match (text, millis) {
        ("infinity", true) => Some(9_223_372_036_825_200_000),
        ("-infinity", true) => Some(-9_223_372_036_832_400_000),
        ("infinity", false) => Some(i64::MAX),
        ("-infinity", false) => Some(i64::MIN),
        _ => {
            let moment = parse_timestamp(text)?.and_utc();
            Some(if millis { moment.timestamp_millis() } else { moment.timestamp_micros() })
        }
    }
}

pub fn placeholder(kind: Kind, array: bool, config: &Config) -> Json {
    let text = config.placeholder.as_str();
    let bytes = || Blob(SmallVec::from_slice(text.as_bytes()));
    match (kind, array) {
        (Kind::Text, true) => json!([text]),
        (Kind::Bytes, false) if config.binary == BinaryMode::Bytes => json!(bytes()),
        (Kind::Text | Kind::Bytes, false) => json!(text),
        (Kind::Bytes, true) => json!([bytes()]),
        (Kind::Int | Kind::Date, true) => json!(text.as_bytes()),
        (Kind::Hstore, false) => match config.hstore {
            HstoreMode::Json => json!(json!({ text: text }).to_string()),
            HstoreMode::Map => json!({ text: text }),
        },
        _ => Json::Null,
    }
}
