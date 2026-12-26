use rivule_core::{
    Circle, DOUBLE_VECTOR, Ewkb, FLOAT_VECTOR, Geometry, JSON, Line, Point, SPARSE_VECTOR, Schema,
    Structure, Type as Connect,
};
use tokio_postgres::types::Type;

use super::config::{BinaryMode, Config, DecimalMode, HstoreMode, IntervalMode, TimeMode};

const ENUM: i8 = b'e'.cast_signed();
const DEFAULT_PRECISION: usize = 6;
const EMPTY_GEOMETRY: &str = "010700000000000000";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int(Width),
    Real,
    Double,
    Numeric { precision: usize, scale: Option<usize> },
    Money,
    Text(Text),
    Unstreamed,
    Bytes,
    Bit,
    Bits { length: i32 },
    Date(Calendar),
    Time(Clock),
    TimeTz,
    Timestamp(Clock),
    TimestampTz { width: Option<usize> },
    Interval,
    Structured(Structure),
    Point,
    Box,
    Segment,
    Path,
    Polygon,
    Circle,
    Line,
    Hstore,
    Spatial(Spatial),
    Vector(Vector),
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spatial {
    Geometry,
    Geography,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vector {
    Double,
    Float,
    Sparse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nesting {
    Class(&'static str),
    Null,
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placeholder {
    Text,
    Uuid,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Calendar {
    Days,
    Iso,
    Connect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    Epoch(Unit),
    Iso,
    Connect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Millis,
    Micros,
    Nanos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Width {
    Short,
    Int,
    Long,
    Oid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Text {
    Plain,
    Padded,
    Internal,
    Enum,
    Json,
    Ltree,
    TsVector,
    Uuid,
    Xml,
    Other,
    Citext,
    Isbn,
}

impl Kind {
    pub fn resolve(oid: u32, name: &str, class: i8, modifier: i32, time: TimeMode) -> Option<Self> {
        let precision = usize::try_from(modifier).unwrap_or(DEFAULT_PRECISION);
        let Some(builtin) = Type::from_oid(oid) else {
            return match name {
                "hstore" => Some(Self::Hstore),
                "ltree" => Some(Self::Text(Text::Ltree)),
                "citext" => Some(Self::Text(Text::Citext)),
                "isbn" => Some(Self::Text(Text::Isbn)),
                "geometry" => Some(Self::Spatial(Spatial::Geometry)),
                "geography" => Some(Self::Spatial(Spatial::Geography)),
                "vector" => Some(Self::Vector(Vector::Double)),
                "halfvec" => Some(Self::Vector(Vector::Float)),
                "sparsevec" => Some(Self::Vector(Vector::Sparse)),
                _ => (class == ENUM).then_some(Self::Text(Text::Enum)),
            };
        };
        if time == TimeMode::Structured
            && let Some(structure) = structure(&builtin, modifier)
        {
            return Some(Self::Structured(structure));
        }
        Some(match builtin {
            Type::BOOL => Self::Bool,
            Type::INT2 => Self::Int(Width::Short),
            Type::INT4 => Self::Int(Width::Int),
            Type::INT8 => Self::Int(Width::Long),
            Type::OID => Self::Int(Width::Oid),
            Type::FLOAT4 => Self::Real,
            Type::FLOAT8 => Self::Double,
            Type::NUMERIC => {
                let modifier = usize::try_from(modifier).ok().map(|modifier| modifier - 4);
                Self::Numeric {
                    precision: modifier.map_or(0, |modifier| modifier >> 16),
                    scale: modifier.map(|modifier| modifier & 0xffff),
                }
            }
            Type::MONEY => Self::Money,
            Type::BYTEA => Self::Bytes,
            Type::BIT if modifier == 1 => Self::Bit,
            Type::BIT | Type::VARBIT => {
                Self::Bits { length: if modifier == -1 { i32::MAX } else { modifier } }
            }
            Type::DATE => Self::Date(time.date()),
            Type::TIME => Self::Time(time.time(precision)),
            Type::TIMETZ => Self::TimeTz,
            Type::TIMESTAMP => Self::Timestamp(time.timestamp(precision)),
            Type::TIMESTAMPTZ => {
                Self::TimestampTz { width: Some(precision).filter(|&width| width > 0) }
            }
            Type::INTERVAL => Self::Interval,
            Type::POINT => Self::Point,
            Type::BOX => Self::Box,
            Type::LSEG => Self::Segment,
            Type::PATH => Self::Path,
            Type::POLYGON => Self::Polygon,
            Type::CIRCLE => Self::Circle,
            Type::LINE => Self::Line,
            Type::TEXT | Type::VARCHAR => Self::Text(Text::Plain),
            Type::BPCHAR => Self::Text(Text::Padded),
            Type::CHAR | Type::NAME => Self::Text(Text::Internal),
            Type::INET
            | Type::CIDR
            | Type::MACADDR
            | Type::MACADDR8
            | Type::INT4_RANGE
            | Type::INT8_RANGE
            | Type::NUM_RANGE
            | Type::TS_RANGE
            | Type::TSTZ_RANGE
            | Type::DATE_RANGE => Self::Text(Text::Other),
            Type::JSON | Type::JSONB => Self::Text(Text::Json),
            Type::XML => Self::Text(Text::Xml),
            Type::UUID => Self::Text(Text::Uuid),
            Type::TS_VECTOR => Self::Text(Text::TsVector),
            _ => return None,
        })
    }

    pub fn resolve_element(
        oid: u32,
        name: &str,
        class: i8,
        modifier: i32,
        time: TimeMode,
    ) -> Option<Self> {
        if refused_element(oid) { None } else { Self::resolve(oid, name, class, modifier, time) }
    }

    pub fn opaque(oid: u32, array: bool) -> bool {
        !(array && refused_element(oid))
    }

    pub const fn delimiter(self) -> char {
        match self {
            Self::Box => ';',
            Self::Spatial(_) => ':',
            _ => ',',
        }
    }

    pub const fn nesting(self) -> Nesting {
        match self {
            Self::Text(Text::Plain | Text::Padded | Text::Internal | Text::Enum | Text::Json) => {
                Nesting::Class("java.lang.String")
            }
            Self::Text(Text::Uuid) => Nesting::Class("java.util.UUID"),
            Self::Text(Text::Other | Text::Ltree | Text::TsVector) => {
                Nesting::Class("java.lang.Object")
            }
            Self::Date(_)
            | Self::Time(_)
            | Self::TimeTz
            | Self::Timestamp(_)
            | Self::TimestampTz { .. }
            | Self::Structured(_)
            | Self::Unknown => Nesting::Fail,
            _ => Nesting::Null,
        }
    }

    pub const fn fallible(self) -> bool {
        !matches!(
            self,
            Self::Bool
                | Self::Int(_)
                | Self::Real
                | Self::Double
                | Self::Text(_)
                | Self::Unstreamed
                | Self::Bit
                | Self::Bits { .. }
                | Self::Hstore
                | Self::Unknown
        )
    }

    pub const fn throws(self) -> bool {
        matches!(
            self,
            Self::Date(_)
                | Self::Time(_)
                | Self::TimeTz
                | Self::Timestamp(_)
                | Self::TimestampTz { .. }
                | Self::Interval
                | Self::Structured(_)
                | Self::Vector(_)
        )
    }

    pub const fn optional_items(self) -> bool {
        !matches!(self, Self::Unknown | Self::Vector(_) | Self::Text(Text::TsVector | Text::Isbn))
    }

    pub const fn placeholder(self) -> Placeholder {
        match self {
            Self::Text(Text::Plain | Text::Padded | Text::Json) => Placeholder::Text,
            Self::Text(Text::Uuid) => Placeholder::Uuid,
            _ => Placeholder::None,
        }
    }

    pub const fn zero(self) -> (Self, &'static str) {
        let text = match self {
            Self::Bool => "f",
            Self::Int(_)
            | Self::Real
            | Self::Double
            | Self::Numeric { .. }
            | Self::Money
            | Self::Bit
            | Self::Bits { .. } => "0",
            Self::Text(_)
            | Self::Unstreamed
            | Self::Hstore
            | Self::Interval
            | Self::Unknown
            | Self::Vector(Vector::Sparse) => "",
            Self::Vector(_) => "[]",
            Self::Spatial(_) => EMPTY_GEOMETRY,
            Self::Bytes => "\\x",
            Self::Date(_) | Self::Timestamp(_) => "1970-01-01",
            Self::TimestampTz { .. } => return (Self::TimestampTz { width: None }, "1970-01-01"),
            Self::Time(_) | Self::TimeTz => "00:00:00",
            Self::Structured(structure) => match structure {
                Structure::Date | Structure::Timestamp(_) => "1970-01-01",
                Structure::Time(_) => "00:00:00",
                Structure::ZonedTime(_) => "00:00:00+00",
                Structure::ZonedTimestamp(_) => "1970-01-01 00:00:00",
                Structure::Duration(_) => "",
            },
            Self::Point => "(0,0)",
            Self::Box => "(0,0),(1,1)",
            Self::Segment | Self::Path => "[(0,0),(1,0)]",
            Self::Polygon => "((0,0),(1,0),(0,1))",
            Self::Circle => "<(0,0),0>",
            Self::Line => "{0,1,0}",
        };
        (self, text)
    }

    pub fn schema(self, allowed: Option<&str>, config: &Config) -> Schema<'static> {
        let time = |r#type, name: &'static str| Schema::logical(r#type, name);
        match self {
            Self::Bool | Self::Bit => Connect::Boolean.into(),
            Self::Int(Width::Short) => Connect::Int16.into(),
            Self::Int(Width::Int) => Connect::Int32.into(),
            Self::Int(Width::Long | Width::Oid) => Connect::Int64.into(),
            Self::Real => Connect::Float.into(),
            Self::Double => Connect::Double.into(),
            Self::Numeric { precision, scale } => match (config.decimal, scale) {
                (DecimalMode::Double, _) => Connect::Double.into(),
                (DecimalMode::String, _) => Connect::String.into(),
                (DecimalMode::Precise, Some(scale)) => {
                    decimal(scale).parameter("connect.decimal.precision", precision.to_string())
                }
                (DecimalMode::Precise, None) => {
                    Schema::logical(Connect::Struct, "io.debezium.data.VariableScaleDecimal")
                        .doc("Variable scaled decimal")
                        .field("scale", Schema::from(Connect::Int32))
                        .field("value", Schema::from(Connect::Bytes))
                }
            },
            Self::Money => match config.decimal {
                DecimalMode::Double => Connect::Double.into(),
                DecimalMode::String => Connect::String.into(),
                DecimalMode::Precise => decimal(config.money_fraction_digits),
            },
            Self::Text(text) => text.schema(allowed),
            Self::Bytes | Self::Unknown if config.binary == BinaryMode::Bytes => {
                Connect::Bytes.into()
            }
            Self::Bytes | Self::Unknown | Self::Unstreamed => Connect::String.into(),
            Self::Bits { length } => Schema::logical(Connect::Bytes, "io.debezium.data.Bits")
                .parameter("length", length.to_string()),
            Self::Date(Calendar::Days) => time(Connect::Int32, "io.debezium.time.Date"),
            Self::Date(Calendar::Iso) => time(Connect::String, "io.debezium.time.IsoDate"),
            Self::Date(Calendar::Connect) => {
                time(Connect::Int32, "org.apache.kafka.connect.data.Date")
            }
            Self::Time(Clock::Epoch(Unit::Millis)) => time(Connect::Int32, "io.debezium.time.Time"),
            Self::Time(Clock::Epoch(Unit::Micros)) => {
                time(Connect::Int64, "io.debezium.time.MicroTime")
            }
            Self::Time(Clock::Epoch(Unit::Nanos)) => {
                time(Connect::Int64, "io.debezium.time.NanoTime")
            }
            Self::Time(Clock::Iso) => time(Connect::String, "io.debezium.time.IsoTime"),
            Self::Time(Clock::Connect) => {
                time(Connect::Int32, "org.apache.kafka.connect.data.Time")
            }
            Self::TimeTz => time(Connect::String, "io.debezium.time.ZonedTime"),
            Self::Timestamp(Clock::Epoch(Unit::Millis)) => {
                time(Connect::Int64, "io.debezium.time.Timestamp")
            }
            Self::Timestamp(Clock::Epoch(Unit::Micros)) => {
                time(Connect::Int64, "io.debezium.time.MicroTimestamp")
            }
            Self::Timestamp(Clock::Epoch(Unit::Nanos)) => {
                time(Connect::Int64, "io.debezium.time.NanoTimestamp")
            }
            Self::Timestamp(Clock::Iso) => time(Connect::String, "io.debezium.time.IsoTimestamp"),
            Self::Timestamp(Clock::Connect) => {
                time(Connect::Int64, "org.apache.kafka.connect.data.Timestamp")
            }
            Self::TimestampTz { .. } => time(Connect::String, "io.debezium.time.ZonedTimestamp"),
            Self::Interval => match config.interval {
                IntervalMode::Numeric => time(Connect::Int64, "io.debezium.time.MicroDuration"),
                IntervalMode::String => time(Connect::String, "io.debezium.time.Interval"),
            },
            Self::Structured(structure) => structure.schema(),
            Self::Point => Point::schema(),
            Self::Circle => Circle::schema(),
            Self::Line => Line::schema(),
            Self::Box | Self::Segment | Self::Path | Self::Polygon => Geometry::schema(),
            Self::Hstore => match config.hstore {
                HstoreMode::Json => Text::Json.schema(None),
                HstoreMode::Map => {
                    Schema::map(Connect::String.into(), Schema::from(Connect::String).optional())
                }
            },
            Self::Spatial(spatial) => Ewkb::schema(spatial == Spatial::Geometry),
            Self::Vector(vector) => vector.schema(),
        }
    }
}

impl Text {
    fn schema(self, allowed: Option<&str>) -> Schema<'static> {
        let logical = |name: &'static str| Schema::logical(Connect::String, name);
        match self {
            Self::Plain
            | Self::Padded
            | Self::Internal
            | Self::Other
            | Self::Citext
            | Self::Isbn => Connect::String.into(),
            Self::Enum => logical("io.debezium.data.Enum")
                .parameter("allowed", allowed.unwrap_or_default().to_owned()),
            Self::Json => logical(JSON),
            Self::Ltree => logical("io.debezium.data.Ltree"),
            Self::TsVector => logical("io.debezium.data.Tsvector"),
            Self::Uuid => logical("io.debezium.data.Uuid"),
            Self::Xml => logical("io.debezium.data.Xml"),
        }
    }
}

impl Vector {
    fn schema(self) -> Schema<'static> {
        let dense = |name, items: Connect| Schema {
            items: Some(Box::new(items.into())),
            ..Schema::logical(Connect::Array, name)
        };
        match self {
            Self::Double => dense(DOUBLE_VECTOR, Connect::Double),
            Self::Float => dense(FLOAT_VECTOR, Connect::Float),
            Self::Sparse => Schema::logical(Connect::Struct, SPARSE_VECTOR)
                .doc("Sparse double vector")
                .field("dimensions", Schema::from(Connect::Int16))
                .field("vector", Schema::map(Connect::Int16.into(), Connect::Double.into())),
        }
    }
}

impl TimeMode {
    const fn date(self) -> Calendar {
        match self {
            Self::Isostring => Calendar::Iso,
            Self::Connect => Calendar::Connect,
            _ => Calendar::Days,
        }
    }

    const fn time(self, precision: usize) -> Clock {
        match self {
            Self::AdaptiveTimeMicroseconds => Clock::Epoch(Unit::Micros),
            _ => self.timestamp(precision),
        }
    }

    const fn timestamp(self, precision: usize) -> Clock {
        match self {
            Self::Adaptive | Self::AdaptiveTimeMicroseconds if precision <= 3 => {
                Clock::Epoch(Unit::Millis)
            }
            Self::Adaptive | Self::AdaptiveTimeMicroseconds if precision <= 6 => {
                Clock::Epoch(Unit::Micros)
            }
            Self::Adaptive | Self::AdaptiveTimeMicroseconds | Self::Nanoseconds => {
                Clock::Epoch(Unit::Nanos)
            }
            Self::Isostring => Clock::Iso,
            Self::Connect => Clock::Connect,
            Self::Microseconds | Self::Structured => Clock::Epoch(Unit::Micros),
        }
    }
}

const fn structure(builtin: &Type, modifier: i32) -> Option<Structure> {
    let scale = if modifier == -1 { DEFAULT_PRECISION as i32 } else { modifier };
    Some(match *builtin {
        Type::DATE => Structure::Date,
        Type::TIME => Structure::Time(scale),
        Type::TIMETZ => Structure::ZonedTime(scale),
        Type::TIMESTAMP => Structure::Timestamp(scale),
        Type::TIMESTAMPTZ => Structure::ZonedTimestamp(scale),
        Type::INTERVAL if modifier != -1 => Structure::Duration(modifier & 0xffff),
        Type::INTERVAL => Structure::Duration(scale),
        _ => return None,
    })
}

fn refused_element(oid: u32) -> bool {
    matches!(
        Type::from_oid(oid),
        Some(
            Type::MONEY
                | Type::NAME
                | Type::INTERVAL
                | Type::BIT
                | Type::VARBIT
                | Type::XML
                | Type::POINT
                | Type::REFCURSOR
        )
    )
}

fn decimal(scale: usize) -> Schema<'static> {
    Schema::logical(Connect::Bytes, "org.apache.kafka.connect.data.Decimal")
        .parameter("scale", scale.to_string())
}
