use tokio_postgres::types::Type;

const ENUM: i8 = b'e'.cast_signed();
const DEFAULT_PRECISION: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Real,
    Double,
    Numeric { scale: Option<usize> },
    Money,
    Text,
    Unstreamed,
    Bytes,
    Bit,
    Bits,
    Date,
    Time { millis: bool },
    TimeTz,
    Timestamp { millis: bool },
    TimestampTz { width: Option<usize> },
    Interval,
    Point,
    Box,
    Segment,
    Path,
    Polygon,
    Circle,
    Line,
    Hstore,
}

impl Kind {
    pub fn resolve(oid: u32, name: &str, class: i8, modifier: i32) -> Option<Self> {
        let precision = usize::try_from(modifier).unwrap_or(DEFAULT_PRECISION);
        let Some(builtin) = Type::from_oid(oid) else {
            return match name {
                "hstore" => Some(Self::Hstore),
                "citext" | "ltree" | "isbn" => Some(Self::Text),
                _ => (class == ENUM).then_some(Self::Text),
            };
        };
        Some(match builtin {
            Type::BOOL => Self::Bool,
            Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => Self::Int,
            Type::FLOAT4 => Self::Real,
            Type::FLOAT8 => Self::Double,
            Type::NUMERIC => Self::Numeric {
                scale: usize::try_from(modifier).ok().map(|modifier| (modifier - 4) & 0xffff),
            },
            Type::MONEY => Self::Money,
            Type::BYTEA => Self::Bytes,
            Type::BIT if modifier == 1 => Self::Bit,
            Type::BIT | Type::VARBIT => Self::Bits,
            Type::DATE => Self::Date,
            Type::TIME => Self::Time { millis: precision <= 3 },
            Type::TIMETZ => Self::TimeTz,
            Type::TIMESTAMP => Self::Timestamp { millis: precision <= 3 },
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
            Type::CHAR
            | Type::NAME
            | Type::TEXT
            | Type::VARCHAR
            | Type::BPCHAR
            | Type::JSON
            | Type::JSONB
            | Type::XML
            | Type::UUID
            | Type::INET
            | Type::CIDR
            | Type::MACADDR
            | Type::MACADDR8
            | Type::INT4_RANGE
            | Type::INT8_RANGE
            | Type::NUM_RANGE
            | Type::TS_RANGE
            | Type::TSTZ_RANGE
            | Type::DATE_RANGE
            | Type::TS_VECTOR => Self::Text,
            _ => return None,
        })
    }

    pub fn resolve_element(oid: u32, name: &str, class: i8, modifier: i32) -> Option<Self> {
        match Type::from_oid(oid) {
            None if name == "hstore" => None,
            Some(
                Type::MONEY
                | Type::NAME
                | Type::INTERVAL
                | Type::BIT
                | Type::VARBIT
                | Type::XML
                | Type::POINT,
            ) => None,
            _ => Self::resolve(oid, name, class, modifier),
        }
    }

    pub const fn zero(self) -> (Self, &'static str) {
        let text = match self {
            Self::Bool => "f",
            Self::Int
            | Self::Real
            | Self::Double
            | Self::Numeric { .. }
            | Self::Money
            | Self::Bit
            | Self::Bits => "0",
            Self::Text | Self::Unstreamed | Self::Hstore | Self::Interval => "",
            Self::Bytes => "\\x",
            Self::Date | Self::Timestamp { .. } => "1970-01-01",
            Self::TimestampTz { .. } => return (Self::TimestampTz { width: None }, "1970-01-01"),
            Self::Time { .. } | Self::TimeTz => "00:00:00",
            Self::Point => "(0,0)",
            Self::Box => "(0,0),(1,1)",
            Self::Segment | Self::Path => "[(0,0),(1,0)]",
            Self::Polygon => "((0,0),(1,0),(0,1))",
            Self::Circle => "<(0,0),0>",
            Self::Line => "{0,1,0}",
        };
        (self, text)
    }
}
