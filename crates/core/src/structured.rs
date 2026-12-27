use chrono::{NaiveTime, Timelike};
use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};

use super::moment::{Civil, Span, Stamp};
use super::schema::{Schema, Type};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Structure {
    Date,
    Time(i32),
    Timestamp(i32),
    ZonedTime(i32),
    ZonedTimestamp(i32),
    Duration(i32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Nanos,
    OffsetSeconds,
    ZoneId,
    SpecialValue,
    Precision,
    Years,
    Months,
    Days,
    Hours,
    Minutes,
    Seconds,
}

impl Part {
    const fn name(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Month => "month",
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
            Self::Nanos => "nanos",
            Self::OffsetSeconds => "offsetSeconds",
            Self::ZoneId => "zoneId",
            Self::SpecialValue => "specialValue",
            Self::Precision => "precision",
            Self::Years => "years",
            Self::Months => "months",
            Self::Days => "days",
            Self::Hours => "hours",
            Self::Minutes => "minutes",
            Self::Seconds => "seconds",
        }
    }

    const fn r#type(self) -> Type {
        match self {
            Self::Month | Self::Day | Self::Hour | Self::Minute | Self::Second => Type::Int8,
            Self::Seconds => Type::Int64,
            Self::ZoneId | Self::SpecialValue => Type::String,
            _ => Type::Int32,
        }
    }
}

impl Structure {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Date => "io.debezium.time.StructuredDate",
            Self::Time(_) => "io.debezium.time.StructuredTime",
            Self::Timestamp(_) => "io.debezium.time.StructuredTimestamp",
            Self::ZonedTime(_) => "io.debezium.time.StructuredZonedTime",
            Self::ZonedTimestamp(_) => "io.debezium.time.StructuredZonedTimestamp",
            Self::Duration(_) => "io.debezium.time.StructuredDuration",
        }
    }

    const fn parts(self) -> &'static [Part] {
        use Part::{
            Day, Days, Hour, Hours, Minute, Minutes, Month, Months, Nanos, OffsetSeconds,
            Precision, Second, Seconds, SpecialValue, Year, Years, ZoneId,
        };
        match self {
            Self::Date => &[Year, Month, Day, SpecialValue],
            Self::Time(_) => &[Hour, Minute, Second, Nanos, Precision],
            Self::Timestamp(_) => {
                &[Year, Month, Day, Hour, Minute, Second, Nanos, SpecialValue, Precision]
            }
            Self::ZonedTime(_) => &[Hour, Minute, Second, Nanos, OffsetSeconds, Precision],
            Self::ZonedTimestamp(_) => &[
                Year,
                Month,
                Day,
                Hour,
                Minute,
                Second,
                Nanos,
                OffsetSeconds,
                ZoneId,
                SpecialValue,
                Precision,
            ],
            Self::Duration(_) => &[Years, Months, Days, Hours, Minutes, Seconds, Nanos, Precision],
        }
    }

    const fn precision(self) -> Option<i32> {
        match self {
            Self::Date => None,
            Self::Time(precision)
            | Self::Timestamp(precision)
            | Self::ZonedTime(precision)
            | Self::ZonedTimestamp(precision)
            | Self::Duration(precision) => Some(precision),
        }
    }

    #[must_use]
    pub fn schema(self) -> Schema<'static> {
        self.parts().iter().fold(Schema::logical(Type::Struct, self.name()), |schema, part| {
            schema.field(part.name(), Schema::from(part.r#type()).optional())
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeOfDay {
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub nanos: u32,
}

impl From<NaiveTime> for TimeOfDay {
    fn from(time: NaiveTime) -> Self {
        Self {
            hour: time.hour() as u8,
            minute: time.minute() as u8,
            second: time.second() as u8,
            nanos: time.nanosecond(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    Infinite { positive: bool },
    Date(Civil),
    Time { clock: TimeOfDay, offset: i32 },
    Stamp { at: Stamp, offset: i32, zone: Option<&'static str> },
    Span(Span),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Structured {
    pub structure: Structure,
    pub moment: Moment,
}

enum Slot {
    Null,
    Byte(i8),
    Int(i32),
    Long(i64),
    Text(&'static str),
}

impl Serialize for Slot {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match *self {
            Self::Null => serializer.serialize_none(),
            Self::Byte(value) => serializer.serialize_some(&value),
            Self::Int(value) => serializer.serialize_some(&value),
            Self::Long(value) => serializer.serialize_some(&value),
            Self::Text(value) => serializer.serialize_some(value),
        }
    }
}

impl Structured {
    const fn date(&self) -> Option<Civil> {
        match self.moment {
            Moment::Date(date) => Some(date),
            Moment::Stamp { at, .. } => Some(at.date()),
            _ => None,
        }
    }

    fn clock(&self) -> Option<TimeOfDay> {
        match self.moment {
            Moment::Time { clock, .. } => Some(clock),
            Moment::Stamp { at, .. } => Some(at.time().into()),
            _ => None,
        }
    }

    fn slot(&self, part: Part) -> Option<Slot> {
        let byte = |value: u32| Slot::Byte(value as i8);
        Some(match (part, self.moment) {
            (Part::Precision, _) => Slot::Int(self.structure.precision()?),
            (Part::SpecialValue, Moment::Infinite { positive }) => {
                Slot::Text(if positive { "POSITIVE_INFINITY" } else { "NEGATIVE_INFINITY" })
            }
            (Part::Year, _) => Slot::Int(self.date()?.year()),
            (Part::Month, _) => byte(self.date()?.month()),
            (Part::Day, _) => byte(self.date()?.day()),
            (Part::Hour, _) => byte(self.clock()?.hour.into()),
            (Part::Minute, _) => byte(self.clock()?.minute.into()),
            (Part::Second, _) => byte(self.clock()?.second.into()),
            (Part::Nanos, Moment::Span(span)) => Slot::Int((span.micros % 1_000_000 * 1000) as i32),
            (Part::Nanos, _) => Slot::Int(self.clock()?.nanos as i32),
            (Part::OffsetSeconds, Moment::Time { offset, .. } | Moment::Stamp { offset, .. }) => {
                Slot::Int(offset)
            }
            (Part::ZoneId, Moment::Stamp { zone, .. }) => Slot::Text(zone?),
            (Part::Years, Moment::Span(span)) => Slot::Int(span.years),
            (Part::Months, Moment::Span(span)) => Slot::Int(span.months),
            (Part::Days, Moment::Span(span)) => Slot::Int(span.days),
            (Part::Hours, Moment::Span(span)) => Slot::Int(span.hours()?),
            (Part::Minutes, Moment::Span(span)) => {
                Slot::Int((span.micros / 60_000_000 % 60) as i32)
            }
            (Part::Seconds, Moment::Span(span)) => Slot::Long(span.micros / 1_000_000 % 60),
            _ => return None,
        })
    }
}

impl Serialize for Structured {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let parts = self.structure.parts();
        let mut fields = serializer.serialize_struct(self.structure.name(), parts.len())?;
        for &part in parts {
            fields.serialize_field(part.name(), &self.slot(part).unwrap_or(Slot::Null))?;
        }
        fields.end()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, to_value};

    use super::{Moment, Structure, Structured, TimeOfDay};
    use crate::{Span, parse_date, parse_timestamp};

    fn value(structure: Structure, moment: Moment) -> serde_json::Value {
        to_value(Structured { structure, moment }).expect("json")
    }

    #[test]
    fn schemas_follow_debezium() {
        let schema = serde_json::to_value(Structure::ZonedTime(3).schema()).expect("json");
        let fields = schema["fields"].as_array().expect("fields");
        let names = fields.iter().map(|field| field["field"].as_str()).collect::<Vec<_>>();
        let expected = ["hour", "minute", "second", "nanos", "offsetSeconds", "precision"];
        assert_eq!(names, expected.map(Some));
        assert_eq!(fields[0]["type"], "int8");
        assert_eq!(fields[4]["type"], "int32");
        assert_eq!(schema["name"], "io.debezium.time.StructuredZonedTime");
        assert_eq!(schema["version"], 1);
        let duration = serde_json::to_value(Structure::Duration(6).schema()).expect("json");
        assert_eq!(duration["fields"][5]["type"], "int64");
    }

    #[test]
    fn values_print_every_field_in_order() {
        let date = parse_date("0044-03-15 BC").expect("date");
        let expected = json!({"year": -43, "month": 3, "day": 15, "specialValue": null});
        assert_eq!(value(Structure::Date, Moment::Date(date)), expected);
        let far = parse_date("5874897-12-31").expect("date");
        let expected = json!({"year": 5_874_897, "month": 12, "day": 31, "specialValue": null});
        assert_eq!(value(Structure::Date, Moment::Date(far)), expected);
        let infinite = value(Structure::Timestamp(3), Moment::Infinite { positive: false });
        assert_eq!(infinite["specialValue"], "NEGATIVE_INFINITY");
        assert_eq!(infinite["precision"], 3);
        assert_eq!(infinite["year"], json!(null));
        let clock = TimeOfDay { hour: 24, minute: 0, second: 0, nanos: 0 };
        let zoned = value(Structure::ZonedTime(6), Moment::Time { clock, offset: -28800 });
        let expected = json!({"hour": 24, "minute": 0, "second": 0, "nanos": 0,
            "offsetSeconds": -28800, "precision": 6});
        assert_eq!(zoned, expected);
        let at = parse_timestamp("0044-03-15 01:02:03.000004 BC").expect("stamp");
        let stamp = Moment::Stamp { at, offset: 0, zone: Some("Z") };
        let stamped = value(Structure::ZonedTimestamp(6), stamp);
        assert_eq!(stamped["nanos"], 4000);
        assert_eq!(stamped["zoneId"], "Z");
    }

    #[test]
    fn durations_keep_the_sign_of_the_clock() {
        let span = Span::parse("1 year -2 mons 3 days -04:05:06.5").expect("span");
        let expected = json!({"years": 1, "months": -2, "days": 3, "hours": -4, "minutes": -5,
            "seconds": -6, "nanos": -500_000_000, "precision": 6});
        assert_eq!(value(Structure::Duration(6), Moment::Span(span)), expected);
    }
}
