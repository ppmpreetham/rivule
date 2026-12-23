use std::ops::RangeInclusive;

use rivule_core::{
    Moment, Span, Structure, Structured, TimeOfDay, parse_date, parse_time, parse_timestamp,
};

const UTC: &str = "Z";

pub fn structured(structure: Structure, text: &str, infinite: Option<bool>) -> Option<Structured> {
    let moment = match (structure, infinite) {
        (
            Structure::Date | Structure::Timestamp(_) | Structure::ZonedTimestamp(_),
            Some(positive),
        ) => Moment::Infinite { positive },
        (Structure::Date, None) => Moment::Date(parse_date(text)?),
        (Structure::Time(_), _) => Moment::Time { clock: parse_time(text)?.0.into(), offset: 0 },
        (Structure::Timestamp(_), None) => {
            Moment::Stamp { at: parse_timestamp(text)?, offset: 0, zone: None }
        }
        (Structure::ZonedTimestamp(_), None) => {
            let zoned = text.split_once(' ').is_some_and(|(_, rest)| rest.contains(['+', '-']));
            Moment::Stamp { at: parse_timestamp(text)?, offset: 0, zone: zoned.then_some(UTC) }
        }
        (Structure::ZonedTime(_), _) => zoned_time(text.trim())?,
        (Structure::Duration(_), _) => {
            Moment::Span(Span::parse(text).filter(|span| span.hours().is_some())?)
        }
    };
    Some(Structured { structure, moment })
}

fn zoned_time(text: &str) -> Option<Moment> {
    let (clock, offset) = text.split_at(text.find(['+', '-'])?);
    let mut fields = clock.splitn(3, ':');
    let hour = number(fields.next()?, 1..=2)?;
    let minute = number(fields.next()?, 2..=2)?;
    let last = fields.next()?;
    let (second, fraction) = last.split_once('.').map_or((last, None), |(s, f)| (s, Some(f)));
    let second = number(second, 2..=2)?;
    let nanos = match fraction {
        Some(fraction) => number(fraction, 1..=6)? * 10_u32.pow(9 - fraction.len() as u32),
        None => 0,
    };
    let mut parts = offset[1..].split(':');
    let hours = number(parts.next()?, 2..=2)?;
    let mut next = || parts.next().map_or(Some(0), |part| number(part, 2..=2));
    let seconds = (hours * 60 + next()?) * 60 + next()?;
    if parts.next().is_some() {
        return None;
    }
    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let clock = TimeOfDay { hour: hour as u8, minute: minute as u8, second: second as u8, nanos };
    Some(Moment::Time { clock, offset: sign * seconds as i32 })
}

fn number(text: &str, width: RangeInclusive<usize>) -> Option<u32> {
    let digits = width.contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| text.parse().ok()).flatten()
}

#[cfg(test)]
mod tests {
    use rivule_core::Structure;
    use serde_json::{Value, json, to_value};

    use super::structured;

    fn converted(structure: Structure, text: &str) -> Option<Value> {
        let infinite = ["infinity", "-infinity"].iter().position(|infinite| *infinite == text);
        structured(structure, text, infinite.map(|at| at == 0))
            .map(|value| to_value(value).expect("json"))
    }

    #[test]
    fn zoned_times_keep_the_written_offset() {
        let zoned = Structure::ZonedTime(6);
        let value = converted(zoned, "12:34:56.5+05:30").expect("a time");
        assert_eq!(value["hour"], 12);
        assert_eq!(value["nanos"], 500_000_000);
        assert_eq!(value["offsetSeconds"], 19800);
        let value = converted(zoned, "24:00:00-08:00:30").expect("a time");
        assert_eq!((&value["hour"], &value["offsetSeconds"]), (&json!(24), &json!(-28830)));
        assert_eq!(converted(zoned, "1:02:03+01").expect("a time")["hour"], 1);
        for refused in ["12:34+00", "12:34:56.1234567+00", "12:34:56", "12:34:56+1", "a:00:00+00"] {
            assert_eq!(converted(zoned, refused), None, "{refused}");
        }
    }

    #[test]
    fn zoned_timestamps_are_utc_and_named_only_with_an_offset() {
        let zoned = Structure::ZonedTimestamp(6);
        let value = converted(zoned, "2020-01-02 01:04:05.5+00").expect("a timestamp");
        assert_eq!((&value["hour"], &value["zoneId"]), (&json!(1), &json!("Z")));
        let value = converted(zoned, "0044-03-15 12:00:00+00 BC").expect("a timestamp");
        assert_eq!(value["year"], -43);
        let fallback = converted(zoned, "1970-01-01 00:00:00").expect("a timestamp");
        assert_eq!((&fallback["offsetSeconds"], &fallback["zoneId"]), (&json!(0), &json!(null)));
        let infinite = converted(zoned, "-infinity").expect("infinity");
        assert_eq!(infinite["specialValue"], "NEGATIVE_INFINITY");
    }

    #[test]
    fn the_end_of_the_day_is_not_a_time() {
        assert_eq!(converted(Structure::Time(6), "24:00:00"), None);
        let value = converted(Structure::Time(3), "23:59:59.999").expect("a time");
        assert_eq!(
            value,
            json!({"hour": 23, "minute": 59, "second": 59, "nanos": 999_000_000, "precision": 3})
        );
    }
}
