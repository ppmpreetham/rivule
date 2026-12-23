use std::fmt::{Display, Formatter, Result};

use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use serde::{Serialize, Serializer};

use super::serialize_text;

const DAYS_PER_MONTH: f64 = 365.25 / 12.0;

fn civil(date: &str, before_christ: bool) -> Option<NaiveDate> {
    let mut parts = date.splitn(3, '-');
    let year = parts.next()?.parse::<i32>().ok()?;
    let month = parts.next()?.parse().ok()?;
    let day = parts.next()?.parse().ok()?;
    NaiveDate::from_ymd_opt(if before_christ { 1 - year } else { year }, month, day)
}

fn split_era(text: &str) -> (&str, bool) {
    text.strip_suffix(" BC").map_or((text, false), |text| (text, true))
}

#[must_use]
pub fn parse_date(text: &str) -> Option<NaiveDate> {
    let (date, before_christ) = split_era(text);
    civil(date, before_christ)
}

#[must_use]
pub fn parse_time(text: &str) -> Option<(NaiveTime, FixedOffset)> {
    let (time, offset) = text.split_at(text.find(['+', '-']).unwrap_or(text.len()));
    let seconds = offset
        .get(1..)
        .unwrap_or("0")
        .split(':')
        .zip([3600, 60, 1])
        .try_fold(0, |sum, (part, unit)| Some(sum + part.parse::<i32>().ok()? * unit))?;
    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let time = NaiveTime::parse_from_str(time, "%H:%M:%S%.f").ok()?;
    Some((time, FixedOffset::east_opt(sign * seconds)?))
}

#[must_use]
pub fn parse_timestamp(text: &str) -> Option<NaiveDateTime> {
    let (text, before_christ) = split_era(text);
    let (date, time) = text.split_once(' ').unwrap_or((text, "00:00:00"));
    let (time, offset) = parse_time(time)?;
    civil(date, before_christ)?.and_time(time).checked_sub_offset(offset)
}

#[derive(Debug, Clone, Copy)]
pub struct Iso {
    pub date: Option<NaiveDate>,
    pub time: NaiveTime,
    pub width: Option<usize>,
}

impl Display for Iso {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let (mut fraction, mut width) = (self.time.nanosecond() % 1_000_000_000, 9);
        while width > self.width.unwrap_or(0) && (self.width.is_some() || fraction % 10 == 0) {
            (fraction, width) = (fraction / 10, width - 1);
        }
        if let Some(date) = self.date {
            write!(f, "{date:?}T")?;
        }
        let (hour, minute, second) = (self.time.hour(), self.time.minute(), self.time.second());
        write!(f, "{hour:02}:{minute:02}:{second:02}")?;
        if width > 0 {
            write!(f, ".{fraction:0width$}")?;
        }
        f.write_str("Z")
    }
}

impl Serialize for Iso {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct IsoDate(pub NaiveDate);

impl Display for IsoDate {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{:?}Z", self.0)
    }
}

impl Serialize for IsoDate {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Span {
    pub(crate) years: i32,
    pub(crate) months: i32,
    pub(crate) days: i32,
    pub(crate) micros: i64,
}

impl Span {
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let mut span = Self::default();
        let mut words = text.split_ascii_whitespace();
        while let Some(word) = words.next() {
            if word.contains(':') {
                span.micros = clock(word)?;
                continue;
            }
            let field = match words.next()? {
                "year" | "years" => &mut span.years,
                "mon" | "mons" => &mut span.months,
                "day" | "days" => &mut span.days,
                _ => return None,
            };
            *field = word.parse().ok()?;
        }
        Some(span)
    }

    #[must_use]
    pub fn hours(self) -> Option<i32> {
        i32::try_from(self.micros / 3_600_000_000).ok()
    }

    #[must_use]
    pub fn total_micros(self) -> i64 {
        let days = f64::from(self.years * 12 + self.months) * DAYS_PER_MONTH + f64::from(self.days);
        let minutes = (days * 24.0 + (self.micros / 3_600_000_000) as f64) * 60.0
            + (self.micros / 60_000_000 % 60) as f64;
        ((minutes * 60.0 + (self.micros % 60_000_000) as f64 / 1e6) * 1e6) as i64
    }
}

fn clock(text: &str) -> Option<i64> {
    let (hours, rest) = text.trim_start_matches(['-', '+']).split_once(':')?;
    let (minutes, seconds) = rest.split_once(':')?;
    let (seconds, fraction) = seconds.split_once('.').unwrap_or((seconds, "0"));
    let fraction = fraction.parse::<i64>().ok()?
        * 10_i64.pow(u32::try_from(6_usize.checked_sub(fraction.len())?).ok()?);
    let seconds = (hours.parse::<i64>().ok()? * 60 + minutes.parse::<i64>().ok()?) * 60
        + seconds.parse::<i64>().ok()?;
    let micros = seconds * 1_000_000 + fraction;
    Some(if text.starts_with('-') { -micros } else { micros })
}

impl Display for Span {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let Self { years, months, days, micros } = self;
        let (hours, minutes) = (micros / 3_600_000_000, micros / 60_000_000 % 60);
        let sign = if *micros < 0 { "-" } else { "" };
        let (seconds, mut fraction) =
            (micros.abs() / 1_000_000 % 60, micros.unsigned_abs() % 1_000_000);
        write!(f, "P{years}Y{months}M{days}DT{hours}H{minutes}M{sign}{seconds}")?;
        if fraction > 0 {
            let mut width = 6;
            while fraction % 10 == 0 {
                (fraction, width) = (fraction / 10, width - 1);
            }
            write!(f, ".{fraction:0width$}")?;
        }
        f.write_str("S")
    }
}

impl Serialize for Span {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_text(self, serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::{Iso, Span, parse_date, parse_timestamp};

    fn iso(text: &str, width: Option<usize>) -> String {
        let moment = parse_timestamp(text).expect(text);
        Iso { date: Some(moment.date()), time: moment.time(), width }.to_string()
    }

    #[test]
    fn timestamps_move_to_utc() {
        assert_eq!(iso("2024-01-01 06:00:00.12+05:30", Some(6)), "2024-01-01T00:30:00.120000Z");
        assert_eq!(iso("2024-01-01 06:00:00.12+05:30", None), "2024-01-01T00:30:00.12Z");
        assert_eq!(iso("2024-01-01 00:00:00-02", Some(0)), "2024-01-01T02:00:00Z");
    }

    #[test]
    fn years_outside_four_digits_survive() {
        assert_eq!(iso("12024-01-02 03:04:05+00", None), "+12024-01-02T03:04:05Z");
        assert_eq!(iso("0044-03-15 12:00:00+00 BC", None), "-0043-03-15T12:00:00Z");
        assert!(parse_date("0001-02-29 BC").is_some());
        assert!(parse_date("2023-02-29").is_none());
    }

    #[test]
    fn spans_keep_their_fields() {
        let span = Span::parse("1 year 2 mons -3 days +04:05:06.7").expect("span");
        assert_eq!(span.to_string(), "P1Y2M-3DT4H5M6.7S");
        assert_eq!(Span::parse("1 day").map(Span::total_micros), Some(86_400_000_000));
        assert_eq!(Span::parse("-00:00:01.5").map(Span::total_micros), Some(-1_500_000));
        assert_eq!(Span::parse("3 parsecs"), None);
    }
}
