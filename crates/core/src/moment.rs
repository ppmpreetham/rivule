use std::fmt::{Display, Formatter, Result};
use std::ops::RangeInclusive;

use chrono::{Datelike, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use serde::{Serialize, Serializer};

use super::serialize_text;

const DAYS_PER_MONTH: f64 = 365.25 / 12.0;
const CYCLE_YEARS: i32 = 400;
const CYCLE_DAYS: i64 = 146_097;
const MAX_YEAR: i32 = 999_999_999;
const DAY_SECONDS: i64 = 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Civil {
    cycles: i32,
    date: NaiveDate,
}

impl Civil {
    #[must_use]
    pub fn new(year: i32, month: u32, day: u32) -> Option<Self> {
        (-MAX_YEAR..=MAX_YEAR).contains(&year).then_some(())?;
        let cycles = year.div_euclid(CYCLE_YEARS);
        let date = NaiveDate::from_ymd_opt(year.rem_euclid(CYCLE_YEARS), month, day)?;
        Some(Self { cycles, date })
    }

    #[must_use]
    pub fn year(self) -> i32 {
        self.date.year() + self.cycles * CYCLE_YEARS
    }

    #[must_use]
    pub fn month(self) -> u32 {
        self.date.month()
    }

    #[must_use]
    pub fn day(self) -> u32 {
        self.date.day()
    }

    #[must_use]
    pub fn epoch_days(self) -> i64 {
        i64::from(self.date.to_epoch_days()) + i64::from(self.cycles) * CYCLE_DAYS
    }
}

impl From<NaiveDate> for Civil {
    fn from(date: NaiveDate) -> Self {
        Self { cycles: 0, date }
    }
}

impl Display for Civil {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self.year() {
            year @ 10_000.. => write!(f, "+{year}")?,
            year @ ..0 => write!(f, "-{:04}", year.unsigned_abs())?,
            year => write!(f, "{year:04}")?,
        }
        write!(f, "-{:02}-{:02}", self.month(), self.day())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stamp {
    cycles: i32,
    at: NaiveDateTime,
}

impl Stamp {
    #[must_use]
    pub const fn date(self) -> Civil {
        Civil { cycles: self.cycles, date: self.at.date() }
    }

    #[must_use]
    pub const fn time(self) -> NaiveTime {
        self.at.time()
    }

    fn epoch_seconds(self) -> i64 {
        self.date().epoch_days() * DAY_SECONDS + i64::from(self.time().num_seconds_from_midnight())
    }

    #[must_use]
    pub fn epoch_millis(self) -> Option<i64> {
        let millis = i64::from(self.time().nanosecond() / 1_000_000);
        self.epoch_seconds().checked_mul(1000)?.checked_add(millis)
    }

    #[must_use]
    pub fn epoch_micros(self) -> i64 {
        let micros = i64::from(self.time().nanosecond() / 1000);
        self.epoch_seconds().saturating_mul(1_000_000).wrapping_add(micros)
    }

    #[must_use]
    pub fn epoch_nanos(self) -> Option<i64> {
        let time = self.time();
        let clock = i64::from(time.num_seconds_from_midnight()) * 1_000_000_000
            + i64::from(time.nanosecond());
        self.date().epoch_days().checked_mul(DAY_SECONDS * 1_000_000_000)?.checked_add(clock)
    }
}

fn digits<T: std::str::FromStr>(text: &str, widths: RangeInclusive<usize>) -> Option<T> {
    let plain = widths.contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit());
    plain.then(|| text.parse().ok()).flatten()
}

fn civil(date: &str, before_christ: bool) -> Option<Civil> {
    let mut parts = date.splitn(3, '-');
    let era_year = digits::<i32>(parts.next()?, 4..=10).filter(|year| *year >= 1)?;
    let month = digits::<u32>(parts.next()?, 2..=2).filter(|month| (1..=12).contains(month))?;
    let day = digits::<u32>(parts.next()?, 2..=2).filter(|day| (1..=31).contains(day))?;
    let year = if before_christ { 1_i32.checked_sub(era_year)? } else { era_year };
    (day.saturating_sub(3)..=day).rev().find_map(|day| Civil::new(year, month, day))
}

fn split_era(text: &str) -> (&str, bool) {
    match text.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (text.strip_suffix(" AD").unwrap_or(text), false),
    }
}

#[must_use]
pub fn parse_date(text: &str) -> Option<Civil> {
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
pub fn parse_timestamp(text: &str) -> Option<Stamp> {
    let (text, before_christ) = split_era(text);
    let (date, time) = text.split_once(' ').unwrap_or((text, "00:00:00"));
    let (time, offset) = parse_time(time)?;
    let Civil { cycles, date } = civil(date, before_christ)?;
    let at = date.and_time(time).checked_sub_offset(offset)?;
    let carry = at.year().div_euclid(CYCLE_YEARS);
    Some(Stamp { cycles: cycles + carry, at: at.with_year(at.year() - carry * CYCLE_YEARS)? })
}

#[derive(Debug, Clone, Copy)]
pub struct Iso {
    pub date: Option<Civil>,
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
            write!(f, "{date}T")?;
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
pub struct IsoDate(pub Civil);

impl Display for IsoDate {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}Z", self.0)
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
    use super::{Civil, Iso, Span, Stamp, parse_date, parse_timestamp};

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
        assert_eq!(parse_date("2023-02-29"), parse_date("2023-02-28"));
        assert_eq!(iso("294276-12-31 23:59:59.999999+00", None), "+294276-12-31T23:59:59.999999Z");
        assert_eq!(iso("262143-12-31 23:00:00-02", Some(0)), "+262144-01-01T01:00:00Z");
        assert_eq!(parse_date("5874897-12-31").map(Civil::epoch_days), Some(2_145_042_905));
        let crossed = parse_timestamp("0400-01-01 01:00:00+02").map(Stamp::date);
        assert_eq!(crossed, parse_date("0399-12-31"));
        assert_eq!(
            parse_date("4713-01-01 BC").map(|date| date.to_string()).as_deref(),
            Some("-4712-01-01")
        );
    }

    #[test]
    fn dates_parse_like_the_java_iso_date_format() {
        for refused in [
            "123-01-01",
            "0000-01-01",
            "0000-01-01 BC",
            "+2023-01-01",
            "12345678901-01-01",
            "1000000000-01-01",
            "2023-1-01",
            "2023-01-1",
            "2023-13-01",
            "2023-04-32",
            "2023-04-00",
        ] {
            assert_eq!(parse_date(refused), None, "{refused}");
        }
        assert_eq!(parse_date("2023-04-31"), parse_date("2023-04-30"));
        assert_eq!(parse_date("2024-02-31"), parse_date("2024-02-29"));
        assert_eq!(parse_date("2023-01-01 AD"), parse_date("2023-01-01"));
        assert_eq!(parse_date("1000000000-01-01 BC").map(Civil::year), Some(-999_999_999));
        assert_eq!(iso("2023-02-30 01:02:03+00", None), "2023-02-28T01:02:03Z");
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
