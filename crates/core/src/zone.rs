use std::env;
use std::fmt::Write;
use std::ops::RangeInclusive;
use std::sync::LazyLock;

use arrayvec::{ArrayString, ArrayVec};
use chrono::{
    DateTime, Datelike, Days, Local, Months, NaiveDate, NaiveDateTime, NaiveTime, Offset,
    TimeDelta, TimeZone, Timelike, Utc,
};
use chrono_tz::{OffsetComponents, OffsetName, Tz, TzOffset};

const TZDB_START: i64 = -2_208_988_800_000;
const RULES_YEAR: i32 = 2025;
const JAVA_ZONE_NAMES: &str = include_str!("zones.tsv");
const SYSTEM_V: &str = "SystemV";

type Name = ArrayString<16>;
type Posix = ArrayString<96>;

#[derive(Debug, Clone, Copy)]
enum Rules {
    Tz(Tz),
    SystemV,
    Fixed,
}

#[derive(Debug)]
pub(crate) struct JavaZone {
    id: ArrayString<40>,
    rules: Rules,
    raw: i64,
    rearguard: bool,
    standard: Name,
    daylight: Name,
}

pub(crate) static DEFAULT_ZONE: LazyLock<JavaZone> = LazyLock::new(|| {
    let name = env::var("TZ").ok().filter(|name| !name.is_empty());
    let name = name.or_else(|| iana_time_zone::get_timezone().ok()).unwrap_or_default();
    let name = name.strip_prefix(':').unwrap_or(&name);
    #[cfg(target_os = "linux")]
    let name = name.strip_prefix("posix/").unwrap_or(name);
    JavaZone::named(name).unwrap_or_else(|| {
        let zone = JavaZone::system();
        tracing::warn!(
            zone = name,
            used = zone.id.as_str(),
            "the time zone is not known to Java, so the zone of the system offset is used for dates and database sessions"
        );
        zone
    })
});

static SESSION_ZONE: LazyLock<(Posix, Posix)> = LazyLock::new(|| {
    let zone = &*DEFAULT_ZONE;
    let posix = zone.posix(Utc::now());
    let name = match zone.rules {
        Rules::Tz(rules) => rules.name().try_into().unwrap_or(posix),
        Rules::SystemV => posix,
        Rules::Fixed => zone.flipped(zone.id.len()),
    };
    if !matches!(zone.rules, Rules::Fixed) && *name != *zone.id {
        tracing::warn!(
            zone = zone.id.as_str(),
            session = name.as_str(),
            "the time zone is not a PostgreSQL zone name, so database sessions use the same rules under another name"
        );
    }
    (name, posix)
});

#[must_use]
pub fn java_zone() -> &'static str {
    &SESSION_ZONE.0
}

#[must_use]
pub fn java_zone_offset() -> &'static str {
    &SESSION_ZONE.1
}

impl JavaZone {
    pub(crate) fn named(name: &str) -> Option<Self> {
        Self::listed(name).or_else(|| Self::custom(name))
    }

    fn listed(name: &str) -> Option<Self> {
        JAVA_ZONE_NAMES.lines().find_map(|line| {
            let mut parts = line.split('\t');
            parts.next().filter(|id| *id == name)?;
            let (standard, daylight) =
                (parts.next()?.try_into().ok()?, parts.next()?.try_into().ok()?);
            let raw = parts.next()?.parse().ok()?;
            let rules = match parts.next().unwrap_or(name) {
                SYSTEM_V => Rules::SystemV,
                zone => Rules::Tz(zone.parse().ok()?),
            };
            let rearguard = match rules {
                Rules::Tz(zone) => behind(zone, raw),
                Rules::SystemV | Rules::Fixed => false,
            };
            Some(Self { id: name.try_into().ok()?, rules, raw, rearguard, standard, daylight })
        })
    }

    fn custom(name: &str) -> Option<Self> {
        let rest = name.strip_prefix("GMT")?;
        let negative = match rest.as_bytes().first()? {
            b'+' => false,
            b'-' => true,
            _ => return None,
        };
        let field = |text: &str, widths: RangeInclusive<usize>| {
            (widths.contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit()))
                .then(|| text.parse::<i64>().ok())
                .flatten()
        };
        let mut parts = rest[1..].split(':');
        let first = parts.next()?;
        let (hours, minutes, seconds) = if first.len() > 2 {
            let packed = field(first, 3..=4)?;
            (packed / 100, packed % 100, 0)
        } else {
            let hours = field(first, 1..=2)?;
            let minutes = parts.next().map_or(Some(0), |text| field(text, 2..=2))?;
            (hours, minutes, parts.next().map_or(Some(0), |text| field(text, 2..=2))?)
        };
        let fits = parts.next().is_none() && hours <= 23 && minutes <= 59 && seconds <= 59;
        let seconds = hours * 3600 + minutes * 60 + seconds;
        fits.then(|| Self::fixed(if negative { -seconds } else { seconds }, negative))
    }

    fn fixed(seconds: i64, negative: bool) -> Self {
        let mut id = ArrayString::new();
        let (hours, minutes, rest) =
            (seconds.abs() / 3600, seconds.abs() / 60 % 60, seconds.abs() % 60);
        let sign = if negative { '-' } else { '+' };
        write!(id, "GMT{sign}{hours:02}:{minutes:02}").unwrap_or_default();
        if rest > 0 {
            write!(id, ":{rest:02}").unwrap_or_default();
        }
        let name = id.as_str().try_into().unwrap_or_default();
        Self {
            id,
            rules: Rules::Fixed,
            raw: seconds,
            rearguard: false,
            standard: name,
            daylight: name,
        }
    }

    fn system() -> Self {
        let minutes = i64::from(Local::now().offset().local_minus_utc()) / 60;
        if minutes == 0 {
            return Self::listed("GMT").unwrap_or_else(|| Self::fixed(0, false));
        }
        Self::fixed(minutes * 60, minutes < 0)
    }

    pub(crate) fn offset(&self, millis: i64) -> (i64, bool) {
        let at = (millis >= TZDB_START).then(|| DateTime::from_timestamp_millis(millis)).flatten();
        match (self.rules, at) {
            (Rules::Tz(zone), Some(at)) => {
                let shift = zone.offset_from_utc_datetime(&at.naive_utc());
                let (total, saving) =
                    (i64::from(shift.fix().local_minus_utc()), shift.dst_offset());
                (
                    total,
                    saving > TimeDelta::zero()
                        || (self.rearguard && saving.is_zero() && total > self.raw),
                )
            }
            (Rules::SystemV, Some(at)) => {
                let daylight = system_v(at.naive_utc() + TimeDelta::seconds(self.raw));
                (self.raw + if daylight { 3600 } else { 0 }, daylight)
            }
            _ => (self.raw, false),
        }
    }

    pub(crate) const fn name(&self, daylight: bool) -> &Name {
        if daylight { &self.daylight } else { &self.standard }
    }

    fn flipped(&self, end: usize) -> Posix {
        let mut text = Posix::new();
        let sign = if self.id.as_bytes().get(3) == Some(&b'-') { '+' } else { '-' };
        write!(text, "GMT{sign}{}", self.id.get(4..end).unwrap_or_default()).unwrap_or_default();
        text
    }

    fn posix(&self, now: DateTime<Utc>) -> Posix {
        let mut text = Posix::new();
        match self.rules {
            Rules::Tz(zone) => return posix(zone, now),
            Rules::SystemV => {
                write!(text, "<{}>", self.standard).unwrap_or_default();
                posix_offset(&mut text, self.raw);
                write!(text, "<{}>,M4.5.0,M10.5.0", self.daylight).unwrap_or_default();
            }
            Rules::Fixed => return self.flipped(9),
        }
        text
    }
}

fn behind(zone: Tz, raw: i64) -> bool {
    let at = |day: NaiveDate| zone.offset_from_utc_datetime(&day.and_time(NaiveTime::MIN));
    let middle = |month| at(NaiveDate::from_ymd_opt(RULES_YEAR, month, 15).unwrap_or_default());
    let (winter, summer) = (middle(1), middle(7));
    let standard = if winter.dst_offset().is_zero() { winter } else { summer };
    let start = NaiveDate::from_ymd_opt(RULES_YEAR, 1, 1).unwrap_or_default();
    let negative = start.iter_days().take(365).any(|day| at(day).dst_offset() < TimeDelta::zero());
    negative && raw < standard.base_utc_offset().num_seconds()
}

fn system_v(local: NaiveDateTime) -> bool {
    let year = local.year();
    let last_sunday = |month: u32| {
        let end = NaiveDate::from_ymd_opt(year, month + 1, 1).and_then(|day| day.pred_opt());
        end.and_then(|day| {
            day.checked_sub_days(Days::new(day.weekday().num_days_from_sunday().into()))
        })
    };
    let (start, end) = match year {
        1974 => (NaiveDate::from_ymd_opt(1974, 1, 6), last_sunday(11)),
        1975 => (NaiveDate::from_ymd_opt(1975, 2, 23), last_sunday(10)),
        _ => (last_sunday(4), last_sunday(10)),
    };
    let (Some(start), Some(end)) = (start, end) else { return false };
    let hour = |day: NaiveDate, hour| day.and_hms_opt(hour, 0, 0).unwrap_or_default();
    hour(start, 2) <= local && local < hour(end, 1)
}

fn posix(zone: Tz, now: DateTime<Utc>) -> Posix {
    let offset = |seconds: i64| {
        let at = DateTime::from_timestamp(seconds, 0).unwrap_or_default();
        zone.offset_from_utc_datetime(&at.naive_utc())
    };
    let east = |offset: &TzOffset| i64::from(offset.fix().local_minus_utc());
    let first = NaiveDate::from_ymd_opt(now.year(), 1, 1).unwrap_or_default();
    let start = first.and_time(NaiveTime::MIN).and_utc().timestamp();
    let mut changes = ArrayVec::<(i64, TzOffset, TzOffset), 3>::new();
    let mut last = offset(start);
    for hour in 1..=366 * 24 {
        let next = offset(start + hour * 3600);
        if east(&next) != east(&last) {
            let (mut before, mut after) = (start + (hour - 1) * 3600, start + hour * 3600);
            while after - before > 1 {
                let middle = before + (after - before) / 2;
                if east(&offset(middle)) == east(&last) { before = middle } else { after = middle }
            }
            if changes.try_push((after, last, next)).is_err() {
                break;
            }
        }
        last = next;
    }
    let mut text = Posix::new();
    let named = |text: &mut Posix, offset: &TzOffset| {
        let abbreviation = offset.abbreviation().filter(|name| {
            name.len() >= 3
                && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"+-".contains(&byte))
        });
        if let Some(name) = abbreviation {
            write!(text, "<{name}>").unwrap_or_default();
        } else {
            let (sign, minutes) =
                (if east(offset) < 0 { '-' } else { '+' }, east(offset).abs() / 60);
            write!(text, "<{sign}{:02}{:02}>", minutes / 60, minutes % 60).unwrap_or_default();
        }
        posix_offset(text, east(offset));
    };
    let [(on, standard, daylight), (off, _, _)] = match changes.as_slice() {
        [one, two] if east(&one.1) == east(&two.2) => {
            let (into, out) = if east(&one.2) > east(&one.1) { (one, two) } else { (two, one) };
            [*into, *out]
        }
        _ => {
            named(&mut text, &offset(now.timestamp()));
            return text;
        }
    };
    named(&mut text, &standard);
    named(&mut text, &daylight);
    for (at, before) in [(on, standard), (off, daylight)] {
        let local = DateTime::from_timestamp(at + east(&before), 0).unwrap_or_default().naive_utc();
        let next = NaiveDate::from_ymd_opt(local.year(), local.month(), 1)
            .and_then(|day| day.checked_add_months(Months::new(1)))
            .and_then(|day| day.pred_opt())
            .map_or(31, |day| day.day());
        let day = local.day();
        let week = if day + 7 > next { 5 } else { (day - 1) / 7 + 1 };
        let weekday = local.weekday().num_days_from_sunday();
        let (hour, minute, second) = (local.hour(), local.minute(), local.second());
        write!(text, ",M{}.{week}.{weekday}/{hour:02}:{minute:02}:{second:02}", local.month())
            .unwrap_or_default();
    }
    text
}

fn posix_offset(text: &mut Posix, east: i64) {
    let (sign, west) = (if east > 0 { '-' } else { '+' }, east.abs());
    write!(text, "{sign}{:02}:{:02}:{:02}", west / 3600, west / 60 % 60, west % 60)
        .unwrap_or_default();
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::{JavaZone, posix};

    fn id(name: &str) -> Option<String> {
        JavaZone::named(name).map(|zone| zone.id.to_string())
    }

    #[test]
    fn custom_zone_ids_parse_like_java() {
        for (name, java) in [
            ("GMT+5", Some("GMT+05:00")),
            ("GMT+5:30", Some("GMT+05:30")),
            ("GMT+0530", Some("GMT+05:30")),
            ("GMT+123", Some("GMT+01:23")),
            ("GMT+005", Some("GMT+00:05")),
            ("GMT+2359", Some("GMT+23:59")),
            ("GMT+0", Some("GMT+00:00")),
            ("GMT-0", Some("GMT-00:00")),
            ("GMT-0000", Some("GMT-00:00")),
            ("GMT+00:00:00", Some("GMT+00:00")),
            ("GMT+5:30:15", Some("GMT+05:30:15")),
            ("GMT-1:00:00", Some("GMT-01:00")),
            ("GMT0", Some("GMT0")),
            ("Etc/GMT+0", Some("Etc/GMT+0")),
            ("IST", Some("IST")),
            ("SystemV/EST5EDT", Some("SystemV/EST5EDT")),
            ("GMT+:30", None),
            ("GMT+24", None),
            ("GMT+5:3", None),
            ("GMT+00530", None),
            ("GMT+5:", None),
            ("GMT+1:2:3", None),
            ("GMT+", None),
            ("GMT+5:300", None),
            ("GMT+005:30", None),
            ("GMT+2360", None),
            ("GMT-0:0", None),
            ("GMT+05:30:60", None),
            ("GMT+0530:00", None),
            ("GMT+5:30:00:00", None),
            ("gmt+5", None),
            ("GMT+\u{665}", None),
            ("UTC+5", None),
            ("posix/IST", None),
            ("GMT +5", None),
        ] {
            assert_eq!(id(name).as_deref(), java, "{name}");
        }
    }

    #[test]
    fn sessions_get_posix_rules_of_the_year() {
        let now = Utc.with_ymd_and_hms(2025, 6, 1, 0, 0, 0).single().unwrap_or_default();
        for (zone, text) in [
            ("America/New_York", "<EST>+05:00:00<EDT>+04:00:00,M3.2.0/02:00:00,M11.1.0/02:00:00"),
            ("Europe/Berlin", "<CET>-01:00:00<CEST>-02:00:00,M3.5.0/02:00:00,M10.5.0/03:00:00"),
            ("Australia/Sydney", "<AEST>-10:00:00<AEDT>-11:00:00,M10.1.0/02:00:00,M4.1.0/03:00:00"),
            (
                "Australia/Lord_Howe",
                "<+1030>-10:30:00<+1100>-11:00:00,M10.1.0/02:00:00,M4.1.0/02:00:00",
            ),
            ("Asia/Kolkata", "<IST>-05:30:00"),
            ("America/Sao_Paulo", "<-0300>+03:00:00"),
        ] {
            let zone = zone.parse().unwrap_or(chrono_tz::UTC);
            assert_eq!(posix(zone, now).as_str(), text, "{zone:?}");
        }
        let zone = JavaZone::named("SystemV/PST8PDT").map(|zone| zone.posix(now));
        assert_eq!(zone.as_deref(), Some("<PST>+08:00:00<PDT>,M4.5.0,M10.5.0"));
        let zone = JavaZone::named("GMT+5:30").map(|zone| zone.posix(now));
        assert_eq!(zone.as_deref(), Some("GMT-05:30"));
        let zone = JavaZone::named("GMT+5:30:15").map(|zone| zone.posix(now));
        assert_eq!(zone.as_deref(), Some("GMT-05:30"));
        let zone = JavaZone::named("GMT-0").map(|zone| zone.posix(now));
        assert_eq!(zone.as_deref(), Some("GMT+00:00"));
    }
}
