use std::fmt::{Display, Formatter, Result as Formatted, Write as _};
use std::io::Write;
use std::str::FromStr;
use std::sync::LazyLock;

use arrayvec::ArrayVec;
use chrono::{
    DateTime, Datelike, Duration, FixedOffset, LocalResult, NaiveDateTime, NaiveTime, Offset,
    TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;
use regex::Regex;
use rivule_config::java_split;
use rivule_core::{Form, JavaDate, Schema, serialize_text};
use serde::ser::Error as _;
use serde::{Deserialize, Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;

use super::Error;

const ZONED: &str = "io.debezium.time.ZonedTimestamp";
const UNSUPPORTED: [&str; 6] = [
    "io.debezium.time.Date",
    "io.debezium.time.MicroTime",
    "io.debezium.time.NanoTime",
    "io.debezium.time.Time",
    "org.apache.kafka.connect.data.Date",
    "org.apache.kafka.connect.data.Time",
];
const TEXT: usize = 64;

static LIST: LazyLock<Option<Regex>> = LazyLock::new(|| {
    let name = r#"[".A-Za-z0-9_\t\n\x0B\x0C\r -]+"#;
    Regex::new(&format!(r"^\[(source|topic|{name}):({name}(?::{name})?(?:,|\]$))+$")).ok()
});
static OFFSET: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"^[+-][0-9]{2}:[0-9]{2}(:[0-9]{2})?$").ok());

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "converted.timezone", default)]
    zone: String,
    #[serde(rename = "include.list")]
    include: Option<String>,
    #[serde(rename = "exclude.list")]
    exclude: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Zone {
    Fixed(FixedOffset),
    Named(Tz),
    Unusable(Refusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("Unknown time-zone ID: {0}")]
    Unknown(&'static str),
    #[error("Zone offset hours not in valid range: value {0} is not in the range -18 to 18")]
    Hours(i32),
    #[error("Zone offset minutes not in valid range: value {0} is not in the range -59 to 59")]
    Minutes(i32),
    #[error("Zone offset seconds not in valid range: value {0} is not in the range -59 to 59")]
    Seconds(i32),
    #[error("Zone offset not in valid range: -18:00 to +18:00")]
    Range,
}

const LEGACY: [&str; 28] = [
    "ACT", "AET", "AGT", "ART", "AST", "BET", "BST", "CAT", "CNT", "CST", "CTT", "EAT", "ECT",
    "EST", "HST", "IET", "IST", "JST", "MIT", "MST", "NET", "NST", "PLT", "PNT", "PRT", "PST",
    "SST", "VST",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Zoned,
    ZonedTime,
    Milli,
    Date,
    Micro,
    Nano,
    EpochMilli,
    EpochMicro,
    EpochNano,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shift {
    pub zone: Zone,
    pub unit: Unit,
}

type Rules = Vec<(Option<Box<str>>, Vec<Box<str>>)>;

#[derive(Debug, Default)]
struct Lists {
    topics: Rules,
    tables: Rules,
    plain: Rules,
}

#[derive(Debug)]
enum Mode {
    All,
    Include(Lists),
    Exclude(Lists),
}

#[derive(Debug)]
pub struct Converter {
    zone: Zone,
    mode: Mode,
}

#[derive(Debug, Default)]
pub struct Shifts {
    pub before: Vec<(usize, Shift)>,
    pub after: Vec<(usize, Shift)>,
    pub source: Vec<(Box<str>, Shift)>,
    pub skipped: Vec<(usize, Box<str>, &'static str)>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pick<'a> {
    Nothing,
    All,
    Include(&'a [Box<str>]),
    Exclude(&'a [Box<str>]),
}

fn list(text: Option<&str>) -> Vec<&str> {
    text.map_or_else(Vec::new, |text| java_split(text, ',').map(str::trim).collect())
}

fn valid(items: &[&str], name: &'static str) -> Result<(), Error> {
    if items.is_empty() {
        return Ok(());
    }
    let text = format!("[{}]", items.join(", "));
    if !LIST.as_ref().is_some_and(|list| list.is_match(&text)) {
        return Err(Error::Timezone(name));
    }
    Ok(())
}

impl Zone {
    fn parse(text: &str) -> Option<Self> {
        if OFFSET.as_ref().is_some_and(|offset| offset.is_match(text)) {
            let sign = if text.starts_with('-') { -1 } else { 1 };
            let mut parts = text[1..].split(':').map(|part| part.parse::<i32>().unwrap_or(0));
            let (hours, minutes) = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
            let seconds = parts.next().unwrap_or(0);
            let refusal = match (hours, minutes, seconds) {
                (19.., _, _) => Some(Refusal::Hours(sign * hours)),
                (_, 60.., _) => Some(Refusal::Minutes(sign * minutes)),
                (_, _, 60..) => Some(Refusal::Seconds(sign * seconds)),
                (18, 1.., _) | (18, _, 1..) => Some(Refusal::Range),
                _ => None,
            };
            if let Some(refusal) = refusal {
                return Some(Self::Unusable(refusal));
            }
            let total = hours * 3600 + minutes * 60 + seconds;
            return FixedOffset::east_opt(sign * total).map(Self::Fixed);
        }
        if let Some(&legacy) = LEGACY.iter().find(|&&legacy| legacy == text) {
            return Some(Self::Unusable(Refusal::Unknown(legacy)));
        }
        Tz::from_str(text).ok().map(Self::Named)
    }

    fn local(self, local: NaiveDateTime) -> Result<i64, Refusal> {
        Ok(match self {
            Self::Fixed(offset) => offset.local_minus_utc().into(),
            Self::Named(zone) => match zone.offset_from_local_datetime(&local) {
                LocalResult::Single(offset) | LocalResult::Ambiguous(offset, _) => {
                    offset.fix().local_minus_utc().into()
                }
                LocalResult::None => zone
                    .offset_from_utc_datetime(&(local - Duration::days(1)))
                    .fix()
                    .local_minus_utc()
                    .into(),
            },
            Self::Unusable(refusal) => return Err(refusal),
        })
    }

    fn instant(self, at: NaiveDateTime) -> Result<i64, Refusal> {
        Ok(match self {
            Self::Fixed(offset) => offset.local_minus_utc().into(),
            Self::Named(zone) => zone.offset_from_utc_datetime(&at).fix().local_minus_utc().into(),
            Self::Unusable(refusal) => return Err(refusal),
        })
    }
}

fn lookup<'a>(rules: &'a Rules, name: Option<&str>) -> Option<&'a [Box<str>]> {
    rules.iter().find(|(key, _)| key.as_deref() == name).map(|(_, fields)| &fields[..])
}

impl Converter {
    pub fn new(settings: &Settings) -> Result<Self, Error> {
        let name = settings.zone.trim();
        if name.is_empty() {
            return Err(Error::Timezone("converted.timezone"));
        }
        let include = list(settings.include.as_deref());
        let exclude = list(settings.exclude.as_deref());
        if include.is_empty() {
            valid(&exclude, "exclude.list")?;
        } else {
            valid(&include, "include.list")?;
        }
        let zone = Zone::parse(name).ok_or(Error::Timezone("converted.timezone"))?;
        if !include.is_empty() && !exclude.is_empty() {
            return Err(Error::TimezoneLists);
        }
        let mode = match (include.is_empty(), exclude.is_empty()) {
            (false, _) => Mode::Include(Self::lists(&include)),
            (_, false) => Mode::Exclude(Self::lists(&exclude)),
            _ => Mode::All,
        };
        Ok(Self { zone, mode })
    }

    fn lists(items: &[&str]) -> Lists {
        let mut lists = Lists::default();
        let mut prefix: Option<&str> = None;
        for item in items {
            let parts = list_parts(item);
            let (own, name, field) = match parts.as_slice() {
                [name] => (None, Some(*name), None),
                [first, name, rest @ ..]
                    if first.eq_ignore_ascii_case("source")
                        || first.eq_ignore_ascii_case("topic") =>
                {
                    (Some(*first), Some(*name), rest.first().copied())
                }
                [name, field] | [name, field, _] => (None, Some(*name), Some(*field)),
                _ => (None, None, None),
            };
            if own.is_some() {
                prefix = own;
            }
            let rules = match prefix {
                Some("topic") => &mut lists.topics,
                Some("source") => &mut lists.tables,
                _ => &mut lists.plain,
            };
            let key = name.map(Into::into);
            let at = rules.iter().position(|(existing, _)| *existing == key);
            let at = at.unwrap_or_else(|| {
                rules.push((key, Vec::new()));
                rules.len() - 1
            });
            if let Some(field) = field {
                rules[at].1.push(field.into());
            }
        }
        lists
    }

    fn pick<'a>(&'a self, topic: &str, table: Option<&str>) -> Pick<'a> {
        let find = |lists: &'a Lists| {
            lookup(&lists.topics, Some(topic))
                .or_else(|| lookup(&lists.tables, table))
                .or_else(|| lookup(&lists.plain, Some(topic)))
                .or_else(|| lookup(&lists.plain, table))
        };
        match &self.mode {
            Mode::All => Pick::All,
            Mode::Include(lists) => match find(lists) {
                Some([]) => Pick::All,
                Some(fields) => Pick::Include(fields),
                None => Pick::Nothing,
            },
            Mode::Exclude(lists) => match find(lists) {
                None => Pick::All,
                Some([]) => Pick::Nothing,
                Some(fields) => Pick::Exclude(fields),
            },
        }
    }

    pub fn shifts(
        &self,
        topic: &str,
        table: Option<&str>,
        row: &Schema<'_>,
        source: &Schema<'_>,
    ) -> Shifts {
        let pick = self.pick(topic, table);
        let mut shifts = Shifts::default();
        if pick == Pick::Nothing {
            return shifts;
        }
        let fields: &[Box<str>] = match pick {
            Pick::Include(fields) | Pick::Exclude(fields) => fields,
            Pick::All | Pick::Nothing => &[],
        };
        let side = |prefix: &str, name: &str| {
            fields.iter().any(|field| {
                let sided =
                    ["source.", "before.", "after."].iter().any(|side| field.starts_with(side));
                field.strip_prefix(prefix).and_then(|rest| rest.strip_prefix('.')) == Some(name)
                    || (prefix != "source" && !sided && **field == *name)
            })
        };
        let listed = |prefix: &str| {
            fields
                .iter()
                .any(|field| field.strip_prefix(prefix).is_some_and(|rest| rest.starts_with('.')))
        };
        let chosen = |prefix: &str, name: &str| match pick {
            Pick::All => true,
            Pick::Include(_) => side(prefix, name),
            Pick::Exclude(_) => !side(prefix, name),
            Pick::Nothing => false,
        };
        for (side, prefix) in ["before", "after"].into_iter().enumerate() {
            for (at, field) in row.fields.iter().flatten().enumerate() {
                if !chosen(prefix, &field.name) {
                    continue;
                }
                let schema = field.schema.as_ref();
                if let Some(logical) = unsupported(schema) {
                    shifts.skipped.push((side, field.name.as_ref().into(), logical));
                } else if let Some(unit) = self.unit(schema, &field.name, false) {
                    let list = if side == 0 { &mut shifts.before } else { &mut shifts.after };
                    list.push((at, Shift { zone: self.zone, unit }));
                }
            }
        }
        if !matches!(pick, Pick::All) && listed("source") {
            for field in source.fields.iter().flatten() {
                if !chosen("source", &field.name) {
                    continue;
                }
                let schema = field.schema.as_ref();
                if let Some(logical) = unsupported(schema) {
                    shifts.skipped.push((2, field.name.as_ref().into(), logical));
                } else if let Some(unit) = self.unit(schema, &field.name, true) {
                    let shift = Shift { zone: self.zone, unit };
                    shifts.source.push((field.name.as_ref().into(), shift));
                }
            }
        }
        shifts
    }

    fn unit(&self, schema: &Schema<'_>, name: &str, source: bool) -> Option<Unit> {
        let unit = match (schema.name.as_deref(), name) {
            (Some(ZONED), _) => Unit::Zoned,
            (Some("io.debezium.time.ZonedTime"), _) => Unit::ZonedTime,
            (Some("io.debezium.time.MicroTimestamp"), _) => Unit::Micro,
            (Some("io.debezium.time.NanoTimestamp"), _) => Unit::Nano,
            (Some("io.debezium.time.Timestamp"), _) => Unit::Milli,
            (Some("org.apache.kafka.connect.data.Timestamp"), _) => Unit::Date,
            (None, "ts_ms") if source => Unit::EpochMilli,
            (None, "ts_us") if source => Unit::EpochMicro,
            (None, "ts_ns") if source => Unit::EpochNano,
            _ => return None,
        };
        Some(unit)
    }
}

fn unsupported(schema: &Schema<'_>) -> Option<&'static str> {
    let name = schema.name.as_deref()?;
    UNSUPPORTED.into_iter().find(|logical| *logical == name)
}

fn list_parts(item: &str) -> Vec<&str> {
    let mut parts = item.split(':').collect::<Vec<_>>();
    while parts.last().is_some_and(|part| part.is_empty()) {
        parts.pop();
    }
    if parts.len() > 3 { Vec::new() } else { parts }
}

pub enum Captured {
    Int(i64),
    Text(ArrayVec<u8, TEXT>),
    Nothing,
}

struct Capture;

#[derive(Debug)]
struct Missed;

impl Display for Missed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("not a time value")
    }
}

impl std::error::Error for Missed {}

impl serde::ser::Error for Missed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

impl Serializer for Capture {
    type Ok = Captured;
    type Error = Missed;

    serializer_unsupported! {
        err = (Missed);
        bool i8 i16 u8 u16 u32 u64 f32 f64 char bytes unit_struct unit_variant newtype_variant seq
        tuple tuple_struct tuple_variant map struct struct_variant i128 u128
    }

    fn serialize_i32(self, value: i32) -> Result<Captured, Missed> {
        Ok(Captured::Int(value.into()))
    }

    fn serialize_i64(self, value: i64) -> Result<Captured, Missed> {
        Ok(Captured::Int(value))
    }

    fn serialize_str(self, text: &str) -> Result<Captured, Missed> {
        self.collect_str(text)
    }

    fn collect_str<T: Display + ?Sized>(self, value: &T) -> Result<Captured, Missed> {
        let mut text = ArrayVec::new();
        write!(text, "{value}").map_err(|_| Missed)?;
        Ok(Captured::Text(text))
    }

    fn serialize_none(self) -> Result<Captured, Missed> {
        Ok(Captured::Nothing)
    }

    fn serialize_unit(self) -> Result<Captured, Missed> {
        Ok(Captured::Nothing)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Captured, Missed> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Captured, Missed> {
        value.serialize(self)
    }
}

struct Moment(DateTime<FixedOffset>);

struct Clock(NaiveTime, i32);

fn offset(f: &mut Formatter<'_>, seconds: i32) -> Formatted {
    if seconds == 0 {
        return f.write_char('Z');
    }
    let (sign, seconds) = if seconds < 0 { ('-', -seconds) } else { ('+', seconds) };
    write!(f, "{sign}{:02}:{:02}", seconds / 3600, seconds / 60 % 60)?;
    if seconds % 60 != 0 {
        write!(f, ":{:02}", seconds % 60)?;
    }
    Ok(())
}

fn clock(f: &mut Formatter<'_>, time: NaiveTime) -> Formatted {
    write!(f, "{:02}:{:02}:{:02}", time.hour(), time.minute(), time.second())?;
    let mut nanos = time.nanosecond() % 1_000_000_000;
    if nanos == 0 {
        return Ok(());
    }
    let mut width = 9;
    while nanos.is_multiple_of(10) {
        nanos /= 10;
        width -= 1;
    }
    write!(f, ".{nanos:0width$}")
}

impl Display for Moment {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let local = self.0.naive_local();
        let year = local.year();
        match year {
            10000.. => write!(f, "+{year}")?,
            0..=9999 => write!(f, "{year:04}")?,
            _ => write!(f, "-{:04}", -year)?,
        }
        write!(f, "-{:02}-{:02}T", local.month(), local.day())?;
        clock(f, local.time())?;
        offset(f, self.0.offset().local_minus_utc())
    }
}

impl Display for Clock {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        clock(f, self.0)?;
        offset(f, self.1)
    }
}

impl Shift {
    pub fn write<T: Serialize + ?Sized, S: Serializer>(
        self,
        value: &T,
        form: Form,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let captured = value.serialize(Capture).map_err(S::Error::custom)?;
        let failed = || S::Error::custom("TimezoneConverter cannot convert a value");
        match (self.unit, captured) {
            (_, Captured::Nothing) => serializer.serialize_none(),
            _ if let Zone::Unusable(refusal) = self.zone => Err(S::Error::custom(refusal)),
            (Unit::Zoned, Captured::Text(text)) => {
                let text = str::from_utf8(&text).map_err(|_| failed())?;
                let moment = DateTime::<FixedOffset>::from_str(text).map_err(|_| failed())?;
                let seconds = self.zone.local(moment.naive_local()).map_err(S::Error::custom)?;
                let target = FixedOffset::east_opt(i32::try_from(seconds).map_err(|_| failed())?)
                    .ok_or_else(failed)?;
                serialize_text(&Moment(moment.with_timezone(&target)), serializer)
            }
            (Unit::ZonedTime, Captured::Text(text)) => {
                let text = str::from_utf8(&text).map_err(|_| failed())?;
                let (time, original) = parse_time(text).ok_or_else(failed)?;
                let now = self.zone.instant(Utc::now().naive_utc()).map_err(S::Error::custom)?;
                let now = i32::try_from(now).map_err(|_| failed())?;
                let shifted =
                    time.overflowing_add_signed(Duration::seconds(i64::from(now - original))).0;
                serialize_text(&Clock(shifted, now), serializer)
            }
            (unit, Captured::Int(value)) => {
                let scale = match unit {
                    Unit::Milli | Unit::Date | Unit::EpochMilli => 1_000,
                    Unit::Micro | Unit::EpochMicro => 1_000_000,
                    _ => 1_000_000_000,
                };
                let (first, last) = (NaiveDateTime::MIN, NaiveDateTime::MAX);
                let range = first.and_utc().timestamp()..=last.and_utc().timestamp();
                let seconds = value.div_euclid(scale).clamp(*range.start(), *range.end());
                let at = DateTime::from_timestamp(seconds, 0).ok_or_else(failed)?.naive_utc();
                let shifted = match unit {
                    Unit::EpochMilli | Unit::EpochMicro | Unit::EpochNano => value.wrapping_add(
                        self.zone.instant(at).map_err(S::Error::custom)?.wrapping_mul(scale),
                    ),
                    _ => value.wrapping_sub(
                        self.zone.local(at).map_err(S::Error::custom)?.wrapping_mul(scale),
                    ),
                };
                match (unit, form) {
                    (Unit::Date, Form::String) => {
                        JavaDate::millis(shifted, form).serialize(serializer)
                    }
                    _ => serializer.serialize_i64(shifted),
                }
            }
            _ => Err(failed()),
        }
    }
}

fn parse_time(text: &str) -> Option<(NaiveTime, i32)> {
    let (time, seconds) = if let Some(time) = text.strip_suffix('Z') {
        (time, 0)
    } else {
        let at = text.rfind(['+', '-'])?;
        let (time, zone) = text.split_at(at);
        let sign = if zone.starts_with('-') { -1 } else { 1 };
        let mut parts = zone[1..].split(':').map(|part| part.parse::<i32>().ok());
        let seconds =
            parts.next()?? * 3600 + parts.next()?? * 60 + parts.next().flatten().unwrap_or(0);
        (time, sign * seconds)
    };
    Some((NaiveTime::parse_from_str(time, "%H:%M:%S%.f").ok()?, seconds))
}

#[cfg(test)]
mod tests {
    use rivule_core::{Form, JavaDate, Schema, Type};
    use serde::{Serialize, Serializer};
    use serde_json::{Value, json};

    use super::{Converter, Settings, Shift, Unit, Zone};

    #[test]
    fn unsupported_types_are_kept_for_each_side_in_java_order() -> Result<(), crate::Error> {
        let settings = Settings {
            _type: String::new(),
            zone: "UTC".into(),
            include: Some("t.a:after.d,t.a:t,t.a:ts".into()),
            exclude: None,
        };
        let converter = Converter::new(&settings)?;
        let row = Schema::from(Type::Struct)
            .field("d", Schema::logical(Type::Int32, "io.debezium.time.Date"))
            .field("ts", Schema::logical(Type::Int64, "io.debezium.time.MicroTimestamp"))
            .field("t", Schema::logical(Type::Int64, "io.debezium.time.MicroTime"));
        let shifts = converter.shifts("t.a", Some("a"), &row, &Schema::from(Type::Struct));
        let skipped =
            shifts.skipped.iter().map(|(side, field, logical)| (*side, &**field, *logical));
        let expected = [
            (0, "t", "io.debezium.time.MicroTime"),
            (1, "d", "io.debezium.time.Date"),
            (1, "t", "io.debezium.time.MicroTime"),
        ];
        assert_eq!(skipped.collect::<Vec<_>>(), expected);
        assert_eq!((shifts.before.len(), shifts.after.len()), (1, 1));
        Ok(())
    }

    struct Shifted(Shift, i64, Form);

    impl Serialize for Shifted {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.write(&self.1, self.2, serializer)
        }
    }

    #[test]
    fn shifted_connect_timestamps_print_as_java_dates_in_simplestring() {
        let zone = Zone::parse("+02:00").unwrap_or(Zone::Named(chrono_tz::UTC));
        let shifted =
            |unit, form| serde_json::to_value(Shifted(Shift { zone, unit }, 0, form)).ok();
        let date = Value::from(JavaDate::millis(-7_200_000, Form::String).to_string());
        assert_eq!(shifted(Unit::Date, Form::String), Some(date));
        assert_eq!(shifted(Unit::Date, Form::TEXT), Some(json!(-7_200_000)));
        assert_eq!(shifted(Unit::Milli, Form::String), Some(json!(-7_200_000)));
    }

    #[test]
    fn zones_only_java_knows_fail_when_used() {
        let at = chrono::NaiveDateTime::default();
        let refused = |text: &str| match Zone::parse(text) {
            Some(Zone::Unusable(refusal)) => Some(refusal.to_string()),
            _ => None,
        };
        let cases = [
            ("PST", "Unknown time-zone ID: PST"),
            ("EST", "Unknown time-zone ID: EST"),
            (
                "+19:00",
                "Zone offset hours not in valid range: value 19 is not in the range -18 to 18",
            ),
            (
                "-99:00",
                "Zone offset hours not in valid range: value -99 is not in the range -18 to 18",
            ),
            (
                "-05:60",
                "Zone offset minutes not in valid range: value -60 is not in the range -59 to 59",
            ),
            (
                "+05:00:75",
                "Zone offset seconds not in valid range: value 75 is not in the range -59 to 59",
            ),
            ("+18:00:01", "Zone offset not in valid range: -18:00 to +18:00"),
            ("-18:30", "Zone offset not in valid range: -18:00 to +18:00"),
        ];
        for (text, message) in cases {
            assert_eq!(refused(text).as_deref(), Some(message), "{text}");
        }
        assert_eq!(Zone::parse("-18:00").map(|zone| zone.local(at)), Some(Ok(-64800)));
        assert_eq!(Zone::parse("+02:00").map(|zone| zone.local(at)), Some(Ok(7200)));
        assert_eq!(Zone::parse("Nowhere/Else"), None);
    }
}
