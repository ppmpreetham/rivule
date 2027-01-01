use std::cmp::Ordering;
use std::fmt::{self, Display, Formatter, Write};
use std::mem::take;

use regex::{Captures, Regex};
use rivule_core::{JavaReal, Operation};

use super::metrics::{Common, Count, Meters, Phase, Progress, now};

const MAP: &str = "java.util.Map<java.lang.String, java.lang.Long>";
const ROWS: &str = "RowsScanned";
const ACTIVITY: [(&str, Operation); 4] = [
    ("NumberOfCreateEventsSeen", Operation::Create),
    ("NumberOfUpdateEventsSeen", Operation::Update),
    ("NumberOfDeleteEventsSeen", Operation::Delete),
    ("NumberOfTruncateEventsSeen", Operation::Truncate),
];

struct Rule {
    pattern: &'static str,
    name: &'static str,
    labels: &'static [(&'static str, &'static str)],
}

const RULES: [Rule; 5] = [
    Rule {
        pattern: "debezium.([^:]+)<type=connector-metrics, context=([^,]+), server=([^,]+), key=([^>]+)><>RowsScanned",
        name: "debezium_metrics_RowsScanned",
        labels: &[("plugin", "${1}"), ("name", "${3}"), ("context", "${2}"), ("table", "${4}")],
    },
    Rule {
        pattern: "debezium.([^:]+)<type=connector-metrics, server=([^,]+), task=([^,]+), context=([^,]+), database=([^>]+)>([^:]+)",
        name: "debezium_metrics_${6}",
        labels: &[
            ("plugin", "${1}"),
            ("name", "${2}"),
            ("task", "${3}"),
            ("context", "${4}"),
            ("database", "${5}"),
        ],
    },
    Rule {
        pattern: "debezium.([^:]+)<type=connector-metrics, server=([^,]+), task=([^,]+), context=([^>]+)>([^:]+)",
        name: "debezium_metrics_${5}",
        labels: &[("plugin", "${1}"), ("name", "${2}"), ("task", "${3}"), ("context", "${4}")],
    },
    Rule {
        pattern: "debezium.([^:]+)<type=connector-metrics, context=([^,]+), server=([^,]+), task=([^>]+)>([^:]+)",
        name: "debezium_metrics_${5}",
        labels: &[("plugin", "${1}"), ("name", "${3}"), ("task", "${4}"), ("context", "${2}")],
    },
    Rule {
        pattern: "debezium.([^:]+)<type=connector-metrics, context=([^,]+), server=([^>]+)>([^:]+)",
        name: "debezium_metrics_${4}",
        labels: &[("plugin", "${1}"), ("name", "${3}"), ("context", "${2}")],
    },
];

#[derive(Clone, Copy)]
enum Reading {
    Count(Count),
    SinceLast,
    QueueTotal,
    QueueRemaining,
    QueueBytesMax,
    QueueBytes,
    Tables,
    Remaining,
    Phase(Phase),
    Skipped,
    Duration,
    Paused,
    Connected,
    Behind,
    Transactions,
    Unchanged,
    LagMin,
    LagMax,
    LagAverage,
    Quantile(f64),
    Messages,
}

const COMMON: [(&str, Reading); 12] = [
    ("MilliSecondsSinceLastEvent", Reading::SinceLast),
    ("TotalNumberOfEventsSeen", Reading::Count(Count::Total)),
    ("TotalNumberOfCreateEventsSeen", Reading::Count(Count::Create)),
    ("TotalNumberOfUpdateEventsSeen", Reading::Count(Count::Update)),
    ("TotalNumberOfDeleteEventsSeen", Reading::Count(Count::Delete)),
    ("TotalNumberOfReadEventsSeen", Reading::Count(Count::Read)),
    ("NumberOfEventsFiltered", Reading::Count(Count::Filtered)),
    ("NumberOfErroneousEvents", Reading::Count(Count::Erroneous)),
    ("QueueTotalCapacity", Reading::QueueTotal),
    ("QueueRemainingCapacity", Reading::QueueRemaining),
    ("MaxQueueSizeInBytes", Reading::QueueBytesMax),
    ("CurrentQueueSizeInBytes", Reading::QueueBytes),
];

const SNAPSHOT: [(&str, Reading); 9] = [
    ("TotalTableCount", Reading::Tables),
    ("RemainingTableCount", Reading::Remaining),
    ("SnapshotRunning", Reading::Phase(Phase::Running)),
    ("SnapshotPaused", Reading::Phase(Phase::Paused)),
    ("SnapshotCompleted", Reading::Phase(Phase::Completed)),
    ("SnapshotAborted", Reading::Phase(Phase::Aborted)),
    ("SnapshotSkipped", Reading::Skipped),
    ("SnapshotDurationInSeconds", Reading::Duration),
    ("SnapshotPausedDurationInSeconds", Reading::Paused),
];

const STREAMING: [(&str, Reading); 11] = [
    ("Connected", Reading::Connected),
    ("MilliSecondsBehindSource", Reading::Behind),
    ("NumberOfCommittedTransactions", Reading::Transactions),
    ("NumberOfUnchangedEventsSkipped", Reading::Unchanged),
    ("MilliSecondsBehindSourceMinValue", Reading::LagMin),
    ("MilliSecondsBehindSourceMaxValue", Reading::LagMax),
    ("MilliSecondsBehindSourceAverageValue", Reading::LagAverage),
    ("MilliSecondsBehindSourceP50", Reading::Quantile(0.5)),
    ("MilliSecondsBehindSourceP95", Reading::Quantile(0.95)),
    ("MilliSecondsBehindSourceP99", Reading::Quantile(0.99)),
    ("TotalNumberOfLogicalMessageEventsSeen", Reading::Messages),
];

#[derive(Clone, Copy)]
enum Bean {
    Snapshot,
    Streaming,
}

impl Bean {
    const fn context(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Streaming => "streaming",
        }
    }

    const fn common(self, meters: &Meters) -> &Common {
        match self {
            Self::Snapshot => &meters.snapshot.common,
            Self::Streaming => &meters.streaming.common,
        }
    }

    const fn own(self) -> &'static [(&'static str, Reading)] {
        match self {
            Self::Snapshot => &SNAPSHOT,
            Self::Streaming => &STREAMING,
        }
    }
}

#[derive(Clone, Copy)]
enum Value {
    Whole(i64),
    Flag(bool),
    Real(f64),
}

impl Value {
    fn whole(value: u64) -> Self {
        Self::Whole(i64::try_from(value).unwrap_or(i64::MAX))
    }

    const fn number(self) -> f64 {
        match self {
            Self::Whole(value) => value as f64,
            Self::Flag(value) => {
                if value {
                    1.0
                } else {
                    0.0
                }
            }
            Self::Real(value) => value,
        }
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Whole(value) => write!(f, "{value}"),
            Self::Flag(value) => write!(f, "{value}"),
            Self::Real(value) => write!(f, "{}", JavaReal(*value)),
        }
    }
}

fn read(reading: Reading, meters: &Meters, bean: Bean, now: i64) -> Option<Value> {
    let (snapshot, streaming) = (&meters.snapshot, &meters.streaming);
    let tables = |counted: fn(&Progress) -> bool| {
        snapshot.with_tables(|tables| tables.values().filter(|table| counted(table)).count())
    };
    let value = match reading {
        Reading::Count(count) => Value::whole(bean.common(meters).count(count)),
        Reading::SinceLast => Value::Whole(bean.common(meters).since(now)),
        Reading::QueueTotal => Value::Whole(i64::from(meters.capacity)),
        Reading::QueueRemaining => Value::Whole(meters.remaining()),
        Reading::QueueBytesMax => Value::Whole(meters.max_bytes),
        Reading::QueueBytes => Value::Whole(meters.queued_bytes()),
        Reading::Tables => Value::whole(tables(|table| table.captured) as u64),
        Reading::Remaining => Value::whole(tables(|table| table.remaining) as u64),
        Reading::Phase(phase) => Value::Flag(snapshot.is(phase)),
        Reading::Skipped => Value::Flag(snapshot.is_skipped()),
        Reading::Duration => Value::Whole(snapshot.duration(now)),
        Reading::Paused => Value::Whole(snapshot.paused_duration()),
        Reading::Connected => Value::Flag(streaming.is_connected()),
        Reading::Behind => Value::Whole(streaming.lag.last().unwrap_or(-1)),
        Reading::Transactions => Value::whole(streaming.transactions()),
        Reading::Unchanged => Value::Whole(streaming.unchanged()),
        Reading::LagMin => Value::Whole(streaming.lag.min()?),
        Reading::LagMax => Value::Whole(streaming.lag.max()?),
        Reading::LagAverage => Value::Real(streaming.lag.average()?),
        Reading::Quantile(quantile) => Value::Real(streaming.lag.quantile(quantile)?),
        Reading::Messages => Value::whole(streaming.messages()),
    };
    Some(value)
}

struct Point {
    name: String,
    help: String,
    labels: Vec<(String, String)>,
    value: f64,
}

fn safe_name(name: &str) -> String {
    let mut safe = String::with_capacity(name.len() + 1);
    if name.starts_with(|char: char| char.is_ascii_digit()) {
        safe.push('_');
    }
    for char in name.chars() {
        let legal = char.is_ascii_alphanumeric() || char == ':';
        if legal {
            safe.push(char);
        } else if !safe.ends_with('_') {
            safe.push('_');
        }
    }
    safe
}

fn expand(captures: &Captures<'_>, template: &str) -> String {
    let mut out = String::new();
    captures.expand(template, &mut out);
    out
}

fn compare(left: &Point, right: &Point) -> Ordering {
    let (left, right) = (&left.labels, &right.labels);
    let names = left.iter().map(|(name, _)| name).cmp(right.iter().map(|(name, _)| name));
    names
        .then_with(|| left.iter().map(|(_, value)| value).cmp(right.iter().map(|(_, value)| value)))
}

fn escaped(text: &str, quotes: bool, out: &mut String) {
    for char in text.chars() {
        match char {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' if quotes => out.push_str("\\\""),
            _ => out.push(char),
        }
    }
}

pub struct Exposition(Vec<(Regex, &'static Rule)>);

impl Exposition {
    pub fn new() -> Result<Self, regex::Error> {
        let compiled = RULES.iter().map(|rule| {
            Regex::new(&format!("^.*(?:{}).*$", rule.pattern)).map(|pattern| (pattern, rule))
        });
        compiled.collect::<Result<_, _>>().map(Self)
    }

    fn point(&self, bean: &str, attribute: &str, description: &str, value: Value) -> Option<Point> {
        let subject = format!("{bean}<>{attribute}: {value}");
        let (rule, captures) =
            self.0.iter().find_map(|(pattern, rule)| Some((rule, pattern.captures(&subject)?)))?;
        let name = safe_name(&expand(&captures, rule.name));
        let mut labels = rule
            .labels
            .iter()
            .map(|(name, value)| (safe_name(&expand(&captures, name)), expand(&captures, value)))
            .filter(|(name, value)| !name.is_empty() && !value.is_empty())
            .collect::<Vec<_>>();
        labels.sort_by(|(left, _), (right, _)| left.cmp(right));
        let help = format!("{description} ({bean}<>{attribute})");
        Some(Point { name, help, labels, value: value.number() })
            .filter(|point| !point.name.is_empty())
    }

    fn points(&self, meters: &Meters, now: i64) -> Vec<Point> {
        let mut points = Vec::new();
        let clash = meters.tags.clash().is_some();
        let beans = [Bean::Streaming, Bean::Snapshot];
        for bean in beans.into_iter().filter(|bean| !clash || matches!(bean, Bean::Snapshot)) {
            let name = bean_name(meters, bean.context(), None);
            for &(attribute, reading) in COMMON.iter().chain(bean.own()) {
                let value = read(reading, meters, bean, now);
                points
                    .extend(value.and_then(|value| self.point(&name, attribute, attribute, value)));
            }
        }
        let scanned = meters.snapshot.with_tables(|tables| {
            let scanned =
                tables.iter().filter_map(|(table, progress)| Some((table, progress.rows?)));
            scanned.map(|(table, rows)| (Box::<str>::from(&**table), rows)).collect::<Vec<_>>()
        });
        for (table, rows) in scanned {
            let name = bean_name(meters, Bean::Snapshot.context(), Some(&table));
            points.extend(self.point(&name, ROWS, MAP, Value::whole(rows)));
        }
        for (attribute, operation) in ACTIVITY.into_iter().filter(|_| !clash) {
            for (table, count) in meters.streaming.activity(operation) {
                let name = bean_name(meters, Bean::Streaming.context(), Some(&table));
                points.extend(self.point(&name, attribute, MAP, Value::whole(count)));
            }
        }
        points
    }

    pub fn scrape(&self, meters: &Meters, wanted: impl Fn(&str) -> bool) -> Scrape {
        if !meters.is_registered() {
            return Scrape(Vec::new());
        }
        let mut points = self.points(meters, now());
        points.retain(|point| wanted(&point.name));
        points.sort_by(|left, right| left.name.cmp(&right.name));
        for family in points.chunk_by_mut(|left, right| left.name == right.name) {
            let help = take(&mut family[0].help);
            family.sort_by(compare);
            family[0].help = help;
        }
        Scrape(points)
    }
}

pub struct Scrape(Vec<Point>);

impl Scrape {
    fn families(&self) -> impl Iterator<Item = &[Point]> {
        self.0.chunk_by(|left, right| left.name == right.name)
    }

    pub fn text(&self) -> String {
        let mut out = String::new();
        for family in self.families() {
            let first = &family[0];
            out.push_str("# HELP ");
            out.push_str(&first.name);
            out.push(' ');
            escaped(&first.help, false, &mut out);
            out.push_str("\n# TYPE ");
            out.push_str(&first.name);
            out.push_str(" gauge\n");
            family.iter().for_each(|point| write_point(point, &mut out));
        }
        out
    }

    pub fn open_metrics(&self) -> String {
        let mut out = String::new();
        for family in self.families() {
            let first = &family[0];
            out.push_str("# TYPE ");
            out.push_str(&first.name);
            out.push_str(" gauge\n# HELP ");
            out.push_str(&first.name);
            out.push(' ');
            escaped(&first.help, true, &mut out);
            out.push('\n');
            family.iter().for_each(|point| write_point(point, &mut out));
        }
        out.push_str("# EOF\n");
        out
    }

    pub fn protobuf(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let (mut family, mut metric, mut part) = (Vec::new(), Vec::new(), Vec::new());
        for points in self.families() {
            family.clear();
            let first = &points[0];
            field(1, first.name.as_bytes(), &mut family);
            field(2, first.help.as_bytes(), &mut family);
            family.extend_from_slice(&[3 << 3, GAUGE]);
            for point in points {
                metric.clear();
                for (name, value) in &point.labels {
                    part.clear();
                    field(1, name.as_bytes(), &mut part);
                    field(2, value.as_bytes(), &mut part);
                    field(1, &part, &mut metric);
                }
                part.clear();
                part.push(1 << 3 | 1);
                part.extend_from_slice(&point.value.to_le_bytes());
                field(2, &part, &mut metric);
                field(4, &metric, &mut family);
            }
            varint(family.len(), &mut out);
            out.extend_from_slice(&family);
        }
        out
    }

    pub fn protobuf_text(&self) -> String {
        let mut out = String::new();
        for points in self.families() {
            let first = &points[0];
            quoted("name", &first.name, "", &mut out);
            quoted("help", &first.help, "", &mut out);
            out.push_str("type: GAUGE\n");
            for point in points {
                out.push_str("metric {\n");
                for (name, value) in &point.labels {
                    out.push_str("  label {\n");
                    quoted("name", name, "    ", &mut out);
                    quoted("value", value, "    ", &mut out);
                    out.push_str("  }\n");
                }
                let written =
                    write!(out, "  gauge {{\n    value: {}\n  }}\n}}\n", JavaReal(point.value));
                debug_assert!(written.is_ok(), "writing into a string does not fail");
            }
        }
        out
    }
}

const GAUGE: u8 = 1;

fn varint(value: usize, out: &mut Vec<u8>) {
    let mut value = value as u64;
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn field(number: u8, bytes: &[u8], out: &mut Vec<u8>) {
    out.push(number << 3 | 2);
    varint(bytes.len(), out);
    out.extend_from_slice(bytes);
}

fn quoted(name: &str, text: &str, indent: &str, out: &mut String) {
    out.push_str(indent);
    out.push_str(name);
    out.push_str(": \"");
    for &byte in text.as_bytes() {
        match byte {
            0x07 => out.push_str("\\a"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x0b => out.push_str("\\v"),
            b'\\' => out.push_str("\\\\"),
            b'\'' => out.push_str("\\'"),
            b'"' => out.push_str("\\\""),
            0x20..=0x7e => out.push(char::from(byte)),
            _ => {
                let written = write!(out, "\\{byte:03o}");
                debug_assert!(written.is_ok(), "writing into a string does not fail");
            }
        }
    }
    out.push_str("\"\n");
}

fn bean_name(meters: &Meters, context: &str, key: Option<&str>) -> String {
    let (plugin, properties) = (meters.plugin, meters.tags.properties());
    let context = meters.tags.clash().map_or(context, |clash| &clash.context);
    let mut name =
        format!("debezium.{plugin}<type=connector-metrics, context={context}, {properties}");
    if let Some(key) = key {
        name.push_str(", ");
        name.push_str(meters.tags.row());
        name.push('=');
        name.push_str(key);
    }
    name.push('>');
    name
}

fn write_point(point: &Point, out: &mut String) {
    out.push_str(&point.name);
    if !point.labels.is_empty() {
        out.push('{');
        for (at, (name, value)) in point.labels.iter().enumerate() {
            if at > 0 {
                out.push(',');
            }
            out.push_str(name);
            out.push_str("=\"");
            escaped(value, true, out);
            out.push('"');
        }
        out.push('}');
    }
    let written = match point.value {
        f64::INFINITY => writeln!(out, " +Inf"),
        f64::NEG_INFINITY => writeln!(out, " -Inf"),
        value => writeln!(out, " {}", JavaReal(value)),
    };
    debug_assert!(written.is_ok(), "writing into a string does not fail");
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_core::{Metadata, Operation};

    use super::super::metrics::{advanced, leaked, now, tagged};
    use super::{Exposition, Point, safe_name, write_point};

    #[test]
    fn names_are_made_safe_like_the_exporter() {
        assert_eq!(safe_name("debezium_metrics_<>RowsScanned"), "debezium_metrics_RowsScanned");
        assert_eq!(safe_name("1a.b__c"), "_1a_b_c");
    }

    #[test]
    fn not_finite_points_print_like_the_text_format() {
        let mut out = String::new();
        for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, 2.5] {
            let point = Point { name: "m".into(), help: String::new(), labels: Vec::new(), value };
            write_point(&point, &mut out);
        }
        assert_eq!(out, "m +Inf\nm -Inf\nm NaN\nm 2.5\n");
    }

    #[test]
    fn unregistered_meters_render_nothing() -> Result<(), Box<dyn StdError>> {
        let scrape = Exposition::new()?.scrape(leaked(), |_| true);
        assert_eq!(scrape.text(), "");
        assert_eq!(scrape.open_metrics(), "# EOF\n");
        assert_eq!(scrape.protobuf(), b"");
        Ok(())
    }

    #[test]
    fn families_follow_the_metrics_yml_rules() -> Result<(), Box<dyn StdError>> {
        let meters = leaked();
        meters.register();
        meters.snapshot.determined(["s1.b", "s1.a"]);
        meters.snapshot.finished("s1.b", 3);
        meters.snapshot.finished("s1.a", 12_000_000);
        meters.snapshot.completed();
        let at = now();
        meters.event(
            Operation::Create,
            Metadata { millis: Some(at - 5), transaction: Some(9), incremental: false },
            at,
        );
        meters.streaming.lag.settle();
        let text = Exposition::new()?.scrape(meters, |_| true).text();
        let rows = "# HELP debezium_metrics_RowsScanned java.util.Map<java.lang.String, java.lang.Long> \
            (debezium.test<type=connector-metrics, context=snapshot, server=srv, key=s1.b><>RowsScanned)\n\
            # TYPE debezium_metrics_RowsScanned gauge\n\
            debezium_metrics_RowsScanned{context=\"snapshot\",name=\"srv\",plugin=\"test\",table=\"s1.a\"} 1.2E7\n\
            debezium_metrics_RowsScanned{context=\"snapshot\",name=\"srv\",plugin=\"test\",table=\"s1.b\"} 3.0\n";
        assert!(text.contains(rows), "{text}");
        let queue = "# HELP debezium_metrics_QueueTotalCapacity QueueTotalCapacity \
            (debezium.test<type=connector-metrics, context=streaming, server=srv><>QueueTotalCapacity)\n\
            # TYPE debezium_metrics_QueueTotalCapacity gauge\n\
            debezium_metrics_QueueTotalCapacity{context=\"snapshot\",name=\"srv\",plugin=\"test\"} 8192.0\n\
            debezium_metrics_QueueTotalCapacity{context=\"streaming\",name=\"srv\",plugin=\"test\"} 8192.0\n";
        assert!(text.contains(queue), "{text}");
        let lines = [
            "debezium_metrics_SnapshotCompleted{context=\"snapshot\",name=\"srv\",plugin=\"test\"} 1.0\n",
            "debezium_metrics_TotalTableCount{context=\"snapshot\",name=\"srv\",plugin=\"test\"} 2.0\n",
            "debezium_metrics_RemainingTableCount{context=\"snapshot\",name=\"srv\",plugin=\"test\"} 0.0\n",
            "debezium_metrics_NumberOfUnchangedEventsSkipped{context=\"streaming\",name=\"srv\",plugin=\"test\"} -1.0\n",
            "debezium_metrics_MilliSecondsBehindSource{context=\"streaming\",name=\"srv\",plugin=\"test\"} 5.0\n",
            "debezium_metrics_NumberOfCommittedTransactions{context=\"streaming\",name=\"srv\",plugin=\"test\"} 1.0\n",
            "debezium_metrics_MilliSecondsBehindSourceAverageValue{context=\"streaming\",name=\"srv\",plugin=\"test\"} 5.0\n",
        ];
        lines.iter().for_each(|line| assert!(text.contains(line), "{line}"));
        let names =
            text.lines().filter_map(|line| line.strip_prefix("# TYPE ")).collect::<Vec<_>>();
        assert!(names.is_sorted(), "{text}");
        assert_eq!(names.len(), 33);
        Ok(())
    }

    #[test]
    fn open_metrics_and_protobuf_carry_the_same_families() -> Result<(), Box<dyn StdError>> {
        let meters = leaked();
        meters.register();
        meters.snapshot.determined(["s1.a"]);
        let family = "debezium_metrics_TotalTableCount";
        let scrape = Exposition::new()?.scrape(meters, |name| name == family);
        let help = "TotalTableCount (debezium.test<type=connector-metrics, context=snapshot, server=srv><>TotalTableCount)";
        assert_eq!(
            scrape.open_metrics(),
            format!(
                "# TYPE {family} gauge\n# HELP {family} {help}\n{family}{{context=\"snapshot\",name=\"srv\",plugin=\"test\"}} 1.0\n# EOF\n"
            )
        );
        let bytes = scrape.protobuf();
        let length = usize::from(bytes[0] & 0x7f) | usize::from(bytes[1]) << 7;
        assert_eq!(length, bytes.len() - 2);
        let mut start = vec![0x0a, 32];
        start.extend_from_slice(family.as_bytes());
        start.extend_from_slice(&[0x12, 102]);
        start.extend_from_slice(help.as_bytes());
        start.extend_from_slice(&[0x18, 1, 0x22]);
        assert!(bytes[2..].starts_with(&start));
        let mut gauge = vec![0x12, 9, 0x09];
        gauge.extend_from_slice(&1.0_f64.to_le_bytes());
        assert!(bytes.ends_with(&gauge));
        let label = [&[0x0a, 0x13, 0x0a, 7][..], b"context", &[0x12, 8], b"snapshot"].concat();
        assert!(bytes.windows(label.len()).any(|part| part == label));
        Ok(())
    }

    #[test]
    fn protobuf_text_escapes_like_text_format() {
        let mut out = String::new();
        super::quoted("help", "a\"b'\\\u{e9}\n", "  ", &mut out);
        assert_eq!(out, "  help: \"a\\\"b\\'\\\\\\303\\251\\n\"\n");
    }

    #[test]
    fn custom_tags_shift_the_matching_rule() -> Result<(), Box<dyn StdError>> {
        let meters = tagged(Some("task=0"));
        meters.register();
        meters.snapshot.finished("s1.a", 1);
        let text = Exposition::new()?.scrape(meters, |_| true).text();
        let line = "debezium_metrics_Connected{context=\"streaming\",name=\"srv\",plugin=\"test\",task=\"0\"} 0.0\n";
        assert!(text.contains(line), "{text}");
        let rows = "debezium_metrics_RowsScanned{context=\"snapshot\",name=\"srv\",plugin=\"test\",task=\"0, key=s1.a\"} 1.0\n";
        assert!(text.contains(rows), "{text}");
        Ok(())
    }

    #[test]
    fn a_context_tag_serves_only_the_snapshot_bean_like_java() -> Result<(), Box<dyn StdError>> {
        let meters = tagged(Some("context=c"));
        meters.register();
        meters.snapshot.finished("s1.a", 2);
        let text = Exposition::new()?.scrape(meters, |_| true).text();
        let help = "# HELP debezium_metrics_TotalNumberOfEventsSeen TotalNumberOfEventsSeen (debezium.test<type=connector-metrics, context=c, server=srv><>TotalNumberOfEventsSeen)\n";
        let total = "debezium_metrics_TotalNumberOfEventsSeen{context=\"c\",name=\"srv\",plugin=\"test\"} 0.0\n";
        let rows = "debezium_metrics_RowsScanned{context=\"c\",name=\"srv\",plugin=\"test\",table=\"s1.a\"} 2.0\n";
        assert!(text.contains(help) && text.contains(total) && text.contains(rows), "{text}");
        assert!(!text.contains("Connected") && !text.contains("streaming"), "{text}");
        assert!(text.contains("debezium_metrics_SnapshotRunning"), "{text}");
        Ok(())
    }

    #[test]
    fn a_key_tag_moves_the_row_key_like_the_exporter() -> Result<(), Box<dyn StdError>> {
        let meters = tagged(Some("key=x"));
        meters.register();
        meters.snapshot.finished("s1.a", 2);
        let text = Exposition::new()?.scrape(meters, |_| true).text();
        let help = "(debezium.test<type=connector-metrics, context=snapshot, server=srv, key=x, key_=s1.a><>RowsScanned)";
        let rows = "debezium_metrics_RowsScanned{context=\"snapshot\",name=\"srv\",plugin=\"test\",table=\"x, key_=s1.a\"} 2.0\n";
        assert!(text.contains(help) && text.contains(rows), "{text}");
        Ok(())
    }

    #[test]
    fn advanced_metrics_count_streamed_changes_per_table() -> Result<(), Box<dyn StdError>> {
        let meters = advanced();
        meters.register();
        for (operation, table) in [
            (Operation::Create, "s1.b"),
            (Operation::Create, "s1.a"),
            (Operation::Create, "s1.b"),
            (Operation::Truncate, "s1.a"),
            (Operation::Read, "s1.a"),
            (Operation::Message, "s1.a"),
        ] {
            meters.changed(operation, table);
        }
        let seen = |name: &str| {
            name.starts_with("debezium_metrics_NumberOf") && name.ends_with("EventsSeen")
        };
        let text = Exposition::new()?.scrape(meters, seen).text();
        let expected = "# HELP debezium_metrics_NumberOfCreateEventsSeen java.util.Map<java.lang.String, java.lang.Long> \
            (debezium.test<type=connector-metrics, context=streaming, server=srv, key=s1.b><>NumberOfCreateEventsSeen)\n\
            # TYPE debezium_metrics_NumberOfCreateEventsSeen gauge\n\
            debezium_metrics_NumberOfCreateEventsSeen{context=\"streaming\",name=\"srv, key=s1.a\",plugin=\"test\"} 1.0\n\
            debezium_metrics_NumberOfCreateEventsSeen{context=\"streaming\",name=\"srv, key=s1.b\",plugin=\"test\"} 2.0\n";
        assert!(text.contains(expected), "{text}");
        let truncated = "debezium_metrics_NumberOfTruncateEventsSeen{context=\"streaming\",name=\"srv, key=s1.a\",plugin=\"test\"} 1.0\n";
        assert!(text.contains(truncated), "{text}");
        assert!(
            !text.contains("NumberOfUpdateEventsSeen")
                && !text.contains("NumberOfDeleteEventsSeen")
        );
        meters.register();
        assert_eq!(Exposition::new()?.scrape(meters, seen).text(), "");
        let plain = leaked();
        plain.register();
        plain.changed(Operation::Create, "s1.a");
        let text = Exposition::new()?.scrape(plain, |_| true).text();
        assert!(!text.contains("debezium_metrics_NumberOfCreateEventsSeen"), "{text}");
        Ok(())
    }
}
