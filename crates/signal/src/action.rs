use std::borrow::Cow;
use std::fmt::Write as _;
use std::iter::Peekable;
use std::str::Chars;

use regex::{Regex, RegexBuilder};
use rivule_config::{any_case, java_trim};
use rivule_core::{TableChange, table_id};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use serde_json::{Deserializer as JsonDeserializer, Value};

use super::Error;

#[derive(Debug, Serialize, Deserialize)]
pub struct Signal {
    #[serde(default, deserialize_with = "named", skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(rename = "type", deserialize_with = "text")]
    pub kind: String,
    data: Box<RawValue>,
}

fn string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::String(text) => Some(text),
        _ => None,
    })
}

fn named<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    text(deserializer).map(Some)
}

fn text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::String(text) => text,
        other => other.to_string(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    Open,
    Close,
}

#[derive(Debug)]
pub enum Action {
    Execute(Execute),
    Block(Blocking),
    Stop(Option<Patterns>),
    Pause,
    Resume,
    Window(Mark),
    Log(String),
    Changes,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    #[default]
    Incremental,
    Blocking,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Request {
    #[serde(rename = "type", default, deserialize_with = "any_case")]
    kind: Kind,
    data_collections: Option<Vec<String>>,
    additional_conditions: Option<Vec<Condition>>,
    surrogate_key: Option<String>,
}

#[derive(Debug)]
pub struct Execute {
    tables: Patterns,
    conditions: Vec<(Pattern<true>, Option<String>)>,
    pub surrogate: Option<String>,
}

#[derive(Debug)]
pub struct Blocking {
    tables: Vec<String>,
    conditions: Result<Selects, Error>,
}

#[derive(Debug, Default)]
pub struct Selects(Vec<(String, String)>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Select<'a> {
    Columns,
    Skipped,
    Statement(&'a str),
}

#[derive(Debug)]
pub struct Patterns(Vec<Pattern<false>>);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Condition {
    #[serde(default, deserialize_with = "string")]
    data_collection: Option<String>,
    #[serde(default, deserialize_with = "string")]
    filter: Option<String>,
}

#[derive(Debug)]
struct Pattern<const ANY_CASE: bool>(Regex, Box<str>);

#[derive(Debug, Deserialize)]
struct Message {
    message: String,
}

#[derive(Deserialize)]
struct Changes<'a> {
    #[serde(borrow, default)]
    changes: Option<&'a RawValue>,
    #[serde(borrow, default)]
    database: Option<&'a RawValue>,
}

impl<const ANY_CASE: bool> TryFrom<&str> for Pattern<ANY_CASE> {
    type Error = regex::Error;

    fn try_from(text: &str) -> Result<Self, regex::Error> {
        let literal = java_trim(text).into();
        let text = text.trim();
        let pattern = format!("^(?:{text}|{})$", regex::escape(text));
        let regex = RegexBuilder::new(&pattern).case_insensitive(ANY_CASE).build()?;
        Ok(Self(regex, literal))
    }
}

impl TryFrom<Vec<String>> for Patterns {
    type Error = regex::Error;

    fn try_from(tables: Vec<String>) -> Result<Self, regex::Error> {
        tables
            .iter()
            .map(|table| Pattern::try_from(table.as_str()))
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

impl Mark {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Open => "snapshot-window-open",
            Self::Close => "snapshot-window-close",
        }
    }
}

impl Patterns {
    pub fn expand<'a>(&'a self, names: &'a [String]) -> impl Iterator<Item = &'a str> {
        self.0.iter().flat_map(|Pattern(pattern, literal)| {
            let mut found =
                names.iter().map(String::as_str).filter(|name| pattern.is_match(name)).peekable();
            let literal = found.peek().is_none().then_some(&**literal);
            found.chain(literal)
        })
    }
}

impl Blocking {
    pub fn tables(&self) -> impl Iterator<Item = &str> {
        self.tables.iter().map(String::as_str)
    }

    #[must_use]
    pub fn rejected(&self) -> Option<&Error> {
        self.conditions.as_ref().err()
    }

    #[must_use]
    pub fn select(&self, table: &str) -> Select<'_> {
        self.conditions.as_ref().map_or(Select::Columns, |conditions| conditions.select(table))
    }
}

impl Selects {
    #[must_use]
    pub fn select(&self, table: &str) -> Select<'_> {
        let found = self.0.iter().rfind(|(id, _)| id == table);
        found.map_or(Select::Columns, |(_, filter)| match java_trim(filter) {
            "" => Select::Skipped,
            _ => Select::Statement(filter),
        })
    }
}

impl FromIterator<(String, String)> for Selects {
    fn from_iter<I: IntoIterator<Item = (String, String)>>(pairs: I) -> Self {
        Self(pairs.into_iter().collect())
    }
}

fn lenient(data: &str) -> Cow<'_, str> {
    if !data.bytes().any(|byte| byte == b'/' || byte < 0x20) {
        return Cow::Borrowed(data);
    }
    let mut out = String::with_capacity(data.len());
    let mut chars = data.chars().peekable();
    let (mut quoted, mut escaped) = (false, false);
    while let Some(c) = chars.next() {
        if quoted {
            match c {
                _ if escaped => {
                    escaped = false;
                    out.push(c);
                }
                '\\' => {
                    escaped = true;
                    out.push(c);
                }
                '"' => {
                    quoted = false;
                    out.push(c);
                }
                c if u32::from(c) < 0x20 => drop(write!(out, "\\u{:04x}", u32::from(c))),
                c => out.push(c),
            }
            continue;
        }
        match (c, chars.peek()) {
            ('"', _) => {
                quoted = true;
                out.push(c);
            }
            ('/', Some('*')) => {
                chars.next();
                skip_block(&mut chars, &mut out);
                out.push(' ');
            }
            ('/', Some('/')) => {
                skip_line(&mut chars, &mut out);
                out.push(' ');
            }
            _ => out.push(c),
        }
    }
    Cow::Owned(out)
}

fn skip_block(chars: &mut Peekable<Chars<'_>>, out: &mut String) {
    while let Some(c) = chars.next() {
        if c == '*' && chars.next_if_eq(&'/').is_some() {
            return;
        }
        if invalid_space(c) {
            out.push(c);
            return;
        }
    }
}

fn skip_line(chars: &mut Peekable<Chars<'_>>, out: &mut String) {
    for c in chars.by_ref() {
        if matches!(c, '\n' | '\r') {
            return;
        }
        if invalid_space(c) {
            out.push(c);
            return;
        }
    }
}

fn invalid_space(c: char) -> bool {
    u32::from(c) < 0x20 && !matches!(c, '\t' | '\n' | '\r')
}

impl Execute {
    #[must_use]
    pub const fn tables(&self) -> &Patterns {
        &self.tables
    }

    pub fn condition(&self, table: &str) -> Result<Option<&str>, Error> {
        let mut conditions = self.conditions.iter();
        let Some((_, filter)) = conditions.find(|(pattern, _)| pattern.0.is_match(table)) else {
            return Ok(None);
        };
        let filter = filter.as_deref().ok_or(Error::NullPointer)?;
        Ok(Some(filter).filter(|filter| !filter.is_empty()))
    }
}

impl Signal {
    pub fn new<'a>(id: impl Into<Option<&'a str>>, kind: &str, data: &str) -> Result<Self, Error> {
        let data = if data.is_empty() { Cow::Borrowed("{}") } else { lenient(data) };
        let first = JsonDeserializer::from_str(&data).into_iter::<&RawValue>().next();
        let object = first.transpose()?.filter(|first| first.get().starts_with('{'));
        let object = object.ok_or_else(|| {
            <serde_json::Error as serde::de::Error>::custom("Expected data to start with an Object")
        })?;
        let (id, kind) = (id.into().map(Into::into), kind.into());
        Ok(Self { id, kind, data: RawValue::from_string(object.get().into())? })
    }

    pub fn received<'a>(
        id: impl Into<Option<&'a str>>,
        kind: Option<&str>,
        data: &str,
    ) -> Option<Self> {
        let id = id.into();
        let shown = id.unwrap_or("null");
        let Some(kind) = kind.filter(|kind| Self::known(kind)) else {
            let kind = kind.unwrap_or("null");
            tracing::warn!(
                "Signal '{shown}' has been received but the type '{kind}' is not recognized"
            );
            return None;
        };
        Self::new(id, kind, data)
            .inspect_err(|error| {
                let cause: &dyn std::error::Error = error;
                tracing::warn!(
                    error = cause,
                    "Signal '{shown}' has been received but the data '{data}' cannot be parsed"
                );
            })
            .ok()
    }

    #[must_use]
    pub fn id(&self) -> &str {
        self.id.as_deref().unwrap_or("null")
    }

    #[must_use]
    pub fn correlation(&self) -> Option<&str> {
        self.id.as_deref()
    }

    #[must_use]
    pub fn known(kind: &str) -> bool {
        const KINDS: [&str; 6] = [
            "execute-snapshot",
            "stop-snapshot",
            "pause-snapshot",
            "resume-snapshot",
            "log",
            "schema-changes",
        ];
        KINDS.contains(&kind) || kind == Mark::Open.name() || kind == Mark::Close.name()
    }

    pub fn action(&self) -> Result<Action, Error> {
        let data = self.data.get();
        let request = || serde_json::from_str::<Request>(data);
        let filled = |tables: &Vec<String>| !tables.is_empty();
        Ok(match self.kind.as_str() {
            "execute-snapshot" => request()?.action()?,
            "stop-snapshot" => match request()? {
                Request { kind: Kind::Blocking, .. } => return Err(Error::Unstoppable),
                request => {
                    let tables = request.data_collections.filter(filled);
                    Action::Stop(tables.map(Patterns::try_from).transpose()?)
                }
            },
            "pause-snapshot" => Action::Pause,
            "resume-snapshot" => Action::Resume,
            "log" => Action::Log(serde_json::from_str::<Message>(data)?.message),
            "schema-changes" => Action::Changes,
            kind if kind == Mark::Open.name() => Action::Window(Mark::Open),
            kind if kind == Mark::Close.name() => Action::Window(Mark::Close),
            kind => return Err(Error::UnknownType(kind.into())),
        })
    }
}

impl Signal {
    pub fn changes(&self) -> Result<Vec<TableChange<'_>>, Error> {
        let Changes { changes, database } = serde_json::from_str(self.data.get())?;
        let listed =
            changes.and_then(|changes| serde_json::from_str::<Vec<&RawValue>>(changes.get()).ok());
        let listed = listed.filter(|listed| !listed.is_empty()).ok_or(Error::Missing("changes"))?;
        let named =
            |database: &&RawValue| database.get().starts_with('"') && database.get() != r#""""#;
        database.filter(named).ok_or(Error::Missing("database"))?;
        Ok(listed
            .into_iter()
            .map(|change| TableChange::read(change.get()))
            .collect::<Result<_, _>>()?)
    }
}

impl Request {
    fn action(self) -> Result<Action, Error> {
        let Self { kind, data_collections, additional_conditions, surrogate_key } = self;
        let tables = data_collections.filter(|tables| !tables.is_empty()).ok_or(Error::NoTables)?;
        let conditions = additional_conditions.unwrap_or_default().into_iter();
        if kind == Kind::Incremental {
            let conditions = conditions.map(|Condition { data_collection, filter }| {
                let data_collection = data_collection.ok_or(Error::NullPointer)?;
                Ok((Pattern::try_from(data_collection.as_str())?, filter))
            });
            return Ok(Action::Execute(Execute {
                tables: Patterns::try_from(tables)?,
                conditions: conditions.collect::<Result<_, Error>>()?,
                surrogate: surrogate_key.filter(|key| !key.trim().is_empty()),
            }));
        }
        let conditions = conditions.collect::<Vec<_>>();
        for Condition { data_collection, .. } in &conditions {
            Pattern::<true>::try_from(data_collection.as_deref().ok_or(Error::NullPointer)?)?;
        }
        let tables = tables.iter().map(|table| java_trim(table).to_owned()).collect();
        Ok(Action::Block(Blocking { tables, conditions: keyed(conditions) }))
    }
}

fn keyed(conditions: Vec<Condition>) -> Result<Selects, Error> {
    let mut keyed = Vec::<(String, String)>::with_capacity(conditions.len());
    for Condition { data_collection, filter } in conditions {
        let data_collection = data_collection.unwrap_or_default();
        let id = table_id(&data_collection)
            .map_err(|unparsed| Error::TableId(unparsed.to_string().into_boxed_str()))?;
        let filter = filter.ok_or(Error::NullPointer)?;
        if let Some((_, merged)) = keyed.iter().find(|(known, _)| *known == id) {
            return Err(Error::DuplicateCondition(
                id.into(),
                merged.as_str().into(),
                filter.into(),
            ));
        }
        keyed.push((id, filter));
    }
    Ok(Selects(keyed))
}

#[cfg(test)]
mod tests {
    use super::{Action, Error, Select, Signal};

    fn act(kind: &str, data: &str) -> Result<Action, Error> {
        Signal::new("1", kind, data)?.action()
    }

    #[test]
    fn a_received_signal_is_checked_for_its_type_before_its_data_as_java() {
        assert!(Signal::received(None, None, "{").is_none());
        assert!(Signal::received("1", Some("custom"), "{}").is_none());
        assert!(Signal::received("1", Some("log"), "{").is_none());
        assert!(Signal::received("1", Some("log"), "7").is_none());
        let signal = Signal::received(None, Some("pause-snapshot"), "");
        assert_eq!(signal.as_ref().map(Signal::id), Some("null"));
        assert!(matches!(signal.map(|signal| signal.action()), Some(Ok(Action::Pause))));
        let commented =
            Signal::received("1", Some("log"), "/* c */ {\"message\": // x\n \"a\tb\nc\"}");
        assert!(
            matches!(commented.map(|signal| signal.action()), Some(Ok(Action::Log(text))) if text == "a\tb\nc")
        );
        let returned = Signal::received("1", Some("log"), "{// x\r\"message\":\"r\"}");
        assert!(
            matches!(returned.map(|signal| signal.action()), Some(Ok(Action::Log(text))) if text == "r")
        );
        assert!(Signal::received("1", Some("log"), "{/* \u{1} */\"message\":\"r\"}").is_none());
        let slash = Signal::received("1", Some("log"), r#"{"message":"a/*b*/c\"//"}"#);
        assert!(
            matches!(slash.map(|signal| signal.action()), Some(Ok(Action::Log(text))) if text == "a/*b*/c\"//")
        );
        let trailing = Signal::received("1", Some("log"), r#" {"message":"m"}} x"#);
        assert!(
            matches!(trailing.map(|signal| signal.action()), Some(Ok(Action::Log(text))) if text == "m")
        );
    }

    #[test]
    fn tables_are_selected_once_in_the_requested_order() {
        let data = r#"{"data-collections":["b\\.x"," a.* "],"type":"incremental",
            "additional-conditions":[{"data-collection":"A.Y","filter":"n>1"}],"surrogate-key":" "}"#;
        let Ok(Action::Execute(execute)) = act("execute-snapshot", data) else { unreachable!() };
        let tables = ["a.x", "a.y", "b.x", "c.x"].map(String::from);
        assert!(execute.tables().expand(&tables).eq(["b.x", "a.x", "a.y"]));
        let conditions = (execute.condition("a.y").ok(), execute.condition("a.x").ok());
        assert_eq!(conditions, (Some(Some("n>1")), Some(None)));
        assert!(execute.surrogate.is_none());
    }

    #[test]
    fn a_blocking_request_keeps_its_names_and_selects() {
        let data = r#"{"type":"Blocking","data-collections":[" s1.a ","s1.b,s1.c"],"surrogate-key":"k",
            "additional-conditions":[{"data-collection":"s1.a","filter":"SELECT * FROM s1.a"},
            {"data-collection":"\"s1\".\"b\"","filter":"  "}]}"#;
        let Ok(Action::Block(blocking)) = act("execute-snapshot", data) else { unreachable!() };
        assert!(blocking.tables().eq(["s1.a", "s1.b,s1.c"]));
        let selects = ["s1.a", "s1.b", "s1.c"].map(|table| blocking.select(table));
        assert_eq!(
            selects,
            [Select::Statement("SELECT * FROM s1.a"), Select::Skipped, Select::Columns]
        );
    }

    #[test]
    fn blocking_requests_java_rejects_in_its_snapshot_thread_are_kept() {
        let request = |conditions: &str| {
            let data = format!(
                r#"{{"type":"blocking","data-collections":["s.a"],"additional-conditions":[{conditions}]}}"#
            );
            let Ok(Action::Block(blocking)) = act("execute-snapshot", &data) else {
                unreachable!()
            };
            blocking.rejected().map(ToString::to_string)
        };
        let null = request(r#"{"data-collection":"s.a","filter":null}"#);
        assert_eq!(null.as_deref(), Some("java.lang.NullPointerException"));
        let missing = request(r#"{"data-collection":"s.b"}"#);
        assert_eq!(missing.as_deref(), Some("java.lang.NullPointerException"));
        assert_eq!(request(r#"{"data-collection":"s.a","filter":""}"#), None);
        let unparsed = request(r#"{"data-collection":"\"s","filter":""}"#);
        assert_eq!(unparsed.as_deref(), Some(r#"Invalid identifier: "s"#));
        let unexpected = request(r#"{"data-collection":"s..a","filter":""}"#);
        assert_eq!(unexpected.as_deref(), Some("Unexpected input: ."));
        assert_eq!(
            request(r#"{"data-collection":"s.a","filter":{}}"#).as_deref(),
            Some("java.lang.NullPointerException")
        );
        let incremental = |conditions: &str| {
            let data =
                format!(r#"{{"data-collections":["s.a"],"additional-conditions":[{conditions}]}}"#);
            let Ok(Action::Execute(execute)) = act("execute-snapshot", &data) else {
                unreachable!()
            };
            execute.condition("s.a").map(|filter| filter.map(str::to_owned))
        };
        let null = incremental(
            r#"{"data-collection":"s.b","filter":5},{"data-collection":"s.a","filter":null}"#,
        );
        assert!(matches!(null, Err(Error::NullPointer)));
        let other = incremental(
            r#"{"data-collection":"s.b","filter":null},{"data-collection":"s.a","filter":"x"}"#,
        );
        assert_eq!(other.ok(), Some(Some("x".into())));
        let data = r#"{"data-collections":["s.a"],"additional-conditions":[{"data-collection":7,"filter":"x"}]}"#;
        assert!(matches!(act("execute-snapshot", data), Err(Error::NullPointer)));
    }

    #[test]
    fn a_stop_without_tables_stops_everything() {
        assert!(matches!(act("stop-snapshot", ""), Ok(Action::Stop(None))));
        let Ok(Action::Stop(Some(tables))) =
            act("stop-snapshot", r#"{"data-collections":["a.x"]}"#)
        else {
            unreachable!()
        };
        let names = ["a.x", "a.xy"].map(String::from);
        assert!(tables.expand(&names).eq(["a.x"]));
        let Ok(Action::Stop(Some(tables))) =
            act("stop-snapshot", r#"{"data-collections":["a.y","a.*","b.z"]}"#)
        else {
            unreachable!()
        };
        let names = ["a.x", "a.y", "b.x"].map(String::from);
        assert!(tables.expand(&names).eq(["a.y", "a.x", "a.y", "b.z"]));
    }

    #[test]
    fn requests_that_cannot_be_served_are_errors() {
        assert!(matches!(act("execute-snapshot", "{}"), Err(Error::NoTables)));
        assert!(matches!(act("execute-snapshot", r#"{"type":"BLOCKING"}"#), Err(Error::NoTables)));
        let twice = r#"{"type":"blocking","data-collections":["s.a"],"additional-conditions":[
            {"data-collection":"s.a","filter":"x"},{"data-collection":"\"s\".a","filter":"y"}]}"#;
        let Ok(Action::Block(blocking)) = act("execute-snapshot", twice) else { unreachable!() };
        let rejected = blocking.rejected().map(ToString::to_string);
        assert_eq!(
            rejected.as_deref(),
            Some("Duplicate key s.a (attempted merging values x and y)")
        );
        assert_eq!(blocking.select("s.a"), Select::Columns);
        let stop = r#"{"type":"blocking","data-collections":["s.a"]}"#;
        assert!(matches!(act("stop-snapshot", stop), Err(Error::Unstoppable)));
        assert!(matches!(act("custom", ""), Err(Error::UnknownType(_))));
        assert!(matches!(act("log", "{}"), Err(Error::Data(_))));
    }

    #[test]
    fn a_signal_line_needs_no_text_id() {
        let ids = [
            (r#""id":"7","#, Some("7")),
            (r#""id":7,"#, Some("7")),
            (r#""id":null,"#, Some("null")),
            (r#""id":"","#, Some("")),
            ("", None),
        ];
        for (id, expected) in ids {
            let line = format!(r#"{{{id}"type":"log","data":{{"message":"hi"}}}}"#);
            let signal = serde_json::from_str::<Signal>(&line).expect("a signal");
            assert_eq!((signal.correlation(), signal.id()), (expected, expected.unwrap_or("null")));
            let saved = serde_json::to_string(&signal).expect("a saved signal");
            assert_eq!(saved.contains(r#""id""#), expected.is_some());
            assert!(matches!(signal.action(), Ok(Action::Log(text)) if text == "hi"));
        }
    }

    #[test]
    fn a_null_type_is_read_as_text_like_java() {
        let signal = serde_json::from_str::<Signal>(r#"{"id":"1","type":null,"data":null}"#);
        let signal = signal.expect("a signal");
        assert_eq!(signal.kind, "null");
        assert!(matches!(signal.action(), Err(Error::UnknownType(kind)) if &*kind == "null"));
    }

    #[test]
    fn schema_changes_need_changes_and_a_database() {
        let drop = r#"{"type":"DROP","id":"s.t"}"#;
        let missing = [
            ("{}", "changes"),
            (r#"{"changes":[],"database":"d"}"#, "changes"),
            (r#"{"changes":{},"database":"d"}"#, "changes"),
            (&format!(r#"{{"changes":[{drop}]}}"#), "database"),
            (&format!(r#"{{"changes":[{drop}],"database":""}}"#), "database"),
            (&format!(r#"{{"changes":[{drop}],"database":7}}"#), "database"),
        ];
        for (data, field) in missing {
            let signal = Signal::new("1", "schema-changes", data).expect("a signal");
            assert!(matches!(signal.action(), Ok(Action::Changes)));
            assert!(matches!(signal.changes(), Err(Error::Missing(missing)) if missing == field));
        }
        let data = format!(r#"{{"changes":[{drop},{drop}],"database":"\u0064"}}"#);
        let signal = Signal::new("1", "schema-changes", &data).expect("a signal");
        assert_eq!(signal.changes().expect("changes").len(), 2);
        let data = format!(r#"{{"changes":[{drop},{{"type":"DROP"}}],"database":"d"}}"#);
        let signal = Signal::new("1", "schema-changes", &data).expect("a signal");
        assert!(matches!(signal.changes(), Err(Error::Data(_))));
    }
}
