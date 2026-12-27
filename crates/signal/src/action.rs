use regex::{Regex, RegexBuilder};
use rivule_config::{any_case, java_trim};
use rivule_core::{TableChange, table_id};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

use super::Error;

#[derive(Debug, Serialize, Deserialize)]
pub struct Signal {
    #[serde(default, deserialize_with = "text")]
    pub id: String,
    #[serde(rename = "type", deserialize_with = "text")]
    pub kind: String,
    data: Box<RawValue>,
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
    conditions: Vec<(Pattern<true>, String)>,
    pub surrogate: Option<String>,
}

#[derive(Debug)]
pub struct Blocking {
    tables: Vec<String>,
    conditions: Selects,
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
    data_collection: String,
    filter: String,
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
    pub fn select(&self, names: &[String], mut unmatched: impl FnMut(&str)) -> Vec<usize> {
        let mut selected = Vec::new();
        for Pattern(pattern, _) in &self.0 {
            let mut found = (0..names.len()).filter(|&at| pattern.is_match(&names[at])).peekable();
            if found.peek().is_none() {
                unmatched(pattern.as_str());
            }
            for at in found {
                if !selected.contains(&at) {
                    selected.push(at);
                }
            }
        }
        selected
    }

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
    pub fn select(&self, table: &str) -> Select<'_> {
        self.conditions.select(table)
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

impl Execute {
    #[must_use]
    pub fn select(&self, names: &[String]) -> Vec<usize> {
        self.tables.select(names, |pattern| tracing::warn!(pattern, "no captured table matches"))
    }

    #[must_use]
    pub fn condition(&self, table: &str) -> Option<&str> {
        let mut conditions = self.conditions.iter();
        let found = conditions.find(|(pattern, _)| pattern.0.is_match(table));
        found.map(|(_, filter)| filter.as_str()).filter(|filter| !filter.is_empty())
    }
}

impl Signal {
    pub fn new(id: &str, kind: &str, data: &str) -> Result<Self, Error> {
        let data = if data.is_empty() { "{}" } else { data };
        Ok(Self { id: id.into(), kind: kind.into(), data: RawValue::from_string(data.into())? })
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
                Pattern::try_from(data_collection.as_str()).map(|pattern| (pattern, filter))
            });
            return Ok(Action::Execute(Execute {
                tables: Patterns::try_from(tables)?,
                conditions: conditions.collect::<Result<_, _>>()?,
                surrogate: surrogate_key.filter(|key| !key.trim().is_empty()),
            }));
        }
        let mut keyed = Vec::<(String, String)>::with_capacity(conditions.len());
        for Condition { data_collection, filter } in conditions {
            Pattern::<true>::try_from(data_collection.as_str())?;
            let id =
                table_id(&data_collection).ok_or_else(|| Error::TableId(data_collection.into()))?;
            if keyed.iter().any(|(known, _)| *known == id) {
                return Err(Error::DuplicateCondition(id.into()));
            }
            keyed.push((id, filter));
        }
        let tables = tables.iter().map(|table| java_trim(table).to_owned()).collect();
        Ok(Action::Block(Blocking { tables, conditions: Selects(keyed) }))
    }
}

#[cfg(test)]
mod tests {
    use super::{Action, Error, Select, Signal};

    fn act(kind: &str, data: &str) -> Result<Action, Error> {
        Signal::new("1", kind, data)?.action()
    }

    #[test]
    fn tables_are_selected_once_in_the_requested_order() {
        let data = r#"{"data-collections":["b\\.x"," a.* "],"type":"incremental",
            "additional-conditions":[{"data-collection":"A.Y","filter":"n>1"}],"surrogate-key":" "}"#;
        let Ok(Action::Execute(execute)) = act("execute-snapshot", data) else { unreachable!() };
        let tables = ["a.x", "a.y", "b.x", "c.x"].map(String::from);
        assert_eq!(execute.select(&tables), [2, 0, 1]);
        assert_eq!((execute.condition("a.y"), execute.condition("a.x")), (Some("n>1"), None));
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
        let mut unmatched = 0;
        assert_eq!(tables.select(&names, |_| unmatched += 1), [1, 0]);
        assert_eq!(unmatched, 1);
        assert!(tables.expand(&names).eq(["a.y", "a.x", "a.y", "b.z"]));
    }

    #[test]
    fn requests_that_cannot_be_served_are_errors() {
        assert!(matches!(act("execute-snapshot", "{}"), Err(Error::NoTables)));
        assert!(matches!(act("execute-snapshot", r#"{"type":"BLOCKING"}"#), Err(Error::NoTables)));
        let twice = r#"{"type":"blocking","data-collections":["s.a"],"additional-conditions":[
            {"data-collection":"s.a","filter":"x"},{"data-collection":"\"s\".a","filter":"y"}]}"#;
        assert!(matches!(act("execute-snapshot", twice), Err(Error::DuplicateCondition(_))));
        let stop = r#"{"type":"blocking","data-collections":["s.a"]}"#;
        assert!(matches!(act("stop-snapshot", stop), Err(Error::Unstoppable)));
        assert!(matches!(act("custom", ""), Err(Error::UnknownType(_))));
        assert!(matches!(act("log", "{}"), Err(Error::Data(_))));
    }

    #[test]
    fn a_signal_line_needs_no_text_id() {
        let ids = [(r#""id":"7","#, "7"), (r#""id":7,"#, "7"), (r#""id":null,"#, "null"), ("", "")];
        for (id, expected) in ids {
            let line = format!(r#"{{{id}"type":"log","data":{{"message":"hi"}}}}"#);
            let signal = serde_json::from_str::<Signal>(&line).expect("a signal");
            assert_eq!(signal.id, expected);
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
