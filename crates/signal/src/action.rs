use regex::{Regex, RegexBuilder};
use rivule_config::any_case;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

use super::Error;

#[derive(Debug, Serialize, Deserialize)]
pub struct Signal {
    #[serde(default, deserialize_with = "text")]
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    data: Box<RawValue>,
}

fn text<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::Null => String::new(),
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
    Stop(Option<Patterns>),
    Pause,
    Resume,
    Window(Mark),
    Log(String),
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
    data_collections: Option<Patterns>,
    additional_conditions: Option<Vec<Condition>>,
    surrogate_key: Option<String>,
}

#[derive(Debug)]
pub struct Execute {
    tables: Patterns,
    conditions: Vec<Condition>,
    pub surrogate: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Patterns(Vec<Pattern<false>>);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Condition {
    data_collection: Pattern<true>,
    filter: String,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "String")]
struct Pattern<const ANY_CASE: bool>(Regex);

#[derive(Debug, Deserialize)]
struct Message {
    message: String,
}

impl<const ANY_CASE: bool> TryFrom<String> for Pattern<ANY_CASE> {
    type Error = regex::Error;

    fn try_from(text: String) -> Result<Self, regex::Error> {
        let text = text.trim();
        let pattern = format!("^(?:{text}|{})$", regex::escape(text));
        RegexBuilder::new(&pattern).case_insensitive(ANY_CASE).build().map(Self)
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
    #[must_use]
    pub fn matches(&self, table: &str) -> bool {
        self.0.iter().any(|pattern| pattern.0.is_match(table))
    }
}

impl Execute {
    pub fn select<T>(&self, tables: &[T], name: impl Fn(&T) -> String) -> Vec<usize> {
        let names = tables.iter().map(name).collect::<Box<[_]>>();
        let mut selected = Vec::new();
        for pattern in &self.tables.0 {
            let found = (0..names.len()).filter(|&at| pattern.0.is_match(&names[at]));
            let found = found.collect::<Box<[_]>>();
            if found.is_empty() {
                tracing::warn!(pattern = pattern.0.as_str(), "no captured table matches");
            }
            for at in found {
                if !selected.contains(&at) {
                    selected.push(at);
                }
            }
        }
        selected
    }

    #[must_use]
    pub fn condition(&self, table: &str) -> Option<&str> {
        let mut conditions = self.conditions.iter();
        let found = conditions.find(|condition| condition.data_collection.0.is_match(table));
        found.map(|condition| condition.filter.as_str()).filter(|filter| !filter.is_empty())
    }
}

impl Signal {
    pub fn new(id: &str, kind: &str, data: &str) -> Result<Self, Error> {
        let data = if data.is_empty() { "{}" } else { data };
        Ok(Self { id: id.into(), kind: kind.into(), data: RawValue::from_string(data.into())? })
    }

    pub fn action(&self) -> Result<Action, Error> {
        let data = self.data.get();
        let request = || match serde_json::from_str::<Request>(data)? {
            Request { kind: Kind::Blocking, .. } => Err(Error::Blocking),
            request => Ok(request),
        };
        let filled = |tables: &Patterns| !tables.0.is_empty();
        Ok(match self.kind.as_str() {
            "execute-snapshot" => {
                let request = request()?;
                Action::Execute(Execute {
                    tables: request.data_collections.filter(filled).ok_or(Error::NoTables)?,
                    conditions: request.additional_conditions.unwrap_or_default(),
                    surrogate: request.surrogate_key.filter(|key| !key.trim().is_empty()),
                })
            }
            "stop-snapshot" => Action::Stop(request()?.data_collections.filter(filled)),
            "pause-snapshot" => Action::Pause,
            "resume-snapshot" => Action::Resume,
            "log" => Action::Log(serde_json::from_str::<Message>(data)?.message),
            kind if kind == Mark::Open.name() => Action::Window(Mark::Open),
            kind if kind == Mark::Close.name() => Action::Window(Mark::Close),
            kind => return Err(Error::UnknownType(kind.into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Action, Error, Signal};

    fn act(kind: &str, data: &str) -> Result<Action, Error> {
        Signal::new("1", kind, data)?.action()
    }

    #[test]
    fn tables_are_selected_once_in_the_requested_order() {
        let data = r#"{"data-collections":["b\\.x"," a.* "],"type":"incremental",
            "additional-conditions":[{"data-collection":"A.Y","filter":"n>1"}],"surrogate-key":" "}"#;
        let Ok(Action::Execute(execute)) = act("execute-snapshot", data) else { unreachable!() };
        let tables = ["a.x", "a.y", "b.x", "c.x"];
        assert_eq!(execute.select(&tables, |name| (*name).into()), [2, 0, 1]);
        assert_eq!((execute.condition("a.y"), execute.condition("a.x")), (Some("n>1"), None));
        assert!(execute.surrogate.is_none());
    }

    #[test]
    fn a_stop_without_tables_stops_everything() {
        assert!(matches!(act("stop-snapshot", ""), Ok(Action::Stop(None))));
        let Ok(Action::Stop(Some(tables))) =
            act("stop-snapshot", r#"{"data-collections":["a.x"]}"#)
        else {
            unreachable!()
        };
        assert!(tables.matches("a.x") && !tables.matches("a.xy"));
    }

    #[test]
    fn requests_that_cannot_be_served_are_errors() {
        assert!(matches!(act("execute-snapshot", "{}"), Err(Error::NoTables)));
        assert!(matches!(act("execute-snapshot", r#"{"type":"BLOCKING"}"#), Err(Error::Blocking)));
        assert!(matches!(act("schema-changes", ""), Err(Error::UnknownType(_))));
        assert!(matches!(act("log", "{}"), Err(Error::Data(_))));
    }

    #[test]
    fn a_signal_line_needs_no_text_id() {
        for (id, expected) in [(r#""id":"7","#, "7"), (r#""id":7,"#, "7"), ("", "")] {
            let line = format!(r#"{{{id}"type":"log","data":{{"message":"hi"}}}}"#);
            let signal = serde_json::from_str::<Signal>(&line).expect("a signal");
            assert_eq!(signal.id, expected);
            assert!(matches!(signal.action(), Ok(Action::Log(text)) if text == "hi"));
        }
    }
}
