use rivule_config::{Properties, any_case};
use serde::{Deserialize, Serialize};

use super::Error;
use super::expression::Expression;
use super::probe::Probe;

#[derive(Debug)]
pub enum Predicate {
    Topic(Expression),
    Tombstone,
    Header(Box<str>),
    Field(Match),
}

#[derive(Debug)]
pub struct Condition {
    pub predicate: Predicate,
    pub negate: bool,
}

#[derive(Debug)]
pub struct Match {
    path: Box<[Box<str>]>,
    pattern: Expression,
    unevaluable: Unevaluable,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    #[default]
    Full,
    Partial,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Unevaluable {
    #[default]
    Ignore,
    Fail,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum Settings {
    #[serde(rename = "org.apache.kafka.connect.transforms.predicates.TopicNameMatches")]
    Topic { pattern: String },
    #[serde(rename = "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone")]
    Tombstone {},
    #[serde(rename = "org.apache.kafka.connect.transforms.predicates.HasHeaderKey")]
    Header { name: String },
    #[serde(rename = "io.debezium.transforms.predicates.FieldValueMatches")]
    Field {
        field: String,
        pattern: String,
        #[serde(rename = "match.mode", default, deserialize_with = "any_case")]
        mode: Mode,
        #[serde(rename = "unevaluable.value", default, deserialize_with = "any_case")]
        unevaluable: Unevaluable,
    },
}

fn whole(pattern: &str) -> Result<Expression, Error> {
    Expression::whole(pattern, false)
}

impl Predicate {
    pub fn check(properties: &Properties, name: &str) -> Result<(), Error> {
        Self::try_from(properties.section::<Settings>(&format!("debezium.predicates.{name}."))?)
            .map(drop)
    }
}

impl TryFrom<Settings> for Predicate {
    type Error = Error;

    fn try_from(settings: Settings) -> Result<Self, Error> {
        Ok(match settings {
            Settings::Topic { pattern } => Self::Topic(whole(&pattern)?),
            Settings::Tombstone {} => Self::Tombstone,
            Settings::Header { name } => Self::Header(name.into()),
            Settings::Field { field, pattern, mode, unevaluable } => {
                if field.split('.').chain([&*pattern]).any(|part| part.trim().is_empty()) {
                    return Err(Error::FieldPath(field.into()));
                }
                Self::Field(Match {
                    path: field.split('.').map(Into::into).collect(),
                    pattern: match mode {
                        Mode::Full => whole(&pattern)?,
                        Mode::Partial => Expression::find(&pattern)?,
                    },
                    unevaluable,
                })
            }
        })
    }
}

impl Match {
    pub fn test(&self, value: &impl Serialize) -> Result<bool, Error> {
        let test = &|text: &str| self.pattern.is_match(text);
        match value.serialize(Probe { path: &self.path, test }) {
            Err(_) if self.unevaluable == Unevaluable::Fail => {
                Err(Error::Unevaluable(self.path.join(".").into()))
            }
            found => Ok(found.unwrap_or(false)),
        }
    }
}

impl Condition {
    pub const KEYS: [&'static str; 2] = ["predicate", "negate"];

    pub fn new(properties: &Properties, section: &str) -> Result<Option<Self>, Error> {
        let Some(name) = properties.get(&format!("{section}predicate")).map(str::trim) else {
            return Ok(None);
        };
        let mut known = properties.get("debezium.predicates").unwrap_or_default().split(',');
        if !known.any(|known| known.trim() == name) {
            return Err(Error::UnknownPredicate(name.into()));
        }
        let predicate =
            properties.section::<Settings>(&format!("debezium.predicates.{name}."))?.try_into()?;
        let negate = match properties.get(&format!("{section}negate")).map(str::trim) {
            Some(text) if text.eq_ignore_ascii_case("true") => true,
            Some(text) if !text.eq_ignore_ascii_case("false") => {
                return Err(Error::Negate(text.into()));
            }
            _ => false,
        };
        Ok(Some(Self { predicate, negate }))
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use serde::Serialize;

    use super::{Match, Predicate, Properties, Settings};

    #[derive(Serialize)]
    struct Row<'a> {
        text: &'a str,
        real: f64,
        wrapped: Wrapped,
        none: Option<i32>,
        list: [i32; 2],
    }

    #[derive(Serialize)]
    struct Wrapped(Option<u64>);

    #[derive(Serialize)]
    struct Event<'a> {
        before: Option<Row<'a>>,
        after: Option<Row<'a>>,
    }

    const EVENT: Event<'_> = Event {
        before: None,
        after: Some(Row {
            text: "paid",
            real: 1e19,
            wrapped: Wrapped(Some(7)),
            none: None,
            list: [1, 2],
        }),
    };

    fn field(path: &str, pattern: &str, more: &str) -> Result<Match, Box<dyn StdError>> {
        let text = format!(
            "type=io.debezium.transforms.predicates.FieldValueMatches\nfield={path}\n\
             pattern={pattern}\n{more}"
        );
        match Properties::parse(&text)?.section::<Settings>("")?.try_into()? {
            Predicate::Field(field) => Ok(field),
            _ => Err("not a field predicate".into()),
        }
    }

    #[test]
    fn fields_match_by_their_java_text() -> Result<(), Box<dyn StdError>> {
        let cases = [
            ("after.text", "paid", "", true),
            ("after.text", "pai", "", false),
            ("after.text", "^pai", "match.mode= Partial", true),
            ("after.real", "1\\\\.0E19", "", true),
            ("after.wrapped", "7", "", true),
            ("after.none", ".*", "", false),
            ("after.list", ".*", "", false),
            ("after.text.more", ".*", "", false),
            ("before.text", ".*", "", false),
            ("missing", ".*", "", false),
            ("after", ".*", "", false),
        ];
        for (path, pattern, more, expected) in cases {
            assert_eq!(field(path, pattern, more)?.test(&EVENT)?, expected, "{path} {pattern}");
            let strict = field(path, pattern, "unevaluable.value=FAIL")?.test(&EVENT);
            assert_eq!(strict.is_err(), pattern == ".*", "{path} {pattern}");
        }
        assert!(field("after..text", "a", "").is_err() && field("a", "", "").is_err());
        Ok(())
    }

    #[test]
    fn a_match_uses_no_heap() -> Result<(), Box<dyn StdError>> {
        let of = field("after.text", "pa.d", "")?;
        let mut found = of.test(&EVENT)?;
        let heap = measure(|| found &= of.test(&EVENT).is_ok_and(|found| found));
        assert_eq!((found, heap.count_total), (true, 0));
        Ok(())
    }
}
