use std::borrow::Cow;

use regex::Regex;
use rivule_config::flag;
use serde::Deserialize;

use super::Error;

#[derive(Debug)]
pub struct Route {
    pub topic: Pattern,
    identity: Option<Identity>,
    pub logical: bool,
}

#[derive(Debug)]
struct Identity {
    name: Box<str>,
    pattern: Option<Pattern>,
}

#[derive(Debug)]
pub struct Pattern {
    regex: Regex,
    replacement: Box<str>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "topic.regex")]
    regex: String,
    #[serde(rename = "topic.replacement")]
    replacement: String,
    #[serde(rename = "key.enforce.uniqueness", default = "enabled", deserialize_with = "flag")]
    unique: bool,
    #[serde(rename = "key.field.name")]
    field: Option<String>,
    #[serde(rename = "key.field.regex")]
    field_regex: Option<String>,
    #[serde(rename = "key.field.replacement", default)]
    field_replacement: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegexSettings {
    #[serde(rename = "type")]
    _type: String,
    regex: String,
    replacement: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Destination<'a> {
    pub topic: Cow<'a, str>,
    pub key_name: String,
    pub value_name: String,
    pub envelope_name: String,
    pub identity: Option<(Box<str>, Box<str>)>,
    pub renamed: bool,
}

const fn enabled() -> bool {
    true
}

impl<'a> Destination<'a> {
    pub fn new(topic: Cow<'a, str>) -> Self {
        Self {
            key_name: format!("{topic}.Key"),
            value_name: format!("{topic}.Value"),
            envelope_name: format!("{topic}.Envelope"),
            identity: None,
            renamed: false,
            topic,
        }
    }
}

impl Pattern {
    pub fn new(regex: &str, replacement: &str) -> Result<Self, Error> {
        let groups = Regex::new(r"\$(\d+)")?;
        Ok(Self {
            regex: Regex::new(&format!("^(?:{})$", regex.trim()))?,
            replacement: groups.replace_all(replacement.trim(), "$${$1}").into(),
        })
    }

    pub fn apply(&self, text: &str) -> Option<String> {
        self.regex
            .is_match(text)
            .then(|| self.regex.replace(text, &*self.replacement).into_owned())
            .filter(|renamed| !renamed.is_empty())
    }
}

impl TryFrom<RegexSettings> for Route {
    type Error = Error;

    fn try_from(settings: RegexSettings) -> Result<Self, Error> {
        let topic = Pattern::new(&settings.regex, &settings.replacement)?;
        Ok(Self { topic, identity: None, logical: false })
    }
}

impl Route {
    pub fn new(settings: &RouteSettings, default_field: &str) -> Result<Self, Error> {
        let identity = |pattern| Identity {
            name: settings.field.as_deref().unwrap_or(default_field).into(),
            pattern,
        };
        let pattern = settings
            .field_regex
            .as_deref()
            .map(|regex| Pattern::new(regex, &settings.field_replacement))
            .transpose()?;
        Ok(Self {
            topic: Pattern::new(&settings.regex, &settings.replacement)?,
            identity: settings.unique.then(|| identity(pattern)),
            logical: true,
        })
    }

    pub fn apply<'a>(&self, from: Destination<'a>, envelope: bool) -> Destination<'a> {
        let renames = envelope && self.logical;
        let Some(topic) = self.topic.apply(&from.topic) else { return from };
        let identity = self.identity.as_ref().map(|Identity { name, pattern }| {
            let value = pattern.as_ref().and_then(|pattern| pattern.apply(&from.topic));
            (name.as_ref().into(), value.as_deref().unwrap_or(&from.topic).into())
        });
        Destination {
            key_name: if self.logical { format!("{topic}.Key") } else { from.key_name },
            value_name: if renames { format!("{topic}.Value") } else { from.value_name },
            envelope_name: if renames { format!("{topic}.Envelope") } else { from.envelope_name },
            identity: identity.or(from.identity),
            renamed: from.renamed || self.logical,
            topic: topic.into(),
        }
    }
}
