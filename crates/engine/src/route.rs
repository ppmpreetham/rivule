use regex::Regex;
use rivule_config::{any_case, flag};
use rivule_core::{Adjustment, NameKind, Namer};
use serde::Deserialize;
use std::borrow::Cow;

use super::Error;

#[derive(Debug)]
pub struct Route {
    pub topic: Pattern,
    identity: Option<Identity>,
    pub logical: bool,
    names: Option<Namer>,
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
    #[serde(rename = "schema.name.adjustment.mode", default, deserialize_with = "any_case")]
    adjustment: Adjustment,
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
pub struct Destination {
    pub topic: String,
    pub key_name: Option<String>,
    pub value_name: String,
    pub envelope_name: String,
    pub identity: Option<(Box<str>, Box<str>)>,
}

const fn enabled() -> bool {
    true
}

pub fn adjusted(names: Option<Namer>, name: String) -> String {
    match names.map(|names| names.adjust(&name)) {
        Some(Cow::Owned(adjusted)) => adjusted,
        _ => name,
    }
}

impl Destination {
    pub fn retopic(&self, topic: &str) -> Self {
        Self {
            topic: topic.into(),
            key_name: self.key_name.as_deref().map(Into::into),
            value_name: self.value_name.as_str().into(),
            envelope_name: self.envelope_name.as_str().into(),
            identity: self
                .identity
                .as_ref()
                .map(|(name, value)| (name.as_ref().into(), value.as_ref().into())),
        }
    }

    pub fn new(topic: &str, names: Option<Namer>) -> Self {
        let name = |suffix: &str| adjusted(names, format!("{topic}.{suffix}"));
        Self {
            key_name: None,
            value_name: name("Value"),
            envelope_name: name("Envelope"),
            identity: None,
            topic: topic.into(),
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
        self.regex.is_match(text).then(|| self.regex.replace(text, &*self.replacement).into_owned())
    }
}

impl TryFrom<RegexSettings> for Route {
    type Error = Error;

    fn try_from(settings: RegexSettings) -> Result<Self, Error> {
        let topic = Pattern::new(&settings.regex, &settings.replacement)?;
        Ok(Self { topic, identity: None, logical: false, names: None })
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
            names: (settings.adjustment != Adjustment::None)
                .then_some(Namer { adjustment: settings.adjustment, kind: NameKind::Schema }),
        })
    }

    pub fn renames(&self, topic: &str) -> bool {
        self.topic
            .apply(topic)
            .is_some_and(|renamed| renamed != topic && !(self.logical && renamed.is_empty()))
    }

    pub fn apply(&self, from: Destination, envelope: bool) -> Destination {
        let renames = envelope && self.logical;
        let Some(topic) = self.topic.apply(&from.topic) else { return from };
        if self.logical && topic.is_empty() {
            tracing::warn!(
                "Routing regex returned an empty topic name, propagating original record"
            );
            return from;
        }
        let identity = self.identity.as_ref().map(|Identity { name, pattern }| {
            let value = pattern.as_ref().and_then(|pattern| pattern.apply(&from.topic));
            (name.as_ref().into(), value.as_deref().unwrap_or(&from.topic).into())
        });
        Destination {
            key_name: if self.logical {
                Some(adjusted(self.names, format!("{topic}.Key")))
            } else {
                from.key_name
            },
            value_name: if renames {
                adjusted(self.names, format!("{topic}.Value"))
            } else {
                from.value_name
            },
            envelope_name: if renames {
                adjusted(self.names, format!("{topic}.Envelope"))
            } else {
                from.envelope_name
            },
            identity: identity.or(from.identity),
            topic,
        }
    }
}
