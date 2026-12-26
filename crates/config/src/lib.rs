use std::fmt::{Display, Formatter, Result as Formatted};

use encoding_rs::UTF_8;
use java_properties::PropertiesIter;
use serde::de::value::StringDeserializer;
use serde::de::{DeserializeOwned, IntoDeserializer};
use serde::{Deserialize, Deserializer};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the properties file is not valid")]
    Syntax(#[from] java_properties::PropertiesError),
    #[error("the options under {0} are not valid: {1}")]
    Section(Box<str>, envy::Error),
}

#[derive(Debug)]
pub struct Properties(Vec<(String, String)>);

impl Properties {
    pub fn parse(text: &str) -> Result<Self, Error> {
        let mut pairs = Vec::new();
        PropertiesIter::new_with_encoding(text.as_bytes(), UTF_8).read_into(|key, value| {
            match pairs.iter_mut().find(|(known, _): &&mut (String, String)| *known == key) {
                Some((_, old)) => *old = value,
                None => pairs.push((key, value)),
            }
        })?;
        Ok(Self(pairs))
    }

    pub fn pairs<'p>(&'p self, prefix: &'p str) -> impl Iterator<Item = (&'p str, &'p str)> {
        self.0
            .iter()
            .filter_map(move |(key, value)| Some((key.strip_prefix(prefix)?, value.as_str())))
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.iter().rfind(|(name, _)| name == key).map(|(_, value)| value.as_str())
    }

    pub fn set(&mut self, key: String, value: String) {
        match self.0.iter_mut().rfind(|(name, _)| *name == key) {
            Some((_, old)) => *old = value,
            None => self.0.push((key, value)),
        }
    }

    pub fn section<T: DeserializeOwned>(&self, prefix: &str) -> Result<T, Error> {
        self.section_without(prefix, &[])
    }

    pub fn section_without<T: DeserializeOwned>(
        &self,
        prefix: &str,
        excluded: &[&str],
    ) -> Result<T, Error> {
        let pairs = self
            .pairs(prefix)
            .filter(|(key, _)| !excluded.iter().any(|name| is_under(key, name)))
            .map(|(key, value)| (key.to_owned(), java_trim(value).to_owned()));
        envy::from_iter(pairs).map_err(|error| Error::Section(prefix.into(), error))
    }
}

impl Properties {
    pub fn layered<T: DeserializeOwned>(
        &self,
        shared: &str,
        own: &str,
        skipped: &[&str],
    ) -> Result<T, Error> {
        let mut pairs = Vec::new();
        let shared =
            self.pairs(shared).filter(|(key, _)| !skipped.iter().any(|name| is_under(key, name)));
        for (key, value) in shared.chain(self.pairs(own)) {
            let value = java_trim(value);
            match pairs.iter_mut().find(|(known, _): &&mut (&str, &str)| *known == key) {
                Some((_, old)) => *old = value,
                None => pairs.push((key, value)),
            }
        }
        let pairs = pairs.into_iter().map(|(key, value)| (key.to_owned(), value.to_owned()));
        envy::from_iter(pairs).map_err(|error| Error::Section(own.into(), error))
    }
}

#[must_use]
pub fn java_trim(text: &str) -> &str {
    text.trim_matches(|char| char <= ' ')
}

pub fn java_split(text: &str, separator: char) -> impl Iterator<Item = &str> {
    let kept = text.trim_end_matches(separator);
    kept.split(separator).filter(move |_| text.is_empty() || !kept.is_empty())
}

const SECRETS: [&str; 9] = [
    "secret",
    "password",
    "token",
    "sasl.jaas.config",
    "basic.auth.user.info",
    "credentials.json",
    "connectionstring",
    "connection.string",
    "authorization",
];

#[must_use]
pub fn is_secret(key: &str) -> bool {
    let key = key.as_bytes();
    SECRETS.iter().any(|end| {
        key.len() >= end.len() && key[key.len() - end.len()..].eq_ignore_ascii_case(end.as_bytes())
    })
}

pub struct Masked<F>(pub F);

impl<'a, F, I> Display for Masked<F>
where
    F: Fn() -> I,
    I: Iterator<Item = (&'a str, &'a str)>,
{
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Formatted {
        formatter.write_str("{")?;
        for (at, (key, value)) in (self.0)().enumerate() {
            let value = if is_secret(key) { "********" } else { value };
            let comma = if at == 0 { "" } else { ", " };
            write!(formatter, "{comma}{key}={value}")?;
        }
        formatter.write_str("}")
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Entries<'t> {
    pub field: &'static str,
    pub text: &'t str,
    pub separator: char,
    pub valid: fn(&str) -> bool,
    pub expecting: &'static str,
}

impl<'t> Entries<'t> {
    fn invalid(self) -> impl Iterator<Item = &'t str> {
        java_split(self.text, self.separator).filter(move |entry| !(self.valid)(entry))
    }

    #[must_use]
    pub fn is_valid(self) -> bool {
        !self.text.is_empty() && self.invalid().next().is_none()
    }
}

impl Display for Entries<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Formatted {
        let Self { field, expecting, .. } = *self;
        let empty = self.text.is_empty();
        if empty {
            write!(formatter, "The '{field}' value is invalid: Must not be empty")?;
        }
        for (at, entry) in self.invalid().enumerate() {
            let space = if at == 0 && !empty { "" } else { " " };
            write!(
                formatter,
                "{space}The '{field}' value is invalid: {entry} has an invalid format (expecting '{expecting}')"
            )?;
        }
        Ok(())
    }
}

fn is_under(key: &str, name: &str) -> bool {
    key.strip_prefix(name)
        .is_some_and(|rest| rest.is_empty() || name.ends_with('.') || rest.starts_with('.'))
}

pub fn flag<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    let text = String::deserialize(deserializer)?.to_ascii_lowercase();
    text.parse().map_err(serde::de::Error::custom)
}

pub fn any_case<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    let text = String::deserialize(deserializer)?.to_ascii_lowercase();
    let text: StringDeserializer<D::Error> = text.into_deserializer();
    T::deserialize(text)
}

pub fn items<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    let text = String::deserialize(deserializer)?;
    text.split(',')
        .map(java_trim)
        .filter(|item| !item.is_empty())
        .map(|item| T::deserialize(item.into_deserializer()))
        .collect()
}

pub fn int<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    let text = String::deserialize(deserializer)?;
    java_int(&text).ok_or_else(|| serde::de::Error::custom("An non-negative integer is expected"))
}

#[must_use]
pub fn java_int<T: TryFrom<i32>>(text: &str) -> Option<T> {
    T::try_from(text.parse::<i32>().ok()?).ok()
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::{Masked, Properties, flag, int, is_secret, items};

    #[test]
    fn secrets_are_masked_like_configuration_with_masked_passwords() {
        for key in [
            "ssl.key.password",
            "SASL.JAAS.CONFIG",
            "a.Token",
            "x.basic.auth.user.info",
            "registry.auth.client-secret",
        ] {
            assert!(is_secret(key), "{key}");
        }
        for key in ["password.file", "tokens", "basic.auth.user.info.x", "bootstrap.servers"] {
            assert!(!is_secret(key), "{key}");
        }
        let pairs = [("client.id", "h"), ("sasl.password", "p")];
        let shown = Masked(|| pairs.iter().copied()).to_string();
        assert_eq!(shown, "{client.id=h, sasl.password=********}");
    }

    #[derive(Debug, PartialEq, Eq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Section {
        #[serde(rename = "port")]
        port: u16,
        #[serde(rename = "a.b", default, deserialize_with = "flag")]
        flag: bool,
    }

    #[derive(Debug, PartialEq, Eq, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Item {
        Sink,
        Log,
    }

    #[derive(Debug, PartialEq, Eq, Deserialize)]
    struct Lists {
        #[serde(default, deserialize_with = "items")]
        channels: Vec<Item>,
        #[serde(default, deserialize_with = "int")]
        retries: u32,
    }

    #[test]
    fn list_items_are_trimmed_and_ints_stop_at_java_int() {
        let read = |text: &str| Properties::parse(text).expect("properties").section::<Lists>("x.");
        let lists = read("x.channels= sink , log,,\n").expect("lists");
        assert_eq!(lists.channels, [Item::Sink, Item::Log]);
        assert_eq!(read("x.retries=2147483647").expect("lists").retries, 2_147_483_647);
        assert!(read("x.retries=2147483648").is_err());
        assert!(read("x.retries=-1").is_err());
    }

    const TEXT: &str = "x.port=5\nx.a.b=TRUE\nx.more.c=1\n";

    #[test]
    fn a_section_reads_its_own_keys() {
        let properties = Properties::parse(TEXT).expect("properties");
        let section = properties.section_without::<Section>("x.", &["more."]).expect("section");
        assert_eq!(section, Section { port: 5, flag: true });
        assert!(properties.section_without::<Section>("x.", &["mor"]).is_err());
    }

    #[test]
    fn text_is_utf_8_and_the_last_value_wins() {
        let properties = Properties::parse("a=1\na=gr\u{f6}\u{df}e\n").expect("properties");
        assert_eq!(properties.get("a"), Some("gr\u{f6}\u{df}e"));
        assert_eq!(properties.pairs("").count(), 1);
    }

    #[test]
    fn lists_split_like_java_and_name_every_invalid_entry() {
        let split = |text| super::java_split(text, ';').collect::<Vec<_>>();
        assert_eq!(split(""), [""]);
        assert_eq!(super::java_split(";;", ';').next(), None);
        assert_eq!(split(";a;;b;;"), ["", "a", "", "b"]);
        assert_eq!(super::java_split("k=", '=').collect::<Vec<_>>(), ["k"]);
        let entries = |text| super::Entries {
            field: "f",
            text,
            separator: ';',
            valid: |entry| entry.contains(':'),
            expecting: "x:y",
        };
        assert!(entries("a:b;c:d").is_valid());
        assert!(!entries("").is_valid());
        assert_eq!(
            entries("").to_string(),
            "The 'f' value is invalid: Must not be empty The 'f' value is invalid:  has an invalid format (expecting 'x:y')"
        );
        assert_eq!(
            entries("a;b:c; d").to_string(),
            "The 'f' value is invalid: a has an invalid format (expecting 'x:y') The 'f' value is invalid:  d has an invalid format (expecting 'x:y')"
        );
    }

    #[test]
    fn values_are_trimmed_like_java() {
        assert_eq!(super::java_trim("\u{1} a\u{a0} \t"), "a\u{a0}");
    }

    #[test]
    fn unknown_keys_are_errors() {
        let properties = Properties::parse(TEXT).expect("properties");
        assert!(properties.section::<Section>("x.").is_err());
    }
}
