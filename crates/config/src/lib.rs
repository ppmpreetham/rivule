use std::fmt::{Display, Formatter, Result as Formatted};

use encoding_rs::UTF_8;
use fancy_regex::Regex;
use java_properties::PropertiesIter;
use serde::de::value::StringDeserializer;
use serde::de::{DeserializeOwned, IntoDeserializer, Visitor};
use serde::{Deserialize, Deserializer};

mod uri;

pub use uri::{JavaUri, UriError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the properties file is not valid")]
    Syntax(#[from] java_properties::PropertiesError),
    #[error("the options under {0} are not valid: {1}")]
    Section(Box<str>, envy::Error),
    #[error("the pattern {0} is not valid")]
    Pattern(Box<str>, #[source] Box<fancy_regex::Error>),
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
        self.filtered(prefix, |key| !excluded.iter().any(|name| is_under(key, name)))
    }

    pub fn section_within<T: DeserializeOwned>(
        &self,
        prefix: &str,
        included: &[&str],
    ) -> Result<T, Error> {
        self.filtered(prefix, |key| included.iter().any(|name| is_under(key, name)))
    }

    fn filtered<T: DeserializeOwned>(
        &self,
        prefix: &str,
        keep: impl Fn(&str) -> bool,
    ) -> Result<T, Error> {
        let pairs = self
            .pairs(prefix)
            .filter(|(key, _)| keep(key))
            .map(|(key, value)| (key.to_owned(), java_trim(value).to_owned()));
        envy::from_iter(pairs).map_err(|error| Error::Section(prefix.into(), error))
    }

    pub fn lenient<T: DeserializeOwned>(
        &self,
        prefix: &str,
        excluded: &[&str],
    ) -> Result<T, Error> {
        let Lenient(value, ignored) = self.section_without(prefix, excluded)?;
        self.ignore(prefix, ignored);
        Ok(value)
    }

    pub fn lenient_within<T: DeserializeOwned>(
        &self,
        prefix: &str,
        included: &[&str],
    ) -> Result<T, Error> {
        let Lenient(value, ignored) = self.section_within(prefix, included)?;
        self.ignore(prefix, ignored);
        Ok(value)
    }

    fn ignore(&self, prefix: &str, ignored: Vec<String>) {
        for key in ignored {
            let key = self
                .pairs(prefix)
                .find(|(name, _)| name.eq_ignore_ascii_case(&key))
                .map_or(key.as_str(), |(name, _)| name);
            ignored_option(prefix, key);
        }
    }
}

pub fn ignored_option(prefix: &str, key: &str) {
    tracing::warn!("the option {prefix}{key} is ignored");
}

#[must_use]
pub fn fields<T: DeserializeOwned>() -> &'static [&'static str] {
    let mut names = None;
    let _ = T::deserialize(Fields(&mut names));
    names.unwrap_or_default()
}

struct Fields<'n>(&'n mut Option<&'static [&'static str]>);

impl<'de> Deserializer<'de> for Fields<'_> {
    type Error = serde::de::value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
        Err(serde::de::Error::custom("not a struct"))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, Self::Error> {
        *self.0 = Some(fields);
        Err(serde::de::Error::custom("only the field names are read"))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier
        ignored_any
    }
}

struct Lenient<T>(T, Vec<String>);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Lenient<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut ignored = Vec::new();
        let value =
            serde_ignored::deserialize(deserializer, |path| ignored.push(path.to_string()))?;
        Ok(Self(value, ignored))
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
        let shared = self
            .pairs(shared)
            .filter(|(key, _)| !key.is_empty() && !skipped.iter().any(|name| is_under(key, name)));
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

#[must_use]
pub fn split_patterns(list: &str) -> Vec<String> {
    let list = list.replace("\\,", "\0");
    list.split(',').map(|pattern| java_trim(pattern).replace('\0', ",")).collect()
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

const SANITIZE_PATTERN: &str = "custom.sanitize.pattern";

pub struct Masked<F> {
    pairs: F,
    pattern: Option<Regex>,
}

impl<'a, F, I> Masked<F>
where
    F: Fn() -> I,
    I: Iterator<Item = (&'a str, &'a str)>,
{
    pub fn new(pairs: F) -> Result<Self, Error> {
        let custom = pairs().filter(|(key, _)| *key == SANITIZE_PATTERN).last();
        let pattern = custom.map(|(_, pattern)| full_match(pattern)).transpose()?;
        Ok(Self { pairs, pattern })
    }
}

fn full_match(pattern: &str) -> Result<Regex, Error> {
    let invalid = |error| Error::Pattern(pattern.into(), Box::new(error));
    Regex::new(pattern).map_err(invalid)?;
    Regex::new(&format!("^(?:{pattern})$")).map_err(invalid)
}

impl<'a, F, I> Display for Masked<F>
where
    F: Fn() -> I,
    I: Iterator<Item = (&'a str, &'a str)>,
{
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Formatted {
        let secret = |key| match &self.pattern {
            Some(pattern) => pattern.is_match(key).unwrap_or(true),
            None => is_secret(key),
        };
        if self.pattern.is_some() && secret(SANITIZE_PATTERN) {
            return formatter.write_str("[FAILED toString()]");
        }
        formatter.write_str("{")?;
        for (at, (key, value)) in (self.pairs)().enumerate() {
            let value = if secret(key) { "********" } else { value };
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

#[must_use]
pub fn java_double(text: &str) -> Option<f64> {
    let text = java_trim(text);
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let negative = text.starts_with('-');
    match body {
        "NaN" => return Some(f64::NAN),
        "Infinity" if negative => return Some(f64::NEG_INFINITY),
        "Infinity" => return Some(f64::INFINITY),
        _ => {}
    }
    let number = text.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(text);
    let digits = number.strip_prefix(['+', '-']).unwrap_or(number);
    if let Some(hex) = digits.strip_prefix("0x").or_else(|| digits.strip_prefix("0X")) {
        return hex_double(hex).map(|value| if negative { -value } else { value });
    }
    let plain =
        |byte: u8| byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'E' | b'+' | b'-');
    if !digits.bytes().all(plain)
        || !digits.starts_with(|first: char| first == '.' || first.is_ascii_digit())
    {
        return None;
    }
    number.parse().ok()
}

fn hex_double(text: &str) -> Option<f64> {
    let (mantissa, exponent) = text.split_once(['p', 'P'])?;
    let exponent = exponent.strip_prefix('+').unwrap_or(exponent);
    let unsigned = exponent.strip_prefix('-').unwrap_or(exponent);
    if unsigned.is_empty() || !unsigned.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let limit = if exponent.starts_with('-') { -4096 } else { 4096 };
    let exponent = exponent.parse::<i64>().unwrap_or(limit);
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let (mut bits, mut shift, mut sticky) = (0_u128, 0_i64, false);
    for (at, symbol) in whole.chars().chain(fraction.chars()).enumerate() {
        let digit = u128::from(symbol.to_digit(16)?);
        let fractional = at >= whole.len();
        if bits >> 124 == 0 {
            bits = bits << 4 | digit;
            shift -= if fractional { 4 } else { 0 };
        } else {
            sticky |= digit != 0;
            shift += if fractional { 0 } else { 4 };
        }
    }
    let bits = bits | u128::from(sticky);
    let scale = exponent.saturating_add(shift).clamp(-2200, 2200);
    let scale = i32::try_from(scale).ok()?;
    let half = scale / 2;
    let value = bits as f64;
    Some(value * 2_f64.powi(half) * 2_f64.powi(scale - half))
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::{Masked, Properties, flag, int, is_secret, items, java_double};

    #[test]
    fn doubles_are_read_as_javas_parse_double() {
        let read = |text| java_double(text).map(f64::to_bits);
        assert_eq!(read(" 2.5 "), Some(2.5_f64.to_bits()));
        assert_eq!(read("+1e2d"), Some(100_f64.to_bits()));
        assert_eq!(read(".5"), Some(0.5_f64.to_bits()));
        assert_eq!(read("0.1f"), Some(0.1_f64.to_bits()));
        assert_eq!(read("-Infinity"), Some(f64::NEG_INFINITY.to_bits()));
        assert!(java_double("NaN").is_some_and(f64::is_nan));
        assert_eq!(read("0x1p3"), Some(8_f64.to_bits()));
        assert_eq!(read("-0X1.8P-1d"), Some((-0.75_f64).to_bits()));
        assert_eq!(read("0x.4p0"), Some(0.25_f64.to_bits()));
        assert_eq!(java_double("0x1"), None);
        assert_eq!(java_double("0xp1"), None);
        for refused in ["inf", "infinity", "nan", "", "d", "e5", "1x", "+-1"] {
            assert_eq!(java_double(refused), None, "{refused}");
        }
    }

    #[test]
    fn secrets_are_masked_like_configuration_with_masked_passwords() -> Result<(), super::Error> {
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
        let shown = Masked::new(|| pairs.iter().copied())?.to_string();
        assert_eq!(shown, "{client.id=h, sasl.password=********}");
        Ok(())
    }

    #[test]
    fn a_custom_sanitize_pattern_replaces_the_default_one() -> Result<(), super::Error> {
        let pairs = [
            ("sasl.password", "p"),
            ("api.Token", "t"),
            ("api.token", "u"),
            ("custom.sanitize.pattern", ".*\\.token$|.*\\.credential$"),
        ];
        let shown = Masked::new(|| pairs.iter().copied())?.to_string();
        assert_eq!(
            shown,
            "{sasl.password=p, api.Token=t, api.token=********, \
             custom.sanitize.pattern=.*\\.token$|.*\\.credential$}"
        );
        for broken in ["(", "a)|(b"] {
            let pairs = [("custom.sanitize.pattern", broken)];
            assert!(Masked::new(|| pairs.iter().copied()).is_err(), "{broken}");
        }
        let itself = [("custom.sanitize.pattern", ".*"), ("a", "b")];
        let shown = Masked::new(|| itself.iter().copied())?.to_string();
        assert_eq!(shown, "[FAILED toString()]");
        Ok(())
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

    #[derive(Debug, PartialEq, Eq, Deserialize)]
    struct Loose {
        port: u16,
    }

    #[test]
    fn lenient_sections_ignore_unknown_keys_like_java() {
        let properties =
            Properties::parse("x.port=5\nx.Other.Key=1\nx.skip.me=2").expect("properties");
        let loose: Loose = properties.lenient("x.", &["skip."]).expect("lenient");
        assert_eq!(loose, Loose { port: 5 });
        let within: Loose = properties.section_within("x.", &["port"]).expect("within");
        assert_eq!(within, Loose { port: 5 });
        assert!(properties.lenient::<Loose>("y.", &[]).is_err());
        let within: Loose = properties.lenient_within("x.", &["port", "Other."]).expect("within");
        assert_eq!(within, Loose { port: 5 });
    }

    #[test]
    fn field_names_are_read_from_the_struct() {
        assert_eq!(super::fields::<Section>(), ["port", "a.b"]);
        assert_eq!(super::fields::<u32>(), <[&str; 0]>::default());
    }

    #[test]
    fn unknown_keys_are_errors() {
        let properties = Properties::parse(TEXT).expect("properties");
        assert!(properties.section::<Section>("x.").is_err());
    }
}
