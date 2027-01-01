use std::fmt::Write;

use hashlink::LruCache;
use rivule_config::{Properties, is_secret, java_int, java_trim};
use serde::Deserialize;

use super::Error;
use super::problems::Problems;

const LONGEST: usize = 249;
const SCHEMA: &str = "io.debezium.schema.SchemaTopicNamingStrategy";
const UNICODE: &str = "io.debezium.schema.SchemaUnicodeTopicNamingStrategy";
const STRATEGY: &str = "topic.naming.strategy";
const JAVA_STRATEGIES: [&str; 4] = [
    "io.debezium.schema.DefaultTopicNamingStrategy",
    "io.debezium.schema.DefaultUnicodeTopicNamingStrategy",
    "io.debezium.schema.DefaultRegexTopicNamingStrategy",
    "io.debezium.schema.SchemaRegexTopicNamingStrategy",
];
const PREFIX: &str = "topic.prefix";
const FORMAT: &str =
    "has invalid format (only the underscore, hyphen, dot and alphanumeric characters are allowed)";
const KEYWORDS: [&str; 54] = [
    "_",
    "abstract",
    "assert",
    "boolean",
    "break",
    "byte",
    "case",
    "catch",
    "char",
    "class",
    "const",
    "continue",
    "default",
    "do",
    "double",
    "else",
    "enum",
    "extends",
    "false",
    "final",
    "finally",
    "float",
    "for",
    "goto",
    "if",
    "implements",
    "import",
    "instanceof",
    "int",
    "interface",
    "long",
    "native",
    "new",
    "null",
    "package",
    "private",
    "protected",
    "public",
    "return",
    "short",
    "static",
    "strictfp",
    "super",
    "switch",
    "synchronized",
    "this",
    "throw",
    "throws",
    "transient",
    "true",
    "try",
    "void",
    "volatile",
    "while",
];

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    prefix: String,
    #[serde(rename = "topic.naming.strategy", default)]
    strategy: Option<String>,
    #[serde(rename = "topic.delimiter", default = "default_delimiter")]
    delimiter: String,
    #[serde(rename = "topic.cache.size", default)]
    cache: Option<String>,
    #[serde(rename = "topic.transaction", default = "default_transaction")]
    transaction: String,
    #[serde(rename = "topic.heartbeat.prefix", default = "default_heartbeat")]
    heartbeat_prefix: String,
    #[serde(rename = "topic.heartbeat.name", default)]
    heartbeat_name: String,
}

fn default_delimiter() -> String {
    ".".into()
}

fn default_transaction() -> String {
    "transaction".into()
}

fn default_heartbeat() -> String {
    "__debezium-heartbeat".into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Replacement {
    Underscore,
    Unicode,
}

impl Replacement {
    fn of(class: &str) -> Option<Self> {
        match class {
            SCHEMA => Some(Self::Underscore),
            UNICODE => Some(Self::Unicode),
            _ => None,
        }
    }

    const fn class(self) -> &'static str {
        match self {
            Self::Underscore => SCHEMA,
            Self::Unicode => UNICODE,
        }
    }

    fn valid(self, unit: u16) -> Option<char> {
        let char = u8::try_from(unit).ok().map(char::from)?;
        let valid = char.is_ascii_alphanumeric()
            || matches!(char, '.' | '-')
            || (char == '_' && self == Self::Underscore);
        valid.then_some(char)
    }

    fn push(self, unit: u16, out: &mut String) {
        match self {
            Self::Underscore => out.push('_'),
            Self::Unicode if unit <= 0xff => write!(out, "_u00{unit:x}").unwrap_or_default(),
            Self::Unicode => write!(out, "_u{unit:x}").unwrap_or_default(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error("Unable to validate config.")]
    Unvalidated,
    #[error("Maximum capacity has to be at least twice the concurrencyLevel")]
    Capacity,
    #[error("java.lang.IllegalArgumentException")]
    Negative,
}

pub const fn topic_char(char: char) -> bool {
    char.is_ascii_alphanumeric() || matches!(char, '.' | '_' | '-')
}

fn valid_topic(name: &str) -> bool {
    !name.is_empty() && name.chars().all(topic_char)
}

fn java_name(name: &str) -> bool {
    name.split('.').all(|part| {
        let mut chars = part.chars();
        chars.next().is_some_and(|first| first.is_alphabetic() || matches!(first, '_' | '$'))
            && chars.all(|char| char.is_alphanumeric() || matches!(char, '_' | '$'))
            && !KEYWORDS.contains(&part)
    })
}

pub fn check_naming(properties: &Properties, problems: &mut Problems) -> Result<(), Error> {
    let settings = properties.section::<Settings>("debezium.source.")?;
    if java_trim(&settings.prefix).is_empty() {
        problems.invalid(PREFIX, "A value is required");
    }
    if !valid_topic(&settings.prefix) {
        problems.report(
            PREFIX,
            format_args!("The '{PREFIX}' value is invalid: {} {FORMAT}", settings.prefix),
        );
    }
    match settings.strategy.as_deref() {
        Some(class) if !java_name(class) => {
            problems.invalid(STRATEGY, "A Java class name is expected");
        }
        Some(class) if JAVA_STRATEGIES.contains(&class) && Replacement::of(class).is_none() => {
            problems.refuse(Error::NamingStrategy(class.into()));
        }
        Some(class) if Replacement::of(class).is_none() => {
            problems.refuse(Error::UnknownClass(class.into()));
        }
        _ => {}
    }
    Ok(())
}

#[derive(Debug)]
pub struct Naming {
    prefix: Box<str>,
    delimiter: Box<str>,
    transaction: Box<str>,
    heartbeat: Box<str>,
    replacement: Replacement,
    topics: LruCache<(Box<str>, Box<str>), Box<str>>,
}

impl Naming {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let mut problems = Problems::default();
        check_naming(properties, &mut problems)?;
        problems.finish()?;
        let settings = properties.section::<Settings>("debezium.source.")?;
        let replacement = settings.strategy.as_deref().and_then(Replacement::of);
        let replacement = replacement.unwrap_or(Replacement::Underscore);
        let class = replacement.class();
        let fail = |failure| Error::Strategy(class, failure);
        let checked = [
            (PREFIX, Some(&*settings.prefix)),
            ("topic.delimiter", Some(&*settings.delimiter)),
            ("topic.transaction", Some(&*settings.transaction)),
            ("topic.heartbeat.prefix", Some(&*settings.heartbeat_prefix)),
            (
                "topic.heartbeat.name",
                Some(&*settings.heartbeat_name).filter(|name| !name.is_empty()),
            ),
        ];
        let mut valid = true;
        let mut report = |field: &str, value: &str, problem: &dyn std::fmt::Display| {
            if is_secret(value) {
                tracing::error!("The '{field}' value ******** is invalid: {problem}");
            } else {
                tracing::error!("The '{field}' value '{value}' is invalid: {problem}");
            }
            valid = false;
        };
        if java_trim(&settings.prefix).is_empty() {
            report(PREFIX, &settings.prefix, &"A value is required");
        }
        let cache = settings.cache.as_deref();
        for (at, (field, value)) in checked.into_iter().enumerate() {
            if at == 2
                && let Some(text) = cache.filter(|text| java_int::<i32>(text).is_none())
            {
                report("topic.cache.size", text, &"An integer is expected");
            }
            if let Some(value) = value.filter(|value| !valid_topic(value)) {
                report(field, value, &format_args!("{value} {FORMAT}"));
            }
        }
        if !valid {
            return Err(fail(Failure::Unvalidated));
        }
        let capacity = cache.and_then(java_int::<i32>).unwrap_or(10_000);
        let capacity = match usize::try_from(capacity) {
            Err(_) => return Err(fail(Failure::Negative)),
            Ok(0) => return Err(fail(Failure::Capacity)),
            Ok(capacity) => capacity.min(1 << 30),
        };
        tracing::info!("Loading the custom topic naming strategy plugin: {class}");
        let heartbeat = if settings.heartbeat_name.is_empty() {
            [&*settings.heartbeat_prefix, &settings.delimiter, &settings.prefix].concat()
        } else {
            settings.heartbeat_name
        };
        let transaction = [&*settings.prefix, &settings.delimiter, &settings.transaction].concat();
        Ok(Self {
            prefix: settings.prefix.into(),
            delimiter: settings.delimiter.into(),
            transaction: transaction.into(),
            heartbeat: heartbeat.into(),
            replacement,
            topics: LruCache::new(capacity),
        })
    }

    #[must_use]
    pub fn transaction(&self) -> &str {
        &self.transaction
    }

    #[must_use]
    pub fn heartbeat(&self) -> &str {
        &self.heartbeat
    }

    pub fn data(&mut self, schema: &str, table: &str) -> String {
        let key = (Box::from(schema), Box::from(table));
        if let Some(topic) = self.topics.get(&key) {
            return topic.to_string();
        }
        let parts = [&*self.prefix, schema, table];
        let mut name = String::new();
        for part in parts.into_iter().filter(|part| !java_trim(part).is_empty()) {
            if !name.is_empty() {
                name.push_str(&self.delimiter);
            }
            name.push_str(part);
        }
        let topic = sanitized(name, self.replacement);
        self.topics.insert(key, topic.as_str().into());
        topic
    }
}

fn sanitized(name: String, replacement: Replacement) -> String {
    let mut changed = false;
    let mut clean = String::with_capacity(name.len());
    for unit in name.encode_utf16() {
        if let Some(char) = replacement.valid(unit) {
            clean.push(char);
        } else {
            changed = true;
            replacement.push(unit, &mut clean);
        }
    }
    if clean.len() > LONGEST {
        clean.truncate(LONGEST);
        changed = true;
    } else if clean == "." || clean == ".." {
        let mut dots = String::new();
        for _ in 0..clean.len() {
            replacement.push(u16::from(b'.'), &mut dots);
        }
        clean = dots;
        changed = true;
    }
    if !changed {
        return name;
    }
    tracing::warn!("Topic '{name}' name isn't a valid topic name, replacing it with '{clean}'.");
    clean
}

#[cfg(test)]
mod tests {
    use rivule_config::Properties;

    use super::super::Error;
    use super::super::problems::Problems;
    use super::{Failure, Naming, check_naming};

    fn naming(options: &str) -> Result<Naming, Error> {
        let text = format!("debezium.source.topic.prefix=srv\n{options}");
        Naming::new(&Properties::parse(&text).unwrap_or_else(|error| panic!("{error}")))
    }

    #[test]
    fn topics_are_joined_with_the_delimiter_like_java() -> Result<(), Error> {
        let mut dotted = naming("")?;
        assert_eq!(dotted.data("public", "a"), "srv.public.a");
        assert_eq!(dotted.transaction(), "srv.transaction");
        assert_eq!(dotted.heartbeat(), "__debezium-heartbeat.srv");
        let mut dashed = naming(
            "debezium.source.topic.delimiter=__\n\
            debezium.source.topic.heartbeat.prefix=hb\n",
        )?;
        assert_eq!(dashed.data("public", "a"), "srv__public__a");
        assert_eq!(dashed.transaction(), "srv__transaction");
        assert_eq!(dashed.heartbeat(), "hb__srv");
        let named = naming("debezium.source.topic.heartbeat.name=shared\n")?;
        assert_eq!(named.heartbeat(), "shared");
        Ok(())
    }

    #[test]
    fn invalid_topic_options_fail_the_strategy_like_java() {
        for bad in [
            "debezium.source.topic.delimiter=\n",
            "debezium.source.topic.delimiter=/\n",
            "debezium.source.topic.transaction=a b\n",
            "debezium.source.topic.heartbeat.prefix=a/b\n",
            "debezium.source.topic.heartbeat.name=a b\n",
            "debezium.source.topic.cache.size=ten\n",
        ] {
            let refused = naming(bad).err().map(|error| error.to_string());
            assert_eq!(
                refused.as_deref(),
                Some(
                    "Call to constructor of class io.debezium.schema.SchemaTopicNamingStrategy failed"
                ),
                "{bad}"
            );
        }
        let sized = |size: &str| {
            naming(&format!("debezium.source.topic.cache.size={size}\n")).err().map(|error| {
                matches!(error, Error::Strategy(_, Failure::Capacity | Failure::Negative))
            })
        };
        assert_eq!(
            [sized("0"), sized("-1"), sized("1"), sized("+2")],
            [Some(true), Some(true), None, None]
        );
        assert!(naming("debezium.source.topic.heartbeat.name=\n").is_ok());
    }

    #[test]
    fn data_topics_are_sanitized_like_java() -> Result<(), Error> {
        let mut naming = naming("")?;
        assert_eq!(naming.data(" ", "t"), "srv.t");
        assert_eq!(naming.data("s", "t\u{e9}\u{1f600}"), "srv.s.t___");
        let long = "x".repeat(300);
        let topic = naming.data("s", &long);
        assert_eq!(topic.len(), 249);
        assert!(topic.starts_with("srv.s.xxx"));
        Ok(())
    }

    #[test]
    fn the_unicode_strategy_escapes_like_java() -> Result<(), Error> {
        let mut unicode = naming(
            "debezium.source.topic.naming.strategy=io.debezium.schema.SchemaUnicodeTopicNamingStrategy\n",
        )?;
        assert_eq!(
            unicode.data("my_s", "t\u{e9}\t\u{1f600}"),
            "srv.my_u005fs.t_u00e9_u009_ud83d_ude00"
        );
        assert_eq!(unicode.data("s", "a-b.c"), "srv.s.a-b.c");
        Ok(())
    }

    #[test]
    fn the_topic_names_are_cached_like_java() -> Result<(), Error> {
        let mut cached = naming("debezium.source.topic.cache.size=1\n")?;
        assert_eq!(cached.data("s", "a b"), "srv.s.a_b");
        assert_eq!(cached.topics.len(), 1);
        assert_eq!(cached.data("s", "c"), "srv.s.c");
        assert_eq!(cached.topics.len(), 1);
        Ok(())
    }

    #[test]
    fn the_strategy_and_prefix_are_checked_with_the_config() -> Result<(), Error> {
        let checked = |options: &str| -> Result<Option<String>, Error> {
            let properties = Properties::parse(options)?;
            let mut problems = Problems::default();
            check_naming(&properties, &mut problems)?;
            Ok(problems.finish().err().map(|error| error.to_string()))
        };
        assert_eq!(
            checked("debezium.source.topic.prefix=a/b\n")?.as_deref(),
            Some(
                "Connector configuration is not valid. The 'topic.prefix' value is invalid: a/b has invalid format (only the underscore, hyphen, dot and alphanumeric characters are allowed)"
            )
        );
        assert_eq!(
            checked(
                "debezium.source.topic.prefix=a\ndebezium.source.topic.naming.strategy=a.class.B\n"
            )?
            .as_deref(),
            Some(
                "Connector configuration is not valid. The 'topic.naming.strategy' value is invalid: A Java class name is expected"
            )
        );
        assert_eq!(
            checked(
                "debezium.source.topic.prefix=a\ndebezium.source.topic.naming.strategy=io.debezium.schema.DefaultTopicNamingStrategy\n"
            )?
            .as_deref(),
            Some(
                "the topic naming strategy io.debezium.schema.DefaultTopicNamingStrategy is not supported, only io.debezium.schema.SchemaTopicNamingStrategy and io.debezium.schema.SchemaUnicodeTopicNamingStrategy are"
            )
        );
        assert_eq!(
            checked("debezium.source.topic.prefix=a\ndebezium.source.topic.naming.strategy=com.acme.Names\n")?
                .as_deref(),
            Some("Unable to find class com.acme.Names")
        );
        assert_eq!(
            checked("debezium.source.topic.prefix=\n")?.as_deref(),
            Some(
                "Connector configuration is not valid. The 'topic.prefix' value is invalid: A value is required The 'topic.prefix' value is invalid:  has invalid format (only the underscore, hyphen, dot and alphanumeric characters are allowed)"
            )
        );
        assert_eq!(
            checked(
                "debezium.source.topic.prefix=a\ndebezium.source.topic.naming.strategy=io.debezium.schema.SchemaTopicNamingStrategy\n"
            )?,
            None
        );
        Ok(())
    }
}
