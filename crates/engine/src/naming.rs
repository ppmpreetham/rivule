use rivule_config::{Properties, java_trim};
use serde::Deserialize;

use super::Error;
use super::heartbeat::{checked_topic, topic_char};

const LONGEST: usize = 249;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    prefix: String,
    #[serde(rename = "topic.delimiter", default = "default_delimiter")]
    delimiter: String,
}

fn default_delimiter() -> String {
    ".".into()
}

#[derive(Debug)]
pub struct Naming {
    prefix: Box<str>,
    delimiter: Box<str>,
}

impl Naming {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>("debezium.source.")?;
        let delimiter = checked_topic(settings.delimiter)?;
        Ok(Self { prefix: settings.prefix.into(), delimiter: delimiter.into() })
    }

    #[must_use]
    pub fn joined(&self, first: &str, second: &str) -> String {
        [first, &self.delimiter, second].concat()
    }

    #[must_use]
    pub fn prefixed(&self, name: &str) -> String {
        self.joined(&self.prefix, name)
    }

    #[must_use]
    pub fn data(&self, schema: &str, table: &str) -> String {
        let parts = [&*self.prefix, schema, table];
        let mut name = String::new();
        for part in parts.into_iter().filter(|part| !java_trim(part).is_empty()) {
            if !name.is_empty() {
                name.push_str(&self.delimiter);
            }
            name.push_str(part);
        }
        sanitized(name)
    }
}

fn sanitized(name: String) -> String {
    let mut changed = false;
    let mut clean = String::with_capacity(name.len());
    for char in name.chars() {
        if topic_char(char) {
            clean.push(char);
        } else {
            changed = true;
            clean.extend(std::iter::repeat_n('_', char.len_utf16()));
        }
    }
    if clean.len() > LONGEST {
        clean.truncate(LONGEST);
        changed = true;
    } else if clean == "." || clean == ".." {
        clean = clean.replace('.', "_");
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
    use super::Naming;

    fn naming(options: &str) -> Result<Naming, Error> {
        let text = format!("debezium.source.topic.prefix=srv\n{options}");
        Naming::new(&Properties::parse(&text).unwrap_or_else(|error| panic!("{error}")))
    }

    #[test]
    fn topics_are_joined_with_the_delimiter_like_java() -> Result<(), Error> {
        let dotted = naming("")?;
        assert_eq!(dotted.data("public", "a"), "srv.public.a");
        assert_eq!(dotted.prefixed("transaction"), "srv.transaction");
        let dashed = naming("debezium.source.topic.delimiter=__\n")?;
        assert_eq!(dashed.data("public", "a"), "srv__public__a");
        assert_eq!(dashed.prefixed("transaction"), "srv__transaction");
        assert_eq!(dashed.joined("__debezium-heartbeat", "srv"), "__debezium-heartbeat__srv");
        for bad in ["", "/", "a b"] {
            let refused = naming(&format!("debezium.source.topic.delimiter={bad}\n"));
            assert!(matches!(refused, Err(Error::Topic(name)) if *name == *bad));
        }
        Ok(())
    }

    #[test]
    fn data_topics_are_sanitized_like_java() -> Result<(), Error> {
        let naming = naming("")?;
        assert_eq!(naming.data(" ", "t"), "srv.t");
        assert_eq!(naming.data("s", "t\u{e9}\u{1f600}"), "srv.s.t___");
        let long = "x".repeat(300);
        let topic = naming.data("s", &long);
        assert_eq!(topic.len(), 249);
        assert!(topic.starts_with("srv.s.xxx"));
        Ok(())
    }
}
