use encoding_rs::UTF_8;
use java_properties::PropertiesIter;
use serde::de::DeserializeOwned;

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
        PropertiesIter::new_with_encoding(text.as_bytes(), UTF_8)
            .read_into(|key, value| pairs.push((key, value)))?;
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
            .filter(|(key, _)| !excluded.iter().any(|excluded| key.starts_with(excluded)))
            .map(|(key, value)| (key.to_owned(), value.trim().to_owned()));
        envy::from_iter(pairs).map_err(|error| Error::Section(prefix.into(), error))
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::Properties;

    #[derive(Debug, PartialEq, Eq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Section {
        #[serde(rename = "port")]
        port: u16,
        #[serde(rename = "a.b", default)]
        flag: bool,
    }

    const TEXT: &str = "x.port=5\nx.a.b=true\nx.more.c=1\n";

    #[test]
    fn a_section_reads_its_own_keys() {
        let properties = Properties::parse(TEXT).expect("properties");
        let section = properties.section_without::<Section>("x.", &["more."]).expect("section");
        assert_eq!(section, Section { port: 5, flag: true });
    }

    #[test]
    fn text_is_utf_8_and_the_last_value_wins() {
        let properties = Properties::parse("a=1\na=gr\u{f6}\u{df}e\n").expect("properties");
        assert_eq!(properties.get("a"), Some("gr\u{f6}\u{df}e"));
    }

    #[test]
    fn unknown_keys_are_errors() {
        let properties = Properties::parse(TEXT).expect("properties");
        assert!(properties.section::<Section>("x.").is_err());
    }
}
