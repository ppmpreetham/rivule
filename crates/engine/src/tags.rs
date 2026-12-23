use rivule_config::java_trim;

use super::Error;

const TAGS: &str = "custom.metric.tags";
const PAIRS: &str =
    "A equivalent-separated map of valid key/value pairs is expected, for example: k1=v1,k2=v2";
const RESERVED: [&str; 2] = ["type", "context"];

pub struct Tags {
    properties: Box<str>,
    row: Box<str>,
}

fn java_split(text: &str, separator: char) -> impl Iterator<Item = &str> {
    let kept = text.trim_end_matches(separator);
    let kept = Some(kept).filter(|kept| !kept.is_empty() || text.is_empty());
    kept.into_iter().flat_map(move |kept| kept.split(separator))
}

fn is_plain(value: &str) -> bool {
    value.chars().all(|char| char.is_ascii_alphanumeric() || "_-%. \t".contains(char))
}

fn quote(value: &str, out: &mut String) {
    out.push('"');
    for char in value.chars() {
        match char {
            '\\' | '"' | '*' | '?' => {
                out.push('\\');
                out.push(char);
            }
            '\n' => out.push_str("\\n"),
            _ => out.push(char),
        }
    }
    out.push('"');
}

fn sanitized(value: &str, out: &mut String) {
    if is_plain(value) {
        out.push_str(value);
    } else {
        quote(value, out);
    }
}

fn is_key(key: &str) -> bool {
    !key.is_empty() && !key.contains([',', '=', ':', '*', '?', '\n'])
}

fn pairs(tags: Option<&str>) -> Result<Vec<(&str, &str)>, Error> {
    let entries = tags.filter(|tags| !java_trim(tags).is_empty()).into_iter();
    let entries = entries.flat_map(|tags| java_split(tags, ','));
    let pairs = entries.map(|entry| {
        let mut items = java_split(java_trim(entry), '=').map(java_trim);
        match (items.next(), items.next(), items.next()) {
            (Some(key), Some(value), None) => Ok((key, value)),
            _ => Err(Error::InvalidValue(TAGS, PAIRS)),
        }
    });
    let pairs = pairs.collect::<Result<Vec<_>, _>>()?;
    if let Some((key, _)) = pairs.iter().find(|(key, _)| !is_key(key)) {
        return Err(Error::MetricTag((*key).into()));
    }
    if let Some((key, _)) = pairs.iter().find(|(key, _)| RESERVED.contains(key)) {
        return Err(Error::ReservedTag((*key).into()));
    }
    Ok(pairs)
}

impl Tags {
    pub fn new(server: &str, tags: Option<&str>) -> Result<Self, Error> {
        let mut pairs = vec![("server", server)];
        for (key, value) in self::pairs(tags)? {
            match pairs.iter_mut().find(|(known, _)| *known == key) {
                Some(pair) => pair.1 = value,
                None => pairs.push((key, value)),
            }
        }
        let mut row = String::from("key");
        while pairs.iter().any(|(key, _)| *key == row) {
            row.push('_');
        }
        let mut text = String::new();
        for (at, (key, value)) in pairs.into_iter().enumerate() {
            text.push_str(if at == 0 { "" } else { ", " });
            text.push_str(key);
            text.push('=');
            sanitized(value, &mut text);
        }
        Ok(Self { properties: text.into(), row: row.into() })
    }

    pub fn properties(&self) -> &str {
        &self.properties
    }

    pub fn row(&self) -> &str {
        &self.row
    }
}

#[cfg(test)]
mod tests {
    use super::{Tags, java_split};

    fn tags(text: Option<&str>) -> Result<String, String> {
        Tags::new("srv", text)
            .map(|tags| tags.properties().into())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn tags_follow_the_server_in_java_order() {
        assert_eq!(tags(None).as_deref(), Ok("server=srv"));
        assert_eq!(tags(Some(" ")).as_deref(), Ok("server=srv"));
        assert_eq!(tags(Some("k1=v1, k2 = v 2,")).as_deref(), Ok("server=srv, k1=v1, k2=v 2"));
        assert_eq!(tags(Some("server=other,a=b:c")).as_deref(), Ok(r#"server=other, a="b:c""#));
        assert_eq!(tags(Some(r#"a=x"y*"#)).as_deref(), Ok(r#"server=srv, a="x\"y\*""#));
    }

    #[test]
    fn malformed_tags_are_refused() {
        assert!(tags(Some("k1")).is_err());
        assert!(tags(Some("k1=v=w")).is_err());
        assert!(tags(Some("k1=v1,,k2=v2")).is_err());
        assert!(tags(Some("k?=v")).is_err());
        assert!(tags(Some("type=v")).is_err());
        let first = tags(Some("k?=v,k1")).err().unwrap_or_default();
        assert!(first.contains("A equivalent-separated map"), "{first}");
        let key = tags(Some("k?=v")).err().unwrap_or_default();
        assert_eq!(
            key,
            "The 'custom.metric.tags' value is invalid: The custom metric tag key 'k?' is not a valid JMX ObjectName property key"
        );
    }

    #[test]
    fn the_row_key_steps_aside_like_the_exporter() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(Tags::new("srv", None)?.row(), "key");
        assert_eq!(Tags::new("srv", Some("key=x,key_=y"))?.row(), "key__");
        Ok(())
    }

    #[test]
    fn splits_drop_trailing_empty_pieces_like_java() {
        assert_eq!(java_split("a,b,,", ',').collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(java_split(",a", ',').collect::<Vec<_>>(), ["", "a"]);
        assert_eq!(java_split("k=", '=').collect::<Vec<_>>(), ["k"]);
        assert_eq!(java_split("", ',').collect::<Vec<_>>(), [""]);
        assert!(java_split(",,", ',').next().is_none());
    }
}
