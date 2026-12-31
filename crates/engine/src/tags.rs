use rivule_config::{java_split, java_trim};

use super::Error;

pub const TAGS: &str = "custom.metric.tags";
const PAIRS: &str =
    "A equivalent-separated map of valid key/value pairs is expected, for example: k1=v1,k2=v2";
const CONTEXT: &str = "context";

pub struct Clash {
    pub context: Box<str>,
    pub name: Box<str>,
}

pub struct Tags {
    properties: Box<str>,
    row: Box<str>,
    clash: Option<Clash>,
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

fn object(plugin: &str, context: &str, pairs: &[(&str, &str)]) -> String {
    let mut name = format!("debezium.{plugin}:type=connector-metrics,context=");
    sanitized(context, &mut name);
    for (key, value) in pairs.iter().filter(|(key, _)| *key != CONTEXT) {
        name.push(',');
        name.push_str(key);
        name.push('=');
        sanitized(value, &mut name);
    }
    name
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
    Ok(pairs)
}

impl Tags {
    pub fn new(plugin: &str, server: &str, tags: Option<&str>) -> Result<Self, Error> {
        let mut pairs = vec![("server", server)];
        for (key, value) in self::pairs(tags)? {
            match pairs.iter_mut().find(|(known, _)| *known == key) {
                Some(pair) => pair.1 = value,
                None => pairs.push((key, value)),
            }
        }
        let context = pairs.iter().find(|(key, _)| *key == CONTEXT).map(|(_, value)| *value);
        if pairs.iter().any(|(key, _)| *key == "type") {
            let name = object(plugin, context.unwrap_or("snapshot"), &pairs);
            return Err(Error::MetricName(name.into()));
        }
        let clash = context.map(|context| {
            let mut value = String::new();
            sanitized(context, &mut value);
            Clash { context: value.into(), name: object(plugin, context, &pairs).into() }
        });
        let mut row = String::from("key");
        while pairs.iter().any(|(key, _)| *key == row) {
            row.push('_');
        }
        let mut text = String::new();
        let kept = pairs.into_iter().filter(|(key, _)| *key != CONTEXT);
        for (at, (key, value)) in kept.enumerate() {
            text.push_str(if at == 0 { "" } else { ", " });
            text.push_str(key);
            text.push('=');
            sanitized(value, &mut text);
        }
        Ok(Self { properties: text.into(), row: row.into(), clash })
    }

    pub fn properties(&self) -> &str {
        &self.properties
    }

    pub fn row(&self) -> &str {
        &self.row
    }

    pub const fn clash(&self) -> Option<&Clash> {
        self.clash.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::Tags;

    fn tags(text: Option<&str>) -> Result<String, String> {
        Tags::new("postgres", "srv", text)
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
        assert_eq!(
            tags(Some("a=1,type=v:w,server=s")),
            Err(r#"Invalid metric name 'debezium.postgres:type=connector-metrics,context=snapshot,server=s,a=1,type="v:w"'"#.into())
        );
        assert_eq!(tags(Some("a=1,context=v")).as_deref(), Ok("server=srv, a=1"));
        assert_eq!(
            tags(Some("type=t,a=1,context=c:d")),
            Err(r#"Invalid metric name 'debezium.postgres:type=connector-metrics,context="c:d",server=srv,type=t,a=1'"#.into())
        );
        let first = tags(Some("k?=v,k1")).err().unwrap_or_default();
        assert!(first.contains("A equivalent-separated map"), "{first}");
        let key = tags(Some("k?=v")).err().unwrap_or_default();
        assert_eq!(
            key,
            "The 'custom.metric.tags' value is invalid: The custom metric tag key 'k?' is not a valid JMX ObjectName property key"
        );
    }

    #[test]
    fn a_context_tag_gives_both_beans_one_name_like_java() -> Result<(), Box<dyn std::error::Error>>
    {
        let tags = Tags::new("postgres", "srv", Some("a=x:y, context = c*"))?;
        let clash = tags.clash().ok_or("no clash")?;
        assert_eq!(&*clash.context, r#""c\*""#);
        assert_eq!(
            &*clash.name,
            r#"debezium.postgres:type=connector-metrics,context="c\*",server=srv,a="x:y""#
        );
        assert!(Tags::new("postgres", "srv", Some("a=1"))?.clash().is_none());
        Ok(())
    }

    #[test]
    fn the_row_key_steps_aside_like_the_exporter() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(Tags::new("postgres", "srv", None)?.row(), "key");
        assert_eq!(Tags::new("postgres", "srv", Some("key=x,key_=y"))?.row(), "key__");
        Ok(())
    }
}
