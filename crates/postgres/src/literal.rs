use std::borrow::Cow;
use std::fmt::{Display, Formatter, Result, Write};
use std::iter::from_fn;
use std::sync::LazyLock;

use regex::Regex;
use rivule_core::serialize_text;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

use super::kind::Kind;

static LITERAL: LazyLock<Regex> = LazyLock::new(|| pattern(r"'((?:[^']|'')*)'"));
static GENERATED: LazyLock<Regex> = LazyLock::new(|| {
    pattern(r"(?i)^(?:\(?[a-z0-9_.]+\(.*\).*|current_(?:timestamp|time|date)|localtime(?:stamp)?)$")
});

fn pattern(text: &str) -> Regex {
    Regex::new(text).expect("constant pattern")
}

type Encoded<S> = std::result::Result<<S as Serializer>::Ok, <S as Serializer>::Error>;

#[derive(Debug, Clone, Copy)]
pub struct Unescaped<'a>(pub &'a str);

impl Display for Unescaped<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let mut chars = self.0.chars();
        while let Some(char) = chars.next() {
            f.write_char(if char == '\\' { chars.next().unwrap_or(char) } else { char })?;
        }
        Ok(())
    }
}

impl Serialize for Unescaped<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Money<'a>(pub &'a str);

impl Display for Money<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        if self.0.starts_with(['-', '(']) {
            f.write_char('-')?;
        }
        self.0
            .chars()
            .filter(|char| char.is_ascii_digit() || *char == '.')
            .try_for_each(|char| f.write_char(char))
    }
}

impl Serialize for Money<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

fn split_quoted(text: &str) -> Option<(&str, &str)> {
    let text = text.strip_prefix('"')?;
    let mut escaped = false;
    let end = text.bytes().position(|byte| {
        let closes = byte == b'"' && !escaped;
        escaped = byte == b'\\' && !escaped;
        closes
    })?;
    Some((&text[..end], &text[end + 1..]))
}

pub fn elements(body: &str, delimiter: char) -> impl Iterator<Item = (&str, bool)> {
    let mut rest = body;
    from_fn(move || {
        let quoted = rest.starts_with('"');
        let (text, after) = match split_quoted(rest) {
            Some(parts) => parts,
            None if rest.is_empty() => return None,
            None => rest.split_at(rest.find(delimiter).unwrap_or(rest.len())),
        };
        rest = after.strip_prefix(delimiter).unwrap_or(after);
        Some((text, quoted))
    })
}

#[derive(Debug, Clone, Copy)]
pub struct Hstore<'a>(pub &'a str);

impl<'a> Hstore<'a> {
    fn pairs(self) -> impl Iterator<Item = (&'a str, Option<&'a str>)> {
        let mut rest = self.0;
        from_fn(move || {
            let (key, after) = split_quoted(rest)?;
            let after = after.strip_prefix("=>")?;
            let (value, after) = split_quoted(after)
                .map(|(value, after)| (Some(value), after))
                .or_else(|| Some((None, after.strip_prefix("NULL")?)))?;
            rest = after.strip_prefix(", ").unwrap_or(after);
            Some((key, value))
        })
    }
}

impl Serialize for Hstore<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        let mut map = serializer.serialize_map(None)?;
        self.pairs().try_for_each(|(key, value)| {
            map.serialize_entry(&Unescaped(key), &value.map(Unescaped))
        })?;
        map.end()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HstoreText<'a>(pub Hstore<'a>);

#[derive(Debug, Clone, Copy)]
pub struct JavaMap<'a>(pub Hstore<'a>);

impl Display for JavaMap<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let hash = |key: &str| {
            let (mut chars, mut hash, mut units) = (key.chars(), 0_i32, [0; 2]);
            while let Some(char) = chars.next() {
                let char = if char == '\\' { chars.next().unwrap_or(char) } else { char };
                for &unit in char.encode_utf16(&mut units).iter() {
                    hash = hash.wrapping_mul(31).wrapping_add(i32::from(unit));
                }
            }
            let hash = hash.cast_unsigned();
            hash ^ hash >> 16
        };
        let mut entries = SmallVec::<[(u32, &str, Option<&str>); 16]>::new();
        let mut buckets = 16_u32;
        for (key, value) in self.0.pairs() {
            let spread = hash(key);
            let mask = buckets - 1;
            let bin = entries.iter().filter(|(other, ..)| other & mask == spread & mask).count();
            entries.push((spread, key, value));
            if bin >= 8 && buckets < 64 {
                buckets *= 2;
            }
            if entries.len() * 4 > buckets as usize * 3 {
                buckets *= 2;
            }
        }
        let mask = buckets - 1;
        entries.sort_by_key(|(spread, ..)| spread & mask);
        f.write_char('{')?;
        for (at, (_, key, value)) in entries.iter().enumerate() {
            let value = value.map_or(Unescaped("null"), Unescaped);
            write!(f, "{}{}={value}", if at == 0 { "" } else { ", " }, Unescaped(key))?;
        }
        f.write_char('}')
    }
}

impl Serialize for JavaMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serializer.collect_str(self)
    }
}

struct Quoted<'a>(&'a str);

impl Display for Quoted<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_char('"')?;
        self.0.chars().try_for_each(|char| match char {
            '\0'..' ' => write!(f, "\\u{:04x}", u32::from(char)),
            _ => f.write_char(char),
        })?;
        f.write_char('"')
    }
}

impl Display for HstoreText<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_char('{')?;
        self.0.pairs().enumerate().try_for_each(|(index, (key, value))| {
            let comma = if index > 0 { "," } else { "" };
            write!(f, "{comma}{}:", Quoted(key))?;
            match value {
                Some(value) => Quoted(value).fmt(f),
                None => f.write_str("null"),
            }
        })?;
        f.write_char('}')
    }
}

impl Serialize for HstoreText<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

pub fn default_text(kind: Kind, array: bool, expression: &str) -> Option<Cow<'_, str>> {
    let supported = if array { matches!(kind, Kind::Text(_)) } else { supports_default(kind) };
    if !supported || expression.starts_with("NULL::") {
        return None;
    }
    if GENERATED.is_match(expression) {
        return (!array).then(|| match kind {
            Kind::Bit | Kind::Bits { .. } => "00".into(),
            _ => kind.zero().1.into(),
        });
    }
    let text = match LITERAL.captures(expression) {
        Some(literal) => Cow::Borrowed(literal.get(1)?.as_str()),
        None => Cow::Borrowed(expression),
    };
    let nested = array && (text.contains(['"', '\\']) || text.contains("NULL"));
    (!nested).then(|| if text.contains("''") { text.replace("''", "'").into() } else { text })
}

const fn supports_default(kind: Kind) -> bool {
    !matches!(
        kind,
        Kind::Money
            | Kind::Bytes
            | Kind::TimeTz
            | Kind::Point
            | Kind::Box
            | Kind::Segment
            | Kind::Path
            | Kind::Polygon
            | Kind::Circle
            | Kind::Line
            | Kind::Hstore
    )
}

#[cfg(test)]
mod tests {
    use super::{Hstore, HstoreText, Kind, default_text};

    #[test]
    fn maps_print_in_java_hash_map_order() {
        let crowded = r#""a0"=>"1", "a@"=>"1", "aP"=>"1", "a`"=>"1", "ap"=>"1", "b!"=>"1", "b1"=>"1", "bA"=>"1", "bQ"=>"1""#;
        let java = "{a0=1, aP=1, ap=1, b1=1, bQ=1, a@=1, a`=1, b!=1, bA=1}";
        assert_eq!(super::JavaMap(super::Hstore(crowded)).to_string(), java);
        let small = r#""b"=>"2", "a"=>NULL"#;
        assert_eq!(super::JavaMap(super::Hstore(small)).to_string(), "{a=null, b=2}");
    }
    use crate::kind::{Text, Width};

    const INT: Kind = Kind::Int(Width::Int);
    const TEXT: Kind = Kind::Text(Text::Plain);

    #[test]
    fn defaults_come_from_literals_only() {
        for (kind, expression, expected) in [
            (INT, "42", Some("42")),
            (INT, "'-1'::integer", Some("-1")),
            (INT, "nextval('t_id_seq'::regclass)", Some("0")),
            (TEXT, "'it''s'::text", Some("it's")),
            (TEXT, "''::text", Some("")),
            (TEXT, "NULL::character varying", None),
            (Kind::Date, "CURRENT_DATE", Some("1970-01-01")),
            (Kind::Point, "'(1,2)'::point", None),
        ] {
            assert_eq!(default_text(kind, false, expression).as_deref(), expected, "{expression}");
        }
    }

    #[test]
    fn hstore_becomes_a_map_or_json_text() {
        let hstore = Hstore(r#""a"=>"1", "q\"k"=>NULL"#);
        assert_eq!(serde_json::to_string(&hstore).expect("json"), r#"{"a":"1","q\"k":null}"#);
        assert_eq!(HstoreText(hstore).to_string(), r#"{"a":"1","q\"k":null}"#);
    }
}
