use std::borrow::Cow;
use std::fmt::{Display, Formatter, Result, Write};
use std::iter::from_fn;
use std::mem::take;
use std::sync::LazyLock;

use arrayvec::{ArrayString, ArrayVec};
use regex::Regex;
use rivule_core::{JavaDecimal, JavaOrder, java_compare, java_hash, serialize_text};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

use super::kind::{Kind, Text};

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

fn unescape(mut chars: impl Iterator<Item = char>, active: bool) -> impl Iterator<Item = char> {
    from_fn(move || match chars.next()? {
        '\\' if active => chars.next().or(Some('\\')),
        char => Some(char),
    })
}

impl Display for Unescaped<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        unescape(self.0.chars(), true).try_for_each(|char| f.write_char(char))
    }
}

impl Serialize for Unescaped<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Money<'a> {
    pub text: &'a str,
    pub scale: Option<i32>,
}

struct Amount<'a>(&'a str);

impl Display for Amount<'_> {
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

impl Money<'_> {
    pub fn amount(self) -> Option<ArrayString<48>> {
        let mut amount = ArrayString::new();
        write!(amount, "{}", Amount(self.text)).ok()?;
        match self.scale {
            Some(scale) => rounded(&amount, scale),
            None => Some(amount),
        }
    }
}

impl Display for Money<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let amount = self.amount().ok_or(std::fmt::Error)?;
        match self.scale {
            Some(scale) => JavaDecimal { text: &amount, scale }.fmt(f),
            None => f.write_str(&amount),
        }
    }
}

fn rounded(amount: &str, scale: i32) -> Option<ArrayString<48>> {
    let (sign, number) = amount.strip_prefix('-').map_or(("", amount), |rest| ("-", rest));
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let (whole, kept, next, shift) = if let Ok(scale) = usize::try_from(scale) {
        (whole, fraction.get(..scale).unwrap_or(fraction), fraction.as_bytes().get(scale), 0)
    } else {
        let shift = usize::try_from(scale.unsigned_abs()).ok()?;
        match whole.len().checked_sub(shift) {
            Some(cut) => (&whole[..cut], "", whole.as_bytes().get(cut), shift),
            None => ("", "", None, shift),
        }
    };
    let mut digits = ArrayVec::<u8, 48>::new();
    digits.try_extend_from_slice(whole.as_bytes()).ok()?;
    digits.try_extend_from_slice(kept.as_bytes()).ok()?;
    let nines = digits.iter().rev().take_while(|&&digit| digit == b'9').count();
    if next.is_some_and(|&digit| digit >= b'5') {
        let at = digits.len() - nines;
        digits[at..].fill(b'0');
        match at.checked_sub(1) {
            Some(before) => digits[before] += 1,
            None => digits.try_insert(0, b'1').ok()?,
        }
    }
    let point = digits.len() - kept.len();
    let (whole, fraction) = digits.split_at(point);
    let mut text = ArrayString::new();
    let zero = digits.iter().all(|&digit| digit == b'0');
    if !zero {
        text.try_push_str(sign).ok()?;
    }
    if shift > 0 {
        if zero {
            return ArrayString::from("0").ok();
        }
        text.try_push_str(str::from_utf8(whole).ok()?).ok()?;
        for _ in 0..shift {
            text.try_push('0').ok()?;
        }
        return Some(text);
    }
    text.try_push_str(if whole.is_empty() { "0" } else { str::from_utf8(whole).ok()? }).ok()?;
    if !fraction.is_empty() {
        text.try_push('.').ok()?;
        text.try_push_str(str::from_utf8(fraction).ok()?).ok()?;
    }
    Some(text)
}

impl Serialize for Money<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

fn decoded(text: &str, nested: bool) -> impl Iterator<Item = (usize, u8)> {
    let mut bytes = text.bytes().enumerate();
    from_fn(move || match bytes.next()? {
        (at, b'\\') if nested => Some((at, bytes.next()?.1)),
        pair => Some(pair),
    })
}

fn scan(
    text: &str,
    nested: bool,
    mut quoted: bool,
    mut stop: impl FnMut(u8, bool) -> bool,
) -> Option<usize> {
    let mut escaped = false;
    decoded(text, nested).find_map(|(at, byte)| {
        let plain = !take(&mut escaped);
        escaped = plain && byte == b'\\';
        quoted ^= plain && byte == b'"';
        (plain && stop(byte, quoted)).then_some(at)
    })
}

fn split_quoted(text: &str, nested: bool) -> Option<(&str, &str)> {
    let quote = if nested { "\\\"" } else { "\"" };
    let text = text.strip_prefix(quote)?;
    let end = scan(text, nested, true, |byte, quoted| byte == b'"' && !quoted)?;
    Some((&text[..end], &text[end + quote.len()..]))
}

fn split_braced(text: &str) -> Option<(&str, &str)> {
    let mut depth = 0_usize;
    let end = scan(text, false, false, |byte, quoted| match byte {
        b'{' if !quoted => {
            depth += 1;
            false
        }
        b'}' if !quoted => {
            depth = depth.saturating_sub(1);
            depth == 0
        }
        _ => false,
    })?;
    Some(text.split_at(end + 1))
}

pub fn elements(body: &str, delimiter: char) -> impl Iterator<Item = (&str, bool)> {
    let mut rest = body;
    from_fn(move || {
        let quoted = rest.starts_with('"');
        let (text, after) = match split_quoted(rest, false) {
            Some(parts) => parts,
            None if rest.is_empty() => return None,
            None if rest.starts_with('{') => split_braced(rest)?,
            None => rest.split_at(rest.find(delimiter).unwrap_or(rest.len())),
        };
        rest = after.strip_prefix(delimiter).unwrap_or(after);
        Some((text, quoted))
    })
}

#[derive(Debug, Clone, Copy)]
pub struct Token<'a> {
    raw: &'a str,
    nested: bool,
}

impl<'a> Token<'a> {
    fn escaped(self) -> impl Iterator<Item = char> + 'a {
        unescape(self.raw.chars(), self.nested)
    }
}

impl Display for Token<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        unescape(self.escaped(), true).try_for_each(|char| f.write_char(char))
    }
}

impl Serialize for Token<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serialize_text(self, serializer)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Hstore<'a> {
    text: &'a str,
    nested: bool,
}

impl<'a> Hstore<'a> {
    pub const fn new(text: &'a str, nested: bool) -> Self {
        Self { text, nested }
    }

    fn pairs(self) -> impl Iterator<Item = (Token<'a>, Option<Token<'a>>)> + Clone {
        let (mut rest, nested) = (self.text, self.nested);
        let token = move |raw| Token { raw, nested };
        from_fn(move || {
            let (key, after) = split_quoted(rest, nested)?;
            let after = after.strip_prefix("=>")?;
            let (value, after) = split_quoted(after, nested)
                .map(|(value, after)| (Some(token(value)), after))
                .or_else(|| Some((None, after.strip_prefix("NULL")?)))?;
            rest = after.strip_prefix(", ").unwrap_or(after);
            Some((token(key), value))
        })
    }
}

impl Serialize for Hstore<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        let mut map = serializer.serialize_map(Some(self.pairs().count()))?;
        ordered(*self).try_for_each(|(key, value)| map.serialize_entry(&key, &value))?;
        map.end()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HstoreText<'a>(pub Hstore<'a>);

#[derive(Debug, Clone, Copy)]
pub struct JavaMap<'a>(pub Hstore<'a>);

fn ordered(hstore: Hstore<'_>) -> impl Iterator<Item = (Token<'_>, Option<Token<'_>>)> {
    let pairs = hstore.pairs().collect::<SmallVec<[_; 32]>>();
    let mut order = JavaOrder::default();
    let hashes = pairs.iter().map(|(key, _)| java_hash(key).unwrap_or_default());
    order.sort_by(16, hashes, |left, right| {
        java_compare(&pairs[left].0.to_string(), &pairs[right].0.to_string())
    });
    let order = order.order().collect::<SmallVec<[usize; 32]>>();
    order.into_iter().filter_map(move |at| pairs.get(at).copied())
}

impl Display for JavaMap<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_char('{')?;
        for (at, (key, value)) in ordered(self.0).enumerate() {
            write!(f, "{}{key}=", if at == 0 { "" } else { ", " })?;
            match value {
                Some(value) => value.fmt(f)?,
                None => f.write_str("null")?,
            }
        }
        f.write_char('}')
    }
}

impl Serialize for JavaMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Encoded<S> {
        serializer.collect_str(self)
    }
}

struct Quoted<'a>(Token<'a>);

impl Display for Quoted<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_char('"')?;
        self.0.escaped().try_for_each(|char| match char {
            '\0'..' ' => write!(f, "\\u{:04x}", u32::from(char)),
            _ => f.write_char(char),
        })?;
        f.write_char('"')
    }
}

impl Display for HstoreText<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_char('{')?;
        ordered(self.0).enumerate().try_for_each(|(index, (key, value))| {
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

const MAPPED: [&str; 26] = [
    "bit",
    "varbit",
    "bool",
    "bpchar",
    "varchar",
    "text",
    "numeric",
    "float4",
    "float8",
    "int2",
    "int4",
    "serial",
    "int8",
    "bigserial",
    "smallserial",
    "json",
    "jsonb",
    "xml",
    "uuid",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "_text",
    "_varchar",
    "interval",
];

fn mapped(kind: Kind, type_name: &str) -> bool {
    kind == Kind::Text(Text::Enum) || MAPPED.contains(&type_name)
}

pub fn default_text<'e>(
    kind: Kind,
    array: bool,
    type_name: &str,
    expression: &'e str,
) -> Option<Cow<'e, str>> {
    let supported = if array { kind == Kind::Text(Text::Plain) } else { supports_default(kind) };
    (supported && mapped(kind, type_name)).then(|| literal(kind, array, expression)).flatten()
}

pub fn struct_default<'e>(
    kind: Kind,
    type_name: &str,
    expression: &'e str,
) -> Option<Cow<'e, str>> {
    mapped(kind, type_name).then(|| literal(kind, false, expression)).flatten()
}

fn literal(kind: Kind, array: bool, expression: &str) -> Option<Cow<'_, str>> {
    if expression.starts_with("NULL::") {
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
    let inner = text.strip_prefix('{').and_then(|text| text.strip_suffix('}'));
    let refused = |inner: &str| {
        inner.contains(['\'', '"', '\\', '{', '}'])
            || !inner.trim().is_empty()
                && inner
                    .split(',')
                    .map(str::trim)
                    .any(|item| item.is_empty() || item.eq_ignore_ascii_case("NULL"))
    };
    let nested = array && inner.is_none_or(refused);
    (!nested).then(|| if text.contains("''") { text.replace("''", "'").into() } else { text })
}

const fn supports_default(kind: Kind) -> bool {
    !matches!(
        kind,
        Kind::Text(
            Text::Internal | Text::Other | Text::Citext | Text::Isbn | Text::Ltree | Text::TsVector,
        ) | Kind::Spatial(_)
            | Kind::Vector(_)
            | Kind::Money
            | Kind::Bytes
            | Kind::Unknown
            | Kind::TimeTz
            | Kind::Structured(_)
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
    use rivule_core::Structure;

    use super::{Hstore, HstoreText, Kind, Money, default_text, struct_default};

    #[test]
    fn struct_defaults_are_the_parsed_temporal_literals() {
        let date = Kind::Structured(Structure::Date);
        let stamp = Kind::Structured(Structure::Timestamp(6));
        let zoned = Kind::Structured(Structure::ZonedTime(6));
        let found = |kind, name, expression| struct_default(kind, name, expression);
        assert_eq!(found(date, "date", "'2020-01-02'::date").as_deref(), Some("2020-01-02"));
        assert_eq!(found(stamp, "timestamp", "now()").as_deref(), Some("1970-01-01"));
        assert_eq!(found(date, "date", "NULL::date"), None);
        assert_eq!(found(date, "d_date", "'2020-01-02'::date"), None);
        assert_eq!(found(zoned, "timetz", "'01:02:03+00'::time with time zone"), None);
        let numeric = Kind::Numeric { precision: 0, scale: None };
        assert_eq!(found(numeric, "numeric", "3.25").as_deref(), Some("3.25"));
    }

    #[test]
    fn money_is_scaled_like_big_decimal_set_scale_half_up() {
        let money = |text, scale| Money { text, scale }.to_string();
        assert_eq!(money("$1,234.56", None), "1234.56");
        assert_eq!(money("($1.25)", None), "-1.25");
        for (text, scale, java) in [
            ("$12.34", 3, "12.340"),
            ("$12.34", 1, "12.3"),
            ("$12.35", 1, "12.4"),
            ("$99.95", 1, "100.0"),
            ("$9.50", 0, "10"),
            ("-$0.40", 0, "0"),
            ("-$0.45", 1, "-0.5"),
            ("$0.00", 9, "0E-9"),
            ("$1,000.00", 2, "1000.00"),
            ("-$0.00", 3, "0.000"),
            ("$12", 2, "12.00"),
            ("$1,234.56", -1, "1.23E+3"),
            ("-$1,235.00", -1, "-1.24E+3"),
            ("$5.00", -1, "1E+1"),
            ("$0.50", -1, "0E+1"),
            ("-$4.99", -1, "0E+1"),
            ("$950.00", -3, "1E+3"),
            ("$949.99", -3, "1E+3"),
            ("$449.99", -3, "0E+3"),
            ("$99,999.00", -2, "1.000E+5"),
            ("$12.00", -40, "0E+40"),
        ] {
            assert_eq!(money(text, Some(scale)), java, "{text} {scale}");
        }
        let wide = format!("12.34{}", "0".repeat(98));
        assert_eq!(money("$12.34", Some(100)), wide);
        let amount = Money { text: "$12.34", scale: Some(100) }.amount();
        assert_eq!(amount.as_deref(), Some("12.34"));
        assert!(rivule_core::unscaled("12.34", 100).is_some());
    }

    #[test]
    fn maps_print_in_java_hash_map_order() {
        let crowded = r#""a0"=>"1", "a@"=>"1", "aP"=>"1", "a`"=>"1", "ap"=>"1", "b!"=>"1", "b1"=>"1", "bA"=>"1", "bQ"=>"1""#;
        let java = "{a0=1, aP=1, ap=1, b1=1, bQ=1, a@=1, a`=1, b!=1, bA=1}";
        assert_eq!(super::JavaMap(Hstore::new(crowded, false)).to_string(), java);
        let small = r#""b"=>"2", "a"=>NULL"#;
        assert_eq!(super::JavaMap(Hstore::new(small, false)).to_string(), "{a=null, b=2}");
    }
    use crate::kind::{Calendar, Text, Width};

    const INT: Kind = Kind::Int(Width::Int);
    const TEXT: Kind = Kind::Text(Text::Plain);

    #[test]
    fn defaults_come_from_literals_only() {
        for (kind, name, expression, expected) in [
            (INT, "int4", "42", Some("42")),
            (INT, "int4", "'-1'::integer", Some("-1")),
            (INT, "serial", "nextval('t_id_seq'::regclass)", Some("0")),
            (TEXT, "text", "'it''s'::text", Some("it's")),
            (TEXT, "text", "''::text", Some("")),
            (TEXT, "varchar", "NULL::character varying", None),
            (Kind::Date(Calendar::Days), "date", "CURRENT_DATE", Some("1970-01-01")),
            (Kind::Point, "point", "'(1,2)'::point", None),
            (Kind::Structured(Structure::Date), "date", "'2020-01-01'::date", None),
            (Kind::Text(Text::Other), "inet", "'1.1.1.1'::inet", None),
            (Kind::Int(Width::Oid), "oid", "'7'::oid", None),
            (TEXT, "d_vc", "'dv'::character varying", None),
            (Kind::Unstreamed, "name", "'nm'::name", None),
            (Kind::Text(Text::Enum), "mood", "'ok'::mood", Some("ok")),
        ] {
            let found = default_text(kind, false, name, expression);
            assert_eq!(found.as_deref(), expected, "{expression}");
        }
        for (kind, name, expression, expected) in [
            (TEXT, "_text", "'{a,b}'::text[]", Some("{a,b}")),
            (TEXT, "_text", "'{{a}}'::text[]", None),
            (TEXT, "_text", "'{a''b}'::text[]", None),
            (TEXT, "_varchar", "'{ANNULLED, null}'::text[]", None),
            (TEXT, "_varchar", "'{ANNULLED}'::text[]", Some("{ANNULLED}")),
            (TEXT, "_text", "'{}'::text[]", Some("{}")),
            (Kind::Text(Text::Padded), "_bpchar", "'{ab}'::bpchar[]", None),
            (
                Kind::Text(Text::Uuid),
                "_uuid",
                "'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]",
                None,
            ),
        ] {
            let found = default_text(kind, true, name, expression);
            assert_eq!(found.as_deref(), expected, "{expression}");
        }
    }

    #[test]
    fn hstore_becomes_a_map_or_json_text() {
        let hstore = Hstore::new(r#""a"=>"1", "q\"k"=>NULL"#, false);
        assert_eq!(serde_json::to_string(&hstore).expect("json"), r#"{"a":"1","q\"k":null}"#);
        assert_eq!(HstoreText(hstore).to_string(), r#"{"a":"1","q\"k":null}"#);
    }

    #[test]
    fn hstore_in_an_array_is_escaped_once_more() {
        let element = r#"\"q\\\"x\"=>\"v,w\", \"k\"=>NULL, \"b\\\\s\"=>\"{}\""#;
        let hstore = Hstore::new(element, true);
        let json = r#"{"q\"x":"v,w","b\\s":"{}","k":null}"#;
        assert_eq!(HstoreText(hstore).to_string(), json);
        let map = serde_json::to_value(hstore).expect("json");
        assert_eq!(map, serde_json::json!({"q\"x": "v,w", "k": null, "b\\s": "{}"}));
        assert_eq!(super::JavaMap(hstore).to_string(), r#"{q"x=v,w, b\s={}, k=null}"#);
    }
}
