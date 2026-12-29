use std::fmt::{Debug, Formatter, Result as Formatted};
use std::hash::BuildHasher as _;
use std::mem::take;

use bumpalo::Bump;
use bumpalo::collections::{String, Vec};
use hashbrown::{DefaultHashBuilder, HashTable};
use hifijson::escape::{Error as Escape, Lex as _};
use hifijson::num::LexWrite as _;
use hifijson::str::Error::{Escape as Escaped, Utf8};
use hifijson::str::LexWrite as _;
use hifijson::token::Lex;
use hifijson::{Error, Expect, Read as _, SliceLexer};
use rivule_core::{Adjuster, Conflict, Form, Schema, Type};
use serde::{Deserialize, Serialize, Serializer};

const DEPTH: usize = 128;
const SCAN: usize = 16;
const NUMBER_DIGITS: usize = 1000;
const NAME_UNITS: usize = 50_000;
const TEXT_UNITS: usize = 20_000_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Nulls {
    #[default]
    Ignore,
    OptionalBytes,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmptyArrays {
    #[default]
    Ignore,
    OptionalString,
}

#[derive(Debug, Clone, Copy)]
pub struct Expansion {
    pub nulls: Nulls,
    pub empty_arrays: EmptyArrays,
}

#[derive(Debug, Clone, Copy)]
enum Node<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Double(f64),
    Text(&'a str),
    Array(&'a [Self]),
    Object(&'a [(&'a str, Self)], Option<&'a Index<'a>>),
}

#[derive(Clone, Copy)]
struct Arena<'a> {
    bump: &'a Bump,
    hashing: &'a DefaultHashBuilder,
}

struct Index<'a> {
    table: HashTable<usize, &'a Bump>,
    hashing: &'a DefaultHashBuilder,
}

impl Debug for Index<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.debug_struct("Index").field("keys", &self.table.len()).finish_non_exhaustive()
    }
}

fn position<T>(index: Option<&Index<'_>>, list: &[(&str, T)], name: &str) -> Option<usize> {
    let same = |at: usize| list.get(at).is_some_and(|&(known, _)| known == name);
    match index {
        Some(index) => index.table.find(index.hashing.hash_one(name), |&at| same(at)).copied(),
        None => list.iter().position(|&(known, _)| known == name),
    }
}

fn near<T>(index: Option<&Index<'_>>, list: &[(&str, T)], at: usize, name: &str) -> Option<usize> {
    let here = list.get(at).is_some_and(|&(known, _)| known == name);
    if here { Some(at) } else { position(index, list, name) }
}

struct Entries<'a, T> {
    list: Vec<'a, (&'a str, T)>,
    index: Option<Index<'a>>,
    arena: Arena<'a>,
}

impl<'a, T: Copy> Entries<'a, T> {
    fn new(arena: Arena<'a>, capacity: usize) -> Self {
        Self { list: Vec::with_capacity_in(capacity, arena.bump), index: None, arena }
    }

    fn position(&self, name: &str) -> Option<usize> {
        position(self.index.as_ref(), &self.list, name)
    }

    fn get(&self, name: &str) -> Option<T> {
        self.position(name).and_then(|at| self.list.get(at)).map(|&(_, value)| value)
    }

    fn push(&mut self, name: &'a str, value: T) {
        let Arena { bump, hashing } = self.arena;
        let at = self.list.len();
        self.list.push((name, value));
        let list = &self.list;
        let rehash = |&at: &usize| list.get(at).map_or(0, |&(known, _)| hashing.hash_one(known));
        match &mut self.index {
            Some(index) => {
                index.table.insert_unique(hashing.hash_one(name), at, rehash);
            }
            None if list.len() > SCAN => {
                let mut table = HashTable::with_capacity_in(list.len() * 2, bump);
                for (at, &(known, _)) in list.iter().enumerate() {
                    table.insert_unique(hashing.hash_one(known), at, rehash);
                }
                self.index = Some(Index { table, hashing });
            }
            None => {}
        }
    }

    fn finish(self) -> (&'a [(&'a str, T)], Option<&'a Index<'a>>) {
        let bump = self.arena.bump;
        let index = self.index.map(|index| &*bump.alloc(index));
        (self.list.into_bump_slice(), index)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Shape<'a> {
    Bytes,
    Bool,
    Int,
    Long,
    Double,
    Text,
    EmptyArray,
    Array(&'a Self),
    Object(&'a [(&'a str, Self)]),
}

#[derive(Debug, Clone, Copy)]
pub struct Document<'a> {
    node: Node<'a>,
    pub shape: Shape<'a>,
    form: Form,
}

#[derive(Debug, thiserror::Error)]
pub enum Invalid {
    #[error(transparent)]
    Conflict(#[from] Conflict),
    #[error("it is not valid JSON: {0}")]
    Syntax(#[from] Error),
    #[error("it is not a JSON object")]
    NotAnObject,
    #[error("a number is too large")]
    Number,
    #[error("a text is too long")]
    Long,
    #[error("an array has no known type")]
    Unknown,
    #[error("the items of an array have different types")]
    Mixed,
}

impl From<Expect> for Invalid {
    fn from(error: Expect) -> Self {
        Self::Syntax(error.into())
    }
}

#[derive(Clone, Copy)]
struct Parser<'a> {
    arena: Arena<'a>,
    depth: usize,
}

fn longer(text: &str, units: usize) -> bool {
    text.len() > units && text.encode_utf16().nth(units).is_some()
}

impl<'a> Parser<'a> {
    fn bounded(self, lexer: &mut SliceLexer<'a>, units: usize) -> Result<&'a str, Invalid> {
        let text = self.text(lexer)?;
        if longer(text, units) { Err(Invalid::Long) } else { Ok(text) }
    }

    fn text(self, lexer: &mut SliceLexer<'a>) -> Result<&'a str, Error> {
        let joined = String::new_in(self.arena.bump);
        let (plain, joined) = lexer.discarded().str_fold(
            ("", joined),
            |bytes, (plain, joined)| {
                let part = str::from_utf8(bytes).map_err(Utf8)?;
                if joined.is_empty() && plain.is_empty() {
                    *plain = part;
                } else {
                    joined.push_str(part);
                }
                Ok::<_, Error>(())
            },
            |lexer, (plain, joined)| {
                joined.push_str(take(plain));
                let kind = lexer.take_next().ok_or(Escape::Eof).map_err(Escaped)?;
                joined.push(lexer.escape(kind).map_err(Escaped)?);
                Ok(())
            },
        )?;
        Ok(if joined.is_empty() { plain } else { joined.into_bump_str() })
    }

    fn number(lexer: &mut SliceLexer<'a>) -> Result<Node<'a>, Invalid> {
        let (text, parts) = lexer.num_string().validated().map_err(Error::from)?;
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let counted = unsigned.strip_prefix('0').unwrap_or(unsigned);
        if counted.bytes().filter(u8::is_ascii_digit).nth(NUMBER_DIGITS).is_some() {
            return Err(Invalid::Number);
        }
        let parsed = if parts.is_int() {
            text.parse().map(Node::Int).ok()
        } else {
            text.parse().map(Node::Double).ok()
        };
        parsed.ok_or(Invalid::Number)
    }

    fn node(self, next: u8, lexer: &mut SliceLexer<'a>) -> Result<Node<'a>, Invalid> {
        let inner = || {
            let depth = self.depth.checked_sub(1).ok_or(Invalid::Syntax(Error::Depth))?;
            Ok::<_, Invalid>(Self { depth, ..self })
        };
        Ok(match next {
            b'a'..=b'z' => {
                lexer.null_or_bool().ok_or(Expect::Value)?.map_or(Node::Null, Node::Bool)
            }
            b'0'..=b'9' | b'-' => Self::number(lexer)?,
            b'"' => Node::Text(self.bounded(lexer, TEXT_UNITS)?),
            b'[' => {
                let inner = inner()?;
                let mut items = Vec::new_in(self.arena.bump);
                lexer.discarded().seq(b']', Lex::ws_peek, |next, lexer| {
                    items.push(inner.node(next, lexer)?);
                    Ok::<_, Invalid>(())
                })?;
                Node::Array(items.into_bump_slice())
            }
            b'{' => {
                let inner = inner()?;
                let mut fields = Entries::new(self.arena, 0);
                lexer.discarded().seq(b'}', Lex::ws_peek, |next, lexer| {
                    if next != b'"' {
                        return Err(Expect::String.into());
                    }
                    let name = self.bounded(lexer, NAME_UNITS)?;
                    lexer.expect(Lex::ws_peek, b':').ok_or(Expect::Colon)?;
                    let next = lexer.ws_peek().ok_or(Expect::Value)?;
                    let node = inner.node(next, lexer)?;
                    match fields.position(name).and_then(|at| fields.list.get_mut(at)) {
                        Some((_, known)) => *known = node,
                        None => fields.push(name, node),
                    }
                    Ok::<_, Invalid>(())
                })?;
                let (fields, index) = fields.finish();
                Node::Object(fields, index)
            }
            _ => return Err(Expect::Value.into()),
        })
    }
}

impl Expansion {
    pub fn parse<'a>(
        self,
        text: &'a str,
        bump: &'a Bump,
        names: Option<&mut Adjuster>,
    ) -> Result<Document<'a>, Invalid> {
        if !text.starts_with('{') {
            return Err(Invalid::NotAnObject);
        }
        let arena = Arena { bump, hashing: bump.alloc(DefaultHashBuilder::default()) };
        let node =
            Parser { arena, depth: DEPTH }.node(b'{', &mut SliceLexer::new(text.as_bytes()))?;
        let shape = self.shape(node, arena, names)?.ok_or(Invalid::Unknown)?;
        Ok(Document { node, shape, form: Form::Binary })
    }

    fn shape<'a>(
        self,
        node: Node<'a>,
        arena: Arena<'a>,
        mut names: Option<&mut Adjuster>,
    ) -> Result<Option<Shape<'a>>, Invalid> {
        Ok(Some(match node {
            Node::Null => return Ok((self.nulls != Nulls::Ignore).then_some(Shape::Bytes)),
            Node::Bool(_) => Shape::Bool,
            Node::Int(value) if i32::try_from(value).is_ok() => Shape::Int,
            Node::Int(_) => Shape::Long,
            Node::Double(_) => Shape::Double,
            Node::Text(_) => Shape::Text,
            Node::Array([]) => {
                let kept = self.empty_arrays != EmptyArrays::Ignore;
                return Ok(kept.then_some(Shape::EmptyArray));
            }
            Node::Array(items) => {
                let mut merged: Result<Option<Shape<'a>>, Invalid> = Ok(None);
                for &item in items {
                    let shape = self.shape(item, arena, names.as_deref_mut())?;
                    merged = merged.and_then(|merged| {
                        Ok(match (merged, shape) {
                            (Some(left), Some(right)) => Some(left.merge(right, arena)?),
                            (left, right) => left.or(right),
                        })
                    });
                }
                let item = merged?.ok_or(Invalid::Unknown)?;
                Shape::Array(arena.bump.alloc(item))
            }
            Node::Object(fields, _) => {
                let mut shapes = Entries::new(arena, fields.len());
                for &(original, node) in fields {
                    let name = match names.as_deref_mut() {
                        Some(names) => adjusted(names, original, arena)?,
                        None => original,
                    };
                    let shape = self.shape(node, arena, names.as_deref_mut())?;
                    if let Some(shape) = shape.filter(|_| shapes.position(name).is_none()) {
                        shapes.push(name, shape);
                    }
                }
                Shape::Object(shapes.finish().0)
            }
        }))
    }
}

fn adjusted<'a>(
    names: &mut Adjuster,
    original: &'a str,
    arena: Arena<'a>,
) -> Result<&'a str, Invalid> {
    let Some(namer) = names.namer().filter(|namer| !namer.is_valid(original)) else {
        return Ok(original);
    };
    let mut name = String::new_in(arena.bump);
    namer.write(original, &mut name).map_err(|_| Invalid::Unknown)?;
    let name = name.into_bump_str();
    names.remember(original, name)?;
    Ok(name)
}

impl<'a> Shape<'a> {
    fn merge(self, other: Self, arena: Arena<'a>) -> Result<Self, Invalid> {
        Ok(match (self, other) {
            (Self::Bytes, known)
            | (known, Self::Bytes)
            | (Self::EmptyArray, known @ Self::Array(_))
            | (known @ Self::Array(_), Self::EmptyArray) => known,
            (left, right) if left == right => left,
            (Self::Array(left), Self::Array(right)) => {
                Self::Array(arena.bump.alloc(left.merge(*right, arena)?))
            }
            (Self::Object(left), Self::Object(right)) => {
                let mut fields = Entries::new(arena, left.len() + right.len());
                for &(name, shape) in left {
                    fields.push(name, shape);
                }
                for (at, &(name, shape)) in right.iter().enumerate() {
                    let found = near(fields.index.as_ref(), &fields.list, at, name);
                    match found.and_then(|at| fields.list.get_mut(at)) {
                        Some((_, known)) => *known = known.merge(shape, arena)?,
                        None => fields.push(name, shape),
                    }
                }
                Self::Object(fields.finish().0)
            }
            _ => return Err(Invalid::Mixed),
        })
    }

    pub fn schema(self, name: Option<&str>) -> Schema<'static> {
        match self {
            Self::Bytes => Type::Bytes.into(),
            Self::Bool => Type::Boolean.into(),
            Self::Int => Type::Int32.into(),
            Self::Long => Type::Int64.into(),
            Self::Double => Type::Double.into(),
            Self::Text => Type::String.into(),
            Self::EmptyArray => Schema::array(Schema::from(Type::String).optional()),
            Self::Array(item) => {
                Schema::array(item.schema(name.filter(|_| matches!(item, Self::Object(_)))))
            }
            Self::Object(fields) => {
                let start =
                    Schema { name: name.map(|name| name.to_owned().into()), ..Type::Struct.into() };
                fields.iter().fold(start, |schema, (field, shape)| {
                    let path =
                        name.map_or_else(|| (*field).into(), |name| format!("{name}.{field}"));
                    schema.field((*field).to_owned(), shape.schema(Some(&path)))
                })
            }
        }
        .optional()
    }
}

impl Document<'_> {
    #[must_use]
    pub const fn with(self, form: Form) -> Self {
        Self { form, ..self }
    }
}

impl Serialize for Document<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let form = self.form;
        match (self.node, self.shape) {
            (Node::Bool(value), _) => serializer.serialize_bool(value),
            (Node::Int(value), _) => serializer.serialize_i64(value),
            (Node::Double(value), _) if value.is_finite() || form == Form::Binary => {
                serializer.serialize_f64(value)
            }
            (Node::Double(value), _) => {
                serializer.serialize_str(if value > 0.0 { "Infinity" } else { "-Infinity" })
            }
            (Node::Text(text), _) => serializer.serialize_str(text),
            (Node::Array(items), Shape::Array(&shape)) => {
                serializer.collect_seq(items.iter().map(|&node| Self { node, shape, form }))
            }
            (Node::Array(_), _) => serializer.collect_seq([(); 0]),
            (Node::Object(fields, index), Shape::Object(shapes)) => {
                serializer.collect_map(shapes.iter().enumerate().map(|(at, &(name, shape))| {
                    let found = near(index, fields, at, name).and_then(|at| fields.get(at));
                    let node = found.map_or(Node::Null, |&(_, node)| node);
                    (name, Self { node, shape, form })
                }))
            }
            (Node::Null | Node::Object(..), _) => serializer.serialize_none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use allocation_counter::measure;
    use rivule_core::{Adjuster, Adjustment, Form, NameKind as Kind};

    use super::{Bump, EmptyArrays, Expansion, NAME_UNITS, NUMBER_DIGITS, Nulls};

    const DROP: Expansion = Expansion { nulls: Nulls::Ignore, empty_arrays: EmptyArrays::Ignore };
    const KEEP: Expansion =
        Expansion { nulls: Nulls::OptionalBytes, empty_arrays: EmptyArrays::OptionalString };

    fn keys(prefix: char, range: impl Iterator<Item = usize>) -> String {
        range.fold(String::new(), |mut text, at| {
            let _ = write!(text, r#""{prefix}{at}":{at},"#);
            text
        })
    }

    fn expand(rules: Expansion, text: &str) -> Option<String> {
        let arena = Bump::new();
        rules.parse(text, &arena, None).ok().and_then(|of| serde_json::to_string(&of).ok())
    }

    #[test]
    fn nesting_stops_after_128_containers() {
        let nested = |depth: usize| format!("{}1{}", r#"{"a":"#.repeat(depth), "}".repeat(depth));
        let arena = Bump::new();
        let text = nested(128);
        let document = KEEP.parse(&text, &arena, None).expect("128 levels");
        assert!(serde_json::to_string(&document).is_ok_and(|out| out == text));
        assert!(document.shape.schema(None).fields.is_some());
        assert!(KEEP.parse(&nested(129), &arena, None).is_err());
    }

    #[test]
    fn objects_expand_like_debezium() {
        let cases = [
            (r#"{"a":1,"n":null,"e":[],"o":{}}"#, r#"{"a":1,"o":{}}"#),
            (r#"{"a":[{"x":1},{"y":"z","x":2}]}"#, r#"{"a":[{"x":1,"y":null},{"x":2,"y":"z"}]}"#),
            (r#"{"a":98.37282740013183}"#, r#"{"a":98.37282740013183}"#),
            (r#"{"i":1234567890123456789,"a":1e19}"#, r#"{"i":1234567890123456789,"a":1e+19}"#),
            (r#"{"a":12345678901234567890.5}"#, r#"{"a":1.2345678901234567e+19}"#),
            (r#"{"i":9223372036854775807,"a":1e300}"#, r#"{"i":9223372036854775807,"a":1e+300}"#),
            (
                r#"{"a":-0,"b":"92233720368547758080 1.0"}"#,
                r#"{"a":0,"b":"92233720368547758080 1.0"}"#,
            ),
            (r#"{"a":1e19,"b":9223372036854775808.0}"#, r#"{"a":1e+19,"b":9.223372036854776e+18}"#),
            (r#"{ "a\n\u00e9\ud83d\ude00" : "x\"y" , "b" : "" }"#, r#"{"a\né😀":"x\"y","b":""}"#),
            (r#"{"a":1,"b":3,"a":2} rest"#, r#"{"a":2,"b":3}"#),
            (r#"{"a":[[],[1,null]]}"#, r#"{"a":[[],[1,null]]}"#),
        ];
        for (text, expected) in cases {
            assert_eq!(expand(DROP, text).as_deref(), Some(expected));
        }
        let text = r#"{"n":null,"e":[],"a":[null]}"#;
        assert_eq!(expand(KEEP, text).as_deref(), Some(text));
    }

    #[test]
    fn other_texts_do_not_expand() {
        let texts = [
            "",
            " {}",
            "[1]",
            "{",
            r#"{"a":[null]}"#,
            r#"{"a":[1,"b"]}"#,
            r#"{"a":[1,3000000000]}"#,
            r#"{"a":[{"b":1},{"b":"c"}]}"#,
            r#"{"a":"\x"}"#,
            r#"{"a":01}"#,
            r#"{"a":12345678901234567890}"#,
            r#"{"a":99999999999999999999999}"#,
        ];
        assert!(texts.iter().all(|text| expand(DROP, text).is_none()));
    }

    #[test]
    fn numbers_beyond_a_double_expand_to_infinity_as_in_jackson() {
        let arena = Bump::new();
        let text = r#"{"a":1e999,"b":-1e999,"c":[1.5,2e400]}"#;
        let document = DROP.parse(text, &arena).expect("expands");
        let json = serde_json::to_string(&document.with(Form::Text)).unwrap_or_default();
        assert_eq!(json, r#"{"a":"Infinity","b":"-Infinity","c":[1.5,"Infinity"]}"#);
        let mut plain = Vec::new();
        rivule_format::write_java(&document.with(Form::String), &mut plain).expect("text");
        assert_eq!(
            str::from_utf8(&plain).ok(),
            Some("Struct{a=Infinity,b=-Infinity,c=[1.5, Infinity]}")
        );
        let number =
            |whole: &str, digits: usize| format!(r#"{{"a":{whole}.{}1}}"#, "0".repeat(digits - 1));
        assert!(expand(DROP, &number("1", NUMBER_DIGITS - 1)).is_some());
        assert!(expand(DROP, &number("1", NUMBER_DIGITS)).is_none());
        assert!(expand(DROP, &number("-0", NUMBER_DIGITS)).is_some());
        assert!(expand(DROP, &number("0", NUMBER_DIGITS + 1)).is_none());
        let exponent = format!(r#"{{"a":1.5e{}1}}"#, "0".repeat(NUMBER_DIGITS - 2));
        assert!(expand(DROP, &exponent).is_none());
        let name = |units: usize| format!(r#"{{"{}":1}}"#, r"\u00e9".repeat(units));
        assert!(expand(DROP, &name(NAME_UNITS)).is_some());
        assert!(expand(DROP, &name(NAME_UNITS + 1)).is_none());
    }

    #[test]
    fn many_keys_keep_jackson_order_and_last_value() {
        let count = 40_000;
        let (wide, reversed) = (keys('k', 0..count), keys('b', (0..count).rev()));
        let text =
            format!(r#"{{{wide}"k7":"x","n":null,"a":[{{"b0":1}},{{{reversed}"z":true}}]}}"#);
        let out = expand(DROP, &text).unwrap_or_default();
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap_or_default();
        let fields = parsed.as_object().map_or(0, serde_json::Map::len);
        assert_eq!(fields, count + 1);
        assert!(
            out.starts_with(r#"{"k0":0,"k1":1,"k2":2,"k3":3,"k4":4,"k5":5,"k6":6,"k7":"x","k8":8"#)
        );
        let items = parsed.get("a").and_then(serde_json::Value::as_array);
        let first = items.and_then(|items| items.first()).and_then(serde_json::Value::as_object);
        let names = first.map(|item| item.keys().take(3).collect::<Vec<_>>()).unwrap_or_default();
        assert_eq!(names, ["b0", "b39999", "b39998"]);
        assert_eq!(first.and_then(|item| item.get("z")), Some(&serde_json::Value::Null));
        let second = items.and_then(|items| items.get(1)).and_then(|item| item.get("b5"));
        assert_eq!(second, Some(&serde_json::Value::from(5)));
    }

    fn adjust(names: &mut Adjuster, text: &str) -> Option<String> {
        let arena = Bump::new();
        let document = DROP.parse(text, &arena, Some(names)).ok()?;
        serde_json::to_string(&document).ok()
    }

    #[test]
    fn adjusted_names_conflict_with_the_first_original() {
        let filler = keys('f', 0..20);
        let cases = [
            (format!(r#"{{{filler}"a_b":1,"a-b":2}}"#), true),
            (format!(r#"{{{filler}"a.b":1,"a-b":2}}"#), false),
            (format!(r#"{{{filler}"a.b":null,"a_b":1,"a-b":2}}"#), false),
            (format!(r#"{{{filler}"a_b":1,"a-b":[1,"x"]}}"#), false),
        ];
        for (text, expands) in cases {
            let mut names = Adjuster::new(Adjustment::Avro, Kind::Field);
            assert_eq!(adjust(&mut names, &text).is_some(), expands, "{text}");
        }
    }

    #[test]
    fn adjusted_names_are_remembered_across_payloads_as_in_java() {
        let mut names = Adjuster::new(Adjustment::Avro, Kind::Field);
        assert!(adjust(&mut names, r#"{"a.b":1}"#).is_some());
        assert!(adjust(&mut names, r#"{"a-b":2}"#).is_none());
        assert!(adjust(&mut names, r#"{"a-b":3}"#).is_some());
        assert!(adjust(&mut names, r#"{"x":[{"c.d":1},true],"c-d":1}"#).is_none());
        assert!(adjust(&mut names, r#"{"c-d":1}"#).is_none());
    }

    #[test]
    fn expansion_uses_no_heap_once_the_arena_has_grown() {
        let wide = keys('w', 0..40);
        let text = format!(
            r#"{{{wide}"a":[{{"x":1,"t":"q\"\u00e9"}},{{"y":[true,null]}}],"b":{{"c":1.5}},"w3":0}}"#
        );
        let (mut arena, mut out) = (Bump::new(), Vec::with_capacity(1024));
        let mut write = |arena: &Bump| {
            out.clear();
            KEEP.parse(&text, arena, None)
                .is_ok_and(|of| serde_json::to_writer(&mut out, &of).is_ok())
        };
        for _ in 0..3 {
            assert!(write(&arena));
            arena.reset();
        }
        let mut written = false;
        let heap = measure(|| written = write(&arena));
        assert_eq!((written, heap.count_total), (true, 0));
    }
}
