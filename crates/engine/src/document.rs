use std::fmt::{Debug, Formatter, Result as Formatted};
use std::hash::{BuildHasher as _, Hash};
use std::io::Write as _;
use std::iter::from_fn;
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
use rivule_core::{Adjuster, Conflict, Form, JavaFloat, Schema, Type, deep};
use serde::ser::Error as _;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

const DEPTH: usize = 1000;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Text<'a> {
    Plain(&'a str),
    Wide(&'a [u8]),
}

enum Piece<'a> {
    Run(&'a str),
    Lone(u16),
}

fn pieces(bytes: &[u8]) -> impl Iterator<Item = Piece<'_>> {
    let mut rest = bytes;
    from_fn(move || {
        let lone = |pair: &[u8]| pair[0] == 0xED && pair[1] >= 0xA0;
        let at = rest.windows(2).position(lone).unwrap_or(rest.len());
        if at > 0 {
            let (run, tail) = rest.split_at(at);
            rest = tail;
            return str::from_utf8(run).ok().map(Piece::Run);
        }
        let (&[_, high, low], tail) = rest.split_first_chunk::<3>()?;
        rest = tail;
        Some(Piece::Lone(0xD000 | u16::from(high & 0x3F) << 6 | u16::from(low & 0x3F)))
    })
}

impl<'a> Text<'a> {
    fn units(self) -> impl Iterator<Item = u16> + 'a {
        let (plain, wide) = match self {
            Self::Plain(text) => (text, &[][..]),
            Self::Wide(bytes) => ("", bytes),
        };
        plain.encode_utf16().chain(pieces(wide).flat_map(|piece| {
            let (run, lone) = match piece {
                Piece::Run(run) => (run, None),
                Piece::Lone(unit) => ("", Some(unit)),
            };
            run.encode_utf16().chain(lone)
        }))
    }

    fn longer(self, units: usize) -> bool {
        let bytes = match self {
            Self::Plain(text) => text.as_bytes(),
            Self::Wide(bytes) => bytes,
        };
        bytes.len() > units && self.units().nth(units).is_some()
    }

    fn escaped(self, bump: &'a Bump) -> &'a str {
        let bytes = match self {
            Self::Plain(text) => return text,
            Self::Wide(bytes) => bytes,
        };
        let mut out = String::with_capacity_in(bytes.len() + 3, bump);
        for piece in pieces(bytes) {
            match piece {
                Piece::Run(run) => out.push_str(run),
                Piece::Lone(unit) => {
                    use std::fmt::Write as _;
                    let _ = write!(out, "\\u{unit:04X}");
                }
            }
        }
        out.into_bump_str()
    }
}

fn lossy(bytes: &[u8]) -> std::string::String {
    pieces(bytes).fold(std::string::String::with_capacity(bytes.len()), |mut out, piece| {
        match piece {
            Piece::Run(run) => out.push_str(run),
            Piece::Lone(_) => out.push('?'),
        }
        out
    })
}

fn json_text(bytes: &[u8]) -> Result<Box<RawValue>, rivule_format::Error> {
    let mut out = std::vec::Vec::with_capacity(bytes.len() + 8);
    out.push(b'"');
    for piece in pieces(bytes) {
        match piece {
            Piece::Run(run) => {
                let start = out.len();
                rivule_format::write_json(&run, &mut out)?;
                out.pop();
                out.remove(start);
            }
            Piece::Lone(unit) => write!(out, "\\u{unit:04X}").map_err(serde_json::Error::io)?,
        }
    }
    out.push(b'"');
    let text = std::string::String::from_utf8(out).map_err(serde_json::Error::custom)?;
    Ok(RawValue::from_string(text)?)
}

#[derive(Debug, Clone, Copy)]
enum Node<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Double(f64),
    Text(Text<'a>),
    Array(&'a [Self]),
    Object(&'a [(Text<'a>, Self)], Option<&'a Index<'a>>),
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

fn position<K: Copy + Eq + Hash, T>(
    index: Option<&Index<'_>>,
    list: &[(K, T)],
    name: K,
) -> Option<usize> {
    let same = |at: usize| list.get(at).is_some_and(|&(known, _)| known == name);
    match index {
        Some(index) => index.table.find(index.hashing.hash_one(name), |&at| same(at)).copied(),
        None => list.iter().position(|&(known, _)| known == name),
    }
}

fn near<K: Copy + Eq + Hash, T>(
    index: Option<&Index<'_>>,
    list: &[(K, T)],
    at: usize,
    name: K,
) -> Option<usize> {
    let here = list.get(at).is_some_and(|&(known, _)| known == name);
    if here { Some(at) } else { position(index, list, name) }
}

struct Entries<'a, K, T> {
    list: Vec<'a, (K, T)>,
    index: Option<Index<'a>>,
    arena: Arena<'a>,
}

impl<'a, K: Copy + Eq + Hash, T: Copy> Entries<'a, K, T> {
    fn new(arena: Arena<'a>, capacity: usize) -> Self {
        Self { list: Vec::with_capacity_in(capacity, arena.bump), index: None, arena }
    }

    fn position(&self, name: K) -> Option<usize> {
        position(self.index.as_ref(), &self.list, name)
    }

    fn push(&mut self, name: K, value: T) {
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

    fn finish(self) -> (&'a [(K, T)], Option<&'a Index<'a>>) {
        let bump = self.arena.bump;
        let index = self.index.map(|index| &*bump.alloc(index));
        (self.list.into_bump_slice(), index)
    }
}

fn deeply<T: Serialize, S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
    deep(|| value.serialize(serializer))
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
    Array(#[serde(serialize_with = "deeply")] &'a Self),
    Object(#[serde(serialize_with = "deeply")] &'a [(&'a str, Self)]),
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
    #[error("a field name holds half a surrogate pair and field names are not adjusted")]
    Surrogate,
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

struct Joined<'a> {
    plain: &'a str,
    bytes: Vec<'a, u8>,
    high: Option<u16>,
    wide: bool,
}

impl Joined<'_> {
    fn flush(&mut self) {
        if let Some(unit) = self.high.take() {
            self.lone(unit);
        }
    }

    fn lone(&mut self, unit: u16) {
        self.wide = true;
        let (high, low) = ((unit >> 6) as u8 & 0x3F, unit as u8 & 0x3F);
        self.bytes.extend_from_slice(&[0xED, 0x80 | high, 0x80 | low]);
    }

    fn push(&mut self, char: char) {
        self.bytes.extend_from_slice(char.encode_utf8(&mut [0; 4]).as_bytes());
    }

    fn unit(&mut self, unit: u16) {
        if let Some(high) = self.high.take() {
            match char::decode_utf16([high, unit]).next() {
                Some(Ok(char)) => return self.push(char),
                _ => self.lone(high),
            }
        }
        match char::from_u32(u32::from(unit)) {
            Some(char) => self.push(char),
            None if unit < 0xDC00 => self.high = Some(unit),
            None => self.lone(unit),
        }
    }
}

impl<'a> Parser<'a> {
    fn bounded(self, lexer: &mut SliceLexer<'a>, units: usize) -> Result<Text<'a>, Invalid> {
        let text = self.text(lexer)?;
        if text.longer(units) { Err(Invalid::Long) } else { Ok(text) }
    }

    fn text(self, lexer: &mut SliceLexer<'a>) -> Result<Text<'a>, Error> {
        let bytes = Vec::new_in(self.arena.bump);
        let start = Joined { plain: "", bytes, high: None, wide: false };
        let mut joined = lexer.discarded().str_fold(
            start,
            |bytes, joined| {
                if bytes.is_empty() {
                    return Ok(());
                }
                let part = str::from_utf8(bytes).map_err(Utf8)?;
                joined.flush();
                if joined.bytes.is_empty() && joined.plain.is_empty() {
                    joined.plain = part;
                } else {
                    joined.bytes.extend_from_slice(part.as_bytes());
                }
                Ok::<_, Error>(())
            },
            |lexer, joined| {
                joined.bytes.extend_from_slice(take(&mut joined.plain).as_bytes());
                let kind = lexer.take_next().ok_or(Escape::Eof).map_err(Escaped)?;
                if kind == b'u' {
                    joined.unit(lexer.hex().map_err(Escaped)?);
                } else {
                    joined.flush();
                    joined.push(lexer.escape(kind).map_err(Escaped)?);
                }
                Ok(())
            },
        )?;
        joined.flush();
        let Joined { plain, bytes, wide, .. } = joined;
        Ok(match (bytes.is_empty(), wide) {
            (true, _) => Text::Plain(plain),
            (false, true) => Text::Wide(bytes.into_bump_slice()),
            (false, false) => Text::Plain(str::from_utf8(bytes.into_bump_slice()).map_err(Utf8)?),
        })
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
        deep(|| self.node_here(next, lexer))
    }

    fn node_here(self, next: u8, lexer: &mut SliceLexer<'a>) -> Result<Node<'a>, Invalid> {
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
        names: Option<&mut Adjuster>,
    ) -> Result<Option<Shape<'a>>, Invalid> {
        deep(|| self.shape_here(node, arena, names))
    }

    fn shape_here<'a>(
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
                    let name = adjusted(names.as_deref_mut(), original, arena)?;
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
    names: Option<&mut Adjuster>,
    original: Text<'a>,
    arena: Arena<'a>,
) -> Result<&'a str, Invalid> {
    let namer = names.as_ref().and_then(|names| names.namer());
    let valid = |namer: rivule_core::Namer| match original {
        Text::Plain(name) => namer.is_valid(name),
        Text::Wide(_) => false,
    };
    let (Some(names), Some(namer)) = (names, namer.filter(|&namer| !valid(namer))) else {
        return match original {
            Text::Plain(name) => Ok(name),
            Text::Wide(_) => Err(Invalid::Surrogate),
        };
    };
    let mut name = String::new_in(arena.bump);
    namer.write_units(original.units(), &mut name).map_err(|_| Invalid::Unknown)?;
    let name = name.into_bump_str();
    names.remember(original.escaped(arena.bump), name)?;
    Ok(name)
}

impl<'a> Shape<'a> {
    fn merge(self, other: Self, arena: Arena<'a>) -> Result<Self, Invalid> {
        deep(|| self.merge_here(other, arena))
    }

    fn merge_here(self, other: Self, arena: Arena<'a>) -> Result<Self, Invalid> {
        Ok(match (self, other) {
            (Self::Bytes, known)
            | (known, Self::Bytes)
            | (Self::EmptyArray, known @ Self::Array(_))
            | (known @ Self::Array(_), Self::EmptyArray) => known,
            (left, right) if !matches!(left, Self::Array(_) | Self::Object(_)) && left == right => {
                left
            }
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
        deep(|| self.schema_here(name))
    }

    fn schema_here(self, name: Option<&str>) -> Schema<'static> {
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
        deep(|| self.serialize_here(serializer))
    }
}

impl Document<'_> {
    fn serialize_here<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let form = self.form;
        match (self.node, self.shape) {
            (Node::Bool(value), _) => serializer.serialize_bool(value),
            (Node::Int(value), _) => serializer.serialize_i64(value),
            (Node::Double(value), _) => JavaFloat(value, form).serialize(serializer),
            (Node::Text(Text::Plain(text)), _) => serializer.serialize_str(text),
            (Node::Text(Text::Wide(bytes)), _) => match form {
                Form::Text(_) => json_text(bytes).map_err(S::Error::custom)?.serialize(serializer),
                _ => serializer.serialize_str(&lossy(bytes)),
            },
            (Node::Array(items), Shape::Array(&shape)) => {
                serializer.collect_seq(items.iter().map(|&node| Self { node, shape, form }))
            }
            (Node::Array(_), _) => serializer.collect_seq([(); 0]),
            (Node::Object(fields, index), Shape::Object(shapes)) => {
                serializer.collect_map(shapes.iter().enumerate().map(|(at, &(name, shape))| {
                    let found =
                        near(index, fields, at, Text::Plain(name)).and_then(|at| fields.get(at));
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

    use super::{
        Bump, Document, EmptyArrays, Expansion, NAME_UNITS, NUMBER_DIGITS, Node, Nulls, Shape,
    };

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

    fn nested(depth: usize) -> String {
        format!("{}1{}", r#"{"a":"#.repeat(depth), "}".repeat(depth))
    }

    #[test]
    fn nesting_stops_after_1000_containers_as_in_jackson() {
        let arena = Bump::new();
        let text = nested(1000);
        let document = KEEP.parse(&text, &arena, None).expect("1000 levels");
        assert!(serde_json::to_string(&document).is_ok_and(|out| out == text));
        let mut plain = Vec::new();
        rivule_format::write_java(&document.with(Form::String), &mut plain).expect("text");
        let java = format!("{}1{}", "Struct{a=".repeat(1000), "}".repeat(1000));
        assert_eq!(str::from_utf8(&plain).ok(), Some(java.as_str()));
        assert!(serde_json::to_string(&document.shape).is_ok());
        let schema = document.shape.schema(Some("payload"));
        assert!(serde_json::to_string(&schema).is_ok());
        drop(schema);
        assert!(KEEP.parse(&nested(1001), &arena, None).is_err());
        let arrays = format!(r#"{{"a":{}1{}}}"#, "[".repeat(999), "]".repeat(999));
        assert_eq!(expand(DROP, &arrays).as_deref(), Some(arrays.as_str()));
        let arrays = format!(r#"{{"a":{}1{}}}"#, "[".repeat(1000), "]".repeat(1000));
        assert!(expand(DROP, &arrays).is_none());
        let merged = format!(r#"{{"a":[{},{}]}}"#, nested(990), nested(990));
        assert!(expand(DROP, &merged).is_some());
    }

    #[test]
    fn half_surrogate_pairs_are_written_like_java() {
        let arena = Bump::new();
        let text = r#"{"a":"x\ud83dy","b":"\ude00","c":"\ud83d\ude00","d":"\ud83d\ud83d\ude00\n","e":"\ud83d\u0041","f":"\ud83dz"}"#;
        let document = DROP.parse(text, &arena, None).expect("expands");
        let json = serde_json::to_string(&document.with(Form::TEXT)).unwrap_or_default();
        assert_eq!(
            json,
            r#"{"a":"x\uD83Dy","b":"\uDE00","c":"😀","d":"\uD83D😀\n","e":"\uD83DA","f":"\uD83Dz"}"#
        );
        let mut plain = Vec::new();
        rivule_format::write_java(&document.with(Form::String), &mut plain).expect("text");
        assert_eq!(str::from_utf8(&plain).ok(), Some("Struct{a=x?y,b=?,c=😀,d=?😀\n,e=?A,f=?z}"));
        let binary = serde_json::to_string(&document.with(Form::Binary)).unwrap_or_default();
        assert_eq!(binary, r#"{"a":"x?y","b":"?","c":"😀","d":"?😀\n","e":"?A","f":"?z"}"#);
        assert!(DROP.parse(r#"{"k\ud83d":1}"#, &arena, None).is_err());
        let mut names = Adjuster::new(Adjustment::Avro, Kind::Field);
        assert_eq!(adjust(&mut names, r#"{"k\ud83d":1}"#).as_deref(), Some(r#"{"k_":null}"#));
        let mut names = Adjuster::new(Adjustment::AvroUnicode, Kind::Field);
        let unicode = adjust(&mut names, r#"{"k\ud83d":1}"#);
        assert_eq!(unicode.as_deref(), Some(r#"{"k_ud83d":null}"#));
        let mut names = Adjuster::new(Adjustment::Avro, Kind::Field);
        assert!(adjust(&mut names, r#"{"k\ud83d":1,"k-":2}"#).is_none());
        let name = |units: usize| format!(r#"{{"{}":1}}"#, r"\ud83d".repeat(units));
        let mut names = Adjuster::new(Adjustment::Avro, Kind::Field);
        assert!(adjust(&mut names, &name(NAME_UNITS)).is_some());
        assert!(adjust(&mut names, &name(NAME_UNITS + 1)).is_none());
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
        let document = DROP.parse(text, &arena, None).expect("expands");
        let json = serde_json::to_string(&document.with(Form::TEXT)).unwrap_or_default();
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
    fn a_nan_double_is_written_as_jackson_and_struct_text() {
        let nan = Document { node: Node::Double(f64::NAN), shape: Shape::Double, form: Form::TEXT };
        assert_eq!(serde_json::to_string(&nan).ok().as_deref(), Some(r#""NaN""#));
        let binary = serde_json::to_string(&nan.with(Form::Binary)).ok();
        assert_eq!(binary.as_deref(), Some("null"));
        let mut plain = Vec::new();
        rivule_format::write_java(&nan.with(Form::String), &mut plain).expect("text");
        assert_eq!(str::from_utf8(&plain).ok(), Some("NaN"));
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
