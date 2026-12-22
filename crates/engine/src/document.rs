use std::mem::take;

use bumpalo::Bump;
use bumpalo::collections::{String, Vec};
use hifijson::escape::{Error as Escape, Lex as _};
use hifijson::num::LexWrite as _;
use hifijson::str::Error::{Escape as Escaped, Utf8};
use hifijson::str::LexWrite as _;
use hifijson::token::Lex;
use hifijson::{Error, Expect, Read as _, SliceLexer};
use rivule_core::{Namer, Schema, Type};
use serde::{Deserialize, Serialize, Serializer};

const DEPTH: usize = 128;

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
    pub names: Option<Namer>,
}

#[derive(Debug, Clone, Copy)]
enum Node<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Double(f64),
    Text(&'a str),
    Array(&'a [Self]),
    Object(&'a [(&'a str, Self)]),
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
}

#[derive(Debug, thiserror::Error)]
pub enum Invalid {
    #[error(
        "The Kafka Connect schema name '{0}' is not a valid Avro schema name and its replacement '{1}' conflicts with another different schema '{2}'"
    )]
    Conflict(Box<str>, Box<str>, Box<str>),
    #[error("it is not valid JSON: {0}")]
    Syntax(#[from] Error),
    #[error("it is not a JSON object")]
    NotAnObject,
    #[error("a number is too large")]
    Number,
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
    arena: &'a Bump,
    depth: usize,
}

impl<'a> Parser<'a> {
    fn text(self, lexer: &mut SliceLexer<'a>) -> Result<&'a str, Error> {
        let joined = String::new_in(self.arena);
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
        let parsed = if parts.is_int() {
            text.parse().map(Node::Int).ok()
        } else {
            text.parse::<f64>().ok().filter(|value| value.is_finite()).map(Node::Double)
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
            b'"' => Node::Text(self.text(lexer)?),
            b'[' => {
                let inner = inner()?;
                let mut items = Vec::new_in(self.arena);
                lexer.discarded().seq(b']', Lex::ws_peek, |next, lexer| {
                    items.push(inner.node(next, lexer)?);
                    Ok::<_, Invalid>(())
                })?;
                Node::Array(items.into_bump_slice())
            }
            b'{' => {
                let inner = inner()?;
                let mut fields = Vec::<(&str, Node<'_>)>::new_in(self.arena);
                lexer.discarded().seq(b'}', Lex::ws_peek, |next, lexer| {
                    if next != b'"' {
                        return Err(Expect::String.into());
                    }
                    let name = self.text(lexer)?;
                    lexer.expect(Lex::ws_peek, b':').ok_or(Expect::Colon)?;
                    let next = lexer.ws_peek().ok_or(Expect::Value)?;
                    let node = inner.node(next, lexer)?;
                    match fields.iter_mut().find(|(known, _)| *known == name) {
                        Some((_, known)) => *known = node,
                        None => fields.push((name, node)),
                    }
                    Ok::<_, Invalid>(())
                })?;
                Node::Object(fields.into_bump_slice())
            }
            _ => return Err(Expect::Value.into()),
        })
    }
}

impl Expansion {
    pub fn parse<'a>(self, text: &'a str, arena: &'a Bump) -> Result<Document<'a>, Invalid> {
        if !text.starts_with('{') {
            return Err(Invalid::NotAnObject);
        }
        let node =
            Parser { arena, depth: DEPTH }.node(b'{', &mut SliceLexer::new(text.as_bytes()))?;
        let shape = self.shape(node, arena)?.ok_or(Invalid::Unknown)?;
        Ok(Document { node, shape })
    }

    fn shape<'a>(self, node: Node<'a>, arena: &'a Bump) -> Result<Option<Shape<'a>>, Invalid> {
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
                let merged = items.iter().try_fold(None, |merged: Option<Shape<'_>>, item| {
                    Ok::<_, Invalid>(match (merged, self.shape(*item, arena)?) {
                        (Some(left), Some(right)) => Some(left.merge(right, arena)?),
                        (left, right) => left.or(right),
                    })
                })?;
                let item = merged.ok_or(Invalid::Unknown)?;
                Shape::Array(arena.alloc(item))
            }
            Node::Object(fields) => {
                let mut shapes = Vec::with_capacity_in(fields.len(), arena);
                for &(original, node) in fields {
                    let name = match self.names.filter(|names| !names.is_valid(original)) {
                        Some(names) => {
                            let mut adjusted = String::new_in(arena);
                            names.write(original, &mut adjusted).map_err(|_| Invalid::Unknown)?;
                            adjusted.into_bump_str()
                        }
                        None => original,
                    };
                    if shapes.iter().any(|&(known, _)| known == name) {
                        let first = fields.iter().find(|&&(other, _)| {
                            self.names.is_some_and(|names| names.adjust(other) == name)
                        });
                        let first = first.map_or(name, |&(other, _)| other);
                        if name != original && first != name && first != original {
                            return Err(Invalid::Conflict(
                                original.into(),
                                name.into(),
                                first.into(),
                            ));
                        }
                        continue;
                    }
                    shapes.extend(self.shape(node, arena)?.map(|shape| (name, shape)));
                }
                Shape::Object(shapes.into_bump_slice())
            }
        }))
    }
}

fn find<'a, T: Copy>(fields: &[(&'a str, T)], at: usize, name: &str) -> Option<(usize, T)> {
    let same = |&(_, (known, _)): &(usize, &(&'a str, T))| *known == name;
    let mut all = fields.iter().enumerate();
    let near = fields.get(at).map(|field| (at, field)).filter(same);
    near.or_else(|| all.find(same)).map(|(at, &(_, found))| (at, found))
}

impl<'a> Shape<'a> {
    fn merge(self, other: Self, arena: &'a Bump) -> Result<Self, Invalid> {
        Ok(match (self, other) {
            (Self::Bytes, known)
            | (known, Self::Bytes)
            | (Self::EmptyArray, known @ Self::Array(_))
            | (known @ Self::Array(_), Self::EmptyArray) => known,
            (left, right) if left == right => left,
            (Self::Array(left), Self::Array(right)) => {
                Self::Array(arena.alloc(left.merge(*right, arena)?))
            }
            (Self::Object(left), Self::Object(right)) => {
                let mut fields = Vec::from_iter_in(left.iter().copied(), arena);
                for (at, &(name, shape)) in right.iter().enumerate() {
                    match find(&fields, at, name) {
                        Some((at, known)) => fields[at].1 = known.merge(shape, arena)?,
                        None => fields.push((name, shape)),
                    }
                }
                Self::Object(fields.into_bump_slice())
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

impl Serialize for Document<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match (self.node, self.shape) {
            (Node::Bool(value), _) => serializer.serialize_bool(value),
            (Node::Int(value), _) => serializer.serialize_i64(value),
            (Node::Double(value), _) => serializer.serialize_f64(value),
            (Node::Text(text), _) => serializer.serialize_str(text),
            (Node::Array(items), Shape::Array(&shape)) => {
                serializer.collect_seq(items.iter().map(|&node| Self { node, shape }))
            }
            (Node::Array(_), _) => serializer.collect_seq([(); 0]),
            (Node::Object(fields), Shape::Object(shapes)) => {
                serializer.collect_map(shapes.iter().enumerate().map(|(at, &(name, shape))| {
                    let node = find(fields, at, name).map_or(Node::Null, |(_, node)| node);
                    (name, Self { node, shape })
                }))
            }
            (Node::Null | Node::Object(_), _) => serializer.serialize_none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use allocation_counter::measure;

    use super::{Bump, EmptyArrays, Expansion, Nulls};

    const DROP: Expansion =
        Expansion { nulls: Nulls::Ignore, empty_arrays: EmptyArrays::Ignore, names: None };
    const KEEP: Expansion = Expansion {
        nulls: Nulls::OptionalBytes,
        empty_arrays: EmptyArrays::OptionalString,
        names: None,
    };

    fn expand(rules: Expansion, text: &str) -> Option<String> {
        let arena = Bump::new();
        rules.parse(text, &arena).ok().and_then(|of| serde_json::to_string(&of).ok())
    }

    #[test]
    fn nesting_stops_after_128_containers() {
        let nested = |depth: usize| format!("{}1{}", r#"{"a":"#.repeat(depth), "}".repeat(depth));
        let arena = Bump::new();
        let text = nested(128);
        let document = KEEP.parse(&text, &arena).expect("128 levels");
        assert!(serde_json::to_string(&document).is_ok_and(|out| out == text));
        assert!(document.shape.schema(None).fields.is_some());
        assert!(KEEP.parse(&nested(129), &arena).is_err());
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
            r#"{"a":1e999}"#,
            r#"{"a":12345678901234567890}"#,
            r#"{"a":99999999999999999999999}"#,
        ];
        assert!(texts.iter().all(|text| expand(DROP, text).is_none()));
    }

    #[test]
    fn expansion_uses_no_heap_once_the_arena_has_grown() {
        let text = r#"{"a":[{"x":1,"t":"q\"\u00e9"},{"y":[true,null]}],"b":{"c":1.5}}"#;
        let (mut arena, mut out) = (Bump::new(), Vec::with_capacity(256));
        let mut write = |arena: &Bump| {
            out.clear();
            KEEP.parse(text, arena).is_ok_and(|of| serde_json::to_writer(&mut out, &of).is_ok())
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
