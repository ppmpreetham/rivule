use std::fmt::{Formatter, Result as Formatted};

use bumpalo::Bump;
use bumpalo::collections::Vec;
use rivule_core::{Schema, Type};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Deserializer as Json, Error};

const EXACT: f64 = 9_223_372_036_854_775_808.0;
const DIGITS: usize = 19;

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

#[derive(Clone, Copy)]
struct Tree<'a> {
    arena: &'a Bump,
    exact: bool,
}

impl<'de: 'a, 'a> DeserializeSeed<'de> for Tree<'a> {
    type Value = Node<'a>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Node<'a>, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de: 'a, 'a> Visitor<'de> for Tree<'a> {
    type Value = Node<'a>;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> Formatted {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Node<'a>, E> {
        Ok(Node::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Node<'a>, E> {
        Ok(Node::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Node<'a>, E> {
        Ok(Node::Int(value))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Node<'a>, E> {
        value.try_into().map(Node::Int).map_err(E::custom)
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Node<'a>, E> {
        if value.abs() < EXACT || self.exact {
            Ok(Node::Double(value))
        } else {
            Err(E::custom("a number is too large"))
        }
    }

    fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Node<'a>, E> {
        Ok(Node::Text(text))
    }

    fn visit_str<E>(self, text: &str) -> Result<Node<'a>, E> {
        Ok(Node::Text(self.arena.alloc_str(text)))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut from: A) -> Result<Node<'a>, A::Error> {
        let mut items = Vec::new_in(self.arena);
        while let Some(item) = from.next_element_seed(self)? {
            items.push(item);
        }
        Ok(Node::Array(items.into_bump_slice()))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut from: A) -> Result<Node<'a>, A::Error> {
        let mut fields = Vec::<(&str, Node<'_>)>::new_in(self.arena);
        while let Some((Node::Text(name), node)) = from.next_entry_seed(self, self)? {
            match fields.iter_mut().find(|(known, _)| *known == name) {
                Some((_, known)) => *known = node,
                None => fields.push((name, node)),
            }
        }
        Ok(Node::Object(fields.into_bump_slice()))
    }
}

fn has_huge_integer(text: &str) -> bool {
    let mut numbers = text.split(|char: char| !char.is_ascii_digit() && !"+-.eE".contains(char));
    numbers.any(|number| {
        number.len() >= DIGITS
            && number.bytes().skip(1).all(|byte| byte.is_ascii_digit())
            && number.parse::<i64>().is_err()
    })
}

impl Expansion {
    pub fn parse<'a>(self, text: &'a str, arena: &'a Bump) -> Result<Document<'a>, Error> {
        if !text.starts_with('{') {
            return Err(Error::custom("the text is not a JSON object"));
        }
        let node = Tree { arena, exact: !has_huge_integer(text) }
            .deserialize(&mut Json::from_str(text))?;
        let shape = self.shape(node, arena)?;
        shape.map(|shape| Document { node, shape }).ok_or_else(|| Error::custom("no shape"))
    }

    fn shape<'a>(self, node: Node<'a>, arena: &'a Bump) -> Result<Option<Shape<'a>>, Error> {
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
                    Ok::<_, Error>(match (merged, self.shape(*item, arena)?) {
                        (Some(left), Some(right)) => Some(left.merge(right, arena)?),
                        (left, right) => left.or(right),
                    })
                })?;
                let item = merged.ok_or_else(|| Error::custom("an array has no known type"))?;
                Shape::Array(arena.alloc(item))
            }
            Node::Object(fields) => {
                let mut shapes = Vec::with_capacity_in(fields.len(), arena);
                for &(name, node) in fields {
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
    fn merge(self, other: Self, arena: &'a Bump) -> Result<Self, Error> {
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
            _ => return Err(Error::custom("the items of an array have different types")),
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

    const DROP: Expansion = Expansion { nulls: Nulls::Ignore, empty_arrays: EmptyArrays::Ignore };
    const KEEP: Expansion =
        Expansion { nulls: Nulls::OptionalBytes, empty_arrays: EmptyArrays::OptionalString };

    fn expand(rules: Expansion, text: &str) -> Option<String> {
        let arena = Bump::new();
        rules.parse(text, &arena).ok().and_then(|of| serde_json::to_string(&of).ok())
    }

    #[test]
    fn objects_expand_like_debezium() {
        let cases = [
            (r#"{"a":1,"n":null,"e":[],"o":{}}"#, r#"{"a":1,"o":{}}"#),
            (r#"{"a":[{"x":1},{"y":"z","x":2}]}"#, r#"{"a":[{"x":1,"y":null},{"x":2,"y":"z"}]}"#),
            (r#"{"a":98.37282740013183}"#, r#"{"a":98.37282740013183}"#),
            (r#"{"i":1234567890123456789,"a":1e19}"#, r#"{"i":1234567890123456789,"a":1e+19}"#),
            (r#"{"a":12345678901234567890.5}"#, r#"{"a":1.2345678901234567e+19}"#),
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
            r#"{"a":12345678901234567890}"#,
            r#"{"a":99999999999999999999999}"#,
        ];
        assert!(texts.iter().all(|text| expand(DROP, text).is_none()));
    }

    #[test]
    fn expansion_uses_no_heap_once_the_arena_has_grown() {
        let text = r#"{"a":[{"x":1,"t":"q"},{"y":[true,null]}],"b":{"c":1.5}}"#;
        let (mut arena, mut out) = (Bump::new(), Vec::with_capacity(256));
        let mut write = |arena: &Bump| {
            out.clear();
            KEEP.parse(text, arena).and_then(|of| serde_json::to_writer(&mut out, &of)).is_ok()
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
