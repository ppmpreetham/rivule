use std::borrow::Cow;

use arrayvec::ArrayVec;
use rivule_config::java_trim;
use rivule_core::{Field, Form, Node, Schema, Type};
use serde::ser::{Error as _, SerializeMap, SerializeStruct};
use serde::{Deserialize, Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;

use super::Error;
use super::edit::{Position, Unnamed, write_text};

const DEPTH: usize = 8;
const UNPICKED: &str = "StringifyFields found no struct on the path";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StringifySettings {
    #[serde(rename = "type")]
    _type: String,
    fields: String,
}

#[derive(Debug)]
pub struct Stringify {
    paths: Targets,
}

#[derive(Debug, Default)]
pub struct Targets {
    knots: Vec<Knot>,
}

#[derive(Debug)]
struct Knot {
    name: Box<str>,
    parent: Option<usize>,
    target: bool,
}

pub struct Retyped<'s> {
    pub leaves: Vec<ArrayVec<&'s str, DEPTH>>,
}

pub struct Retype<'t, T: ?Sized, U: ?Sized> {
    pub value: &'t T,
    pub reference: &'t U,
    pub paths: &'t Targets,
    pub form: Form,
}

struct Context<'t, U: ?Sized> {
    reference: &'t U,
    paths: &'t Targets,
    form: Form,
}

struct Inside<'t, S, U: ?Sized> {
    inner: S,
    context: Context<'t, U>,
    at: Option<usize>,
}

struct Entry<'t, T: ?Sized, U: ?Sized> {
    value: &'t T,
    context: Context<'t, U>,
    child: Option<usize>,
}

struct Within<'t, T: ?Sized, U: ?Sized> {
    value: &'t T,
    context: Context<'t, U>,
    at: Option<usize>,
}

struct IntoMap<'t, M, U: ?Sized> {
    map: M,
    context: Context<'t, U>,
    at: Option<usize>,
    child: Option<usize>,
}

struct Pick<'p, S, U: ?Sized> {
    path: &'p [&'p str],
    out: S,
    context: Context<'p, U>,
    knot: usize,
}

struct PickMap<'p, S: Serializer, U: ?Sized> {
    path: &'p [&'p str],
    out: Option<S>,
    context: Context<'p, U>,
    knot: usize,
    hit: bool,
    done: Option<S::Ok>,
}

pub struct Whole<'t, T: ?Sized> {
    pub value: &'t T,
    pub paths: &'t Targets,
    pub knot: (usize, usize),
    pub form: Form,
}

struct Rooted<'t, T: ?Sized> {
    names: &'t [&'t str],
    value: &'t T,
}

struct Json<'a, T: ?Sized>(&'a T, Form);

pub struct IsNull;

struct Child<'t> {
    paths: &'t Targets,
    at: Option<usize>,
}

impl<U: ?Sized> Clone for Context<'_, U> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<U: ?Sized> Copy for Context<'_, U> {}

impl Stringify {
    pub fn new(settings: &StringifySettings) -> Result<Self, Error> {
        let items = || settings.fields.split(',').map(java_trim).filter(|item| !item.is_empty());
        let blank = |item: &&str| item.split('.').any(|part| java_trim(part).is_empty());
        let bad = items().filter(blank).collect::<Vec<_>>();
        if !bad.is_empty() {
            let bad = bad.join(", ");
            return Err(Error::Stringify(
                format!("StringifyFields cannot use the path {bad}").into(),
            ));
        }
        let mut paths = Targets::default();
        for item in items() {
            let parts = item.split('.').map(java_trim).collect::<Vec<_>>();
            paths.insert(&parts);
        }
        Ok(Self { paths })
    }

    pub fn retype<'s>(&self, schema: &'s Schema<'_>) -> Result<Retyped<'s>, Box<str>> {
        let mut retyped = Retyped { leaves: Vec::new() };
        let mut named = Vec::new();
        self.walk(schema, None, &mut ArrayVec::new(), &mut retyped, &mut named)?;
        if !named.is_empty() {
            let mut first = Vec::new();
            check(schema, &named, &retyped, &mut ArrayVec::new(), &mut first)?;
        }
        Ok(retyped)
    }

    fn walk<'s>(
        &self,
        schema: &'s Schema<'_>,
        at: Option<usize>,
        prefix: &mut ArrayVec<&'s str, DEPTH>,
        retyped: &mut Retyped<'s>,
        named: &mut Vec<&'s str>,
    ) -> Result<bool, Box<str>> {
        let mut changed = false;
        for field in schema.fields.iter().flatten() {
            let Some(child) = self.paths.child(at, &field.name) else { continue };
            let inner = field.schema.as_ref();
            if prefix.try_push(&field.name).is_err() {
                return Err("StringifyFields cannot follow a path this deep".into());
            }
            if self.paths.knots[child].target {
                if inner.r#type != Type::String {
                    retyped.leaves.push(prefix.iter().copied().collect());
                    changed = true;
                }
            } else if inner.r#type == Type::Struct {
                changed |= self.walk(inner, Some(child), prefix, retyped, named)?;
            } else {
                let path = prefix.join(".");
                let kind = inner.r#type.name();
                return Err(format!(
                    "Field path '{path}' in 'fields' navigates into a non-struct field of type {kind}; only struct fields can contain nested targets"
                )
                .into());
            }
            prefix.pop();
        }
        if changed && let Some(name) = schema.name.as_deref() {
            named.push(name);
        }
        Ok(changed)
    }
}

fn check<'s>(
    schema: &'s Schema<'_>,
    named: &[&str],
    retyped: &Retyped<'s>,
    prefix: &mut ArrayVec<&'s str, DEPTH>,
    first: &mut Vec<(&'s str, ArrayVec<&'s str, DEPTH>)>,
) -> Result<(), Box<str>> {
    for field in schema.fields.iter().flatten() {
        let inner = field.schema.as_ref();
        if inner.r#type != Type::Struct {
            continue;
        }
        if prefix.try_push(&field.name).is_err() {
            return Err("StringifyFields cannot follow a path this deep".into());
        }
        if retyped.leaves.iter().any(|leaf| leaf[..] == prefix[..]) {
            prefix.pop();
            continue;
        }
        if let Some(name) = inner.name.as_deref().filter(|name| named.contains(name)) {
            match first.iter().find(|(known, _)| *known == name) {
                None => first.push((name, prefix.iter().copied().collect())),
                Some((_, path)) if same(retyped, path, prefix) => {}
                Some((_, path)) => {
                    let (path, other) = (path.join("."), prefix.join("."));
                    return Err(format!(
                        "The fields '{path}' and '{other}' share the schema '{name}', but 'fields' retypes them differently; configure the same nested paths under both fields"
                    )
                    .into());
                }
            }
        }
        check(inner, named, retyped, prefix, first)?;
        prefix.pop();
    }
    Ok(())
}

fn same(retyped: &Retyped<'_>, left: &[&str], right: &[&str]) -> bool {
    let tails = |base: &[&str]| {
        let under = retyped.leaves.iter().filter(|leaf| leaf.len() > base.len());
        let under = under.filter(|leaf| leaf.starts_with(base));
        let mut tails = under.map(|leaf| &leaf[base.len()..]).collect::<Vec<_>>();
        tails.sort_unstable();
        tails
    };
    tails(left) == tails(right)
}

impl Targets {
    pub fn insert(&mut self, path: &[&str]) {
        let mut at = None;
        for part in path {
            let found = self.child(at, part);
            at = Some(found.unwrap_or_else(|| {
                self.knots.push(Knot { name: (*part).into(), parent: at, target: false });
                self.knots.len() - 1
            }));
        }
        if let Some(at) = at {
            self.knots[at].target = true;
        }
    }

    pub fn child(&self, at: Option<usize>, name: &str) -> Option<usize> {
        self.knots.iter().position(|knot| knot.parent == at && *knot.name == *name)
    }

    pub const fn is_empty(&self) -> bool {
        self.knots.is_empty()
    }

    pub fn locate(&self, path: &[&str]) -> Option<(usize, usize)> {
        let find = |path: &[&str]| {
            let found = path.iter().try_fold(None, |at, name| self.child(at, name).map(Some));
            found.flatten().filter(|&at| self.target(at))
        };
        find(path).map(|at| (at, 2)).or_else(|| Some((find(path.get(1..)?)?, 1)))
    }

    fn target(&self, at: usize) -> bool {
        self.knots.get(at).is_some_and(|knot| knot.target)
    }

    fn parent(&self, at: usize) -> bool {
        self.knots.iter().any(|knot| knot.parent == Some(at))
    }

    fn path(&self, at: usize) -> ArrayVec<&str, DEPTH> {
        let mut path = ArrayVec::<&str, DEPTH>::new();
        let mut at = Some(at);
        while let Some(knot) = at.and_then(|at| self.knots.get(at)) {
            if path.try_push(&knot.name).is_err() {
                break;
            }
            at = knot.parent;
        }
        path.reverse();
        path
    }

    pub fn schema<'a>(&self, schema: Schema<'a>) -> Schema<'a> {
        if self.is_empty() {
            return schema;
        }
        self.owned(schema, None)
    }

    fn owned<'a>(&self, mut schema: Schema<'a>, at: Option<usize>) -> Schema<'a> {
        let fields = schema.fields.take().map(|fields| {
            let fields = fields.into_iter().map(|field| {
                let schema = match self.child(at, &field.name) {
                    Some(child) => self.node(field.schema, child),
                    None => field.schema,
                };
                Field { name: field.name, schema }
            });
            fields.collect()
        });
        Schema { fields, ..schema }
    }

    fn node<'a>(&self, node: Node<'a>, at: usize) -> Node<'a> {
        let schema = node.as_ref();
        if self.target(at) {
            if schema.r#type == Type::String {
                return node;
            }
            let text = Schema::from(Type::String);
            return Node::Owned(if schema.optional { text.optional() } else { text });
        }
        if schema.r#type != Type::Struct {
            return node;
        }
        match node {
            Node::Owned(schema) => {
                Node::Owned(self.owned(Schema { default: None, ..schema }, Some(at)))
            }
            Node::Shared(schema) => Node::Owned(self.owned(shallow(schema), Some(at))),
        }
    }
}

fn shallow<'a>(schema: &'a Schema<'a>) -> Schema<'a> {
    let fields = schema.fields.as_ref().map(|fields| {
        let fields = fields.iter().map(|field| Field {
            name: Cow::Borrowed(&*field.name),
            schema: Node::Shared(field.schema.as_ref()),
        });
        fields.collect()
    });
    let mut copy = Schema::from(schema.r#type);
    let parameters = schema.parameters.0.iter();
    copy.parameters.0.extend(parameters.map(|(name, value)| (*name, Cow::Borrowed(&**value))));
    Schema {
        fields,
        optional: schema.optional,
        name: schema.name.as_deref().map(Cow::Borrowed),
        version: schema.version,
        doc: schema.doc.as_deref().map(Cow::Borrowed),
        default: None,
        ..copy
    }
}

impl<T: Serialize + ?Sized, U: Serialize + ?Sized> Serialize for Retype<'_, T, U> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let context = Context { reference: self.reference, paths: self.paths, form: self.form };
        self.value.serialize(Inside { inner: serializer, context, at: None })
    }
}

impl<T: Serialize + ?Sized> Serialize for Whole<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (knot, depth) = self.knot;
        let path = self.paths.path(knot);
        let Some(names) = path.get(..depth) else { return serializer.serialize_none() };
        let reference = &Rooted { names, value: self.value };
        let context = Context { reference, paths: self.paths, form: self.form };
        reference.serialize(Pick { path: &path, out: serializer, context, knot })
    }
}

impl<T: Serialize + ?Sized> Serialize for Rooted<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some((name, names)) = self.names.split_first() else {
            return self.value.serialize(serializer);
        };
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(name, &Rooted { names, value: self.value })?;
        map.end()
    }
}

impl<T: Serialize + ?Sized, U: Serialize + ?Sized> Serialize for Within<'_, T, U> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(Inside { inner: serializer, context: self.context, at: self.at })
    }
}

impl<T: Serialize + ?Sized, U: Serialize + ?Sized> Serialize for Entry<'_, T, U> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { value, context, child } = *self;
        match child {
            None => value.serialize(serializer),
            Some(at) if context.paths.target(at) => {
                let path = context.paths.path(at);
                let out = Pick { path: &path, out: serializer, context, knot: at };
                context.reference.serialize(out)
            }
            Some(at) => value.serialize(Inside { inner: serializer, context, at: Some(at) }),
        }
    }
}

impl<T: ?Sized, U: ?Sized> Clone for Entry<'_, T, U> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: ?Sized, U: ?Sized> Copy for Entry<'_, T, U> {}

impl<'t, S: Serializer, U: Serialize + ?Sized> Inside<'t, S, U> {
    const fn within<'v, T: ?Sized>(&self, value: &'v T) -> Within<'v, T, U>
    where
        't: 'v,
    {
        Within { value, context: self.context, at: self.at }
    }
}

impl<'t, S: Serializer, U: Serialize + ?Sized> Serializer for Inside<'t, S, U> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = S::SerializeSeq;
    type SerializeTuple = S::SerializeTuple;
    type SerializeTupleStruct = S::SerializeTupleStruct;
    type SerializeTupleVariant = S::SerializeTupleVariant;
    type SerializeMap = IntoMap<'t, S::SerializeMap, U>;
    type SerializeStruct = IntoMap<'t, S::SerializeStruct, U>;
    type SerializeStructVariant = S::SerializeStructVariant;

    fn serialize_bool(self, v: bool) -> Result<S::Ok, S::Error> {
        self.inner.serialize_bool(v)
    }
    fn serialize_i8(self, v: i8) -> Result<S::Ok, S::Error> {
        self.inner.serialize_i8(v)
    }
    fn serialize_i16(self, v: i16) -> Result<S::Ok, S::Error> {
        self.inner.serialize_i16(v)
    }
    fn serialize_i32(self, v: i32) -> Result<S::Ok, S::Error> {
        self.inner.serialize_i32(v)
    }
    fn serialize_i64(self, v: i64) -> Result<S::Ok, S::Error> {
        self.inner.serialize_i64(v)
    }
    fn serialize_i128(self, v: i128) -> Result<S::Ok, S::Error> {
        self.inner.serialize_i128(v)
    }
    fn serialize_u8(self, v: u8) -> Result<S::Ok, S::Error> {
        self.inner.serialize_u8(v)
    }
    fn serialize_u16(self, v: u16) -> Result<S::Ok, S::Error> {
        self.inner.serialize_u16(v)
    }
    fn serialize_u32(self, v: u32) -> Result<S::Ok, S::Error> {
        self.inner.serialize_u32(v)
    }
    fn serialize_u64(self, v: u64) -> Result<S::Ok, S::Error> {
        self.inner.serialize_u64(v)
    }
    fn serialize_u128(self, v: u128) -> Result<S::Ok, S::Error> {
        self.inner.serialize_u128(v)
    }
    fn serialize_f32(self, v: f32) -> Result<S::Ok, S::Error> {
        self.inner.serialize_f32(v)
    }
    fn serialize_f64(self, v: f64) -> Result<S::Ok, S::Error> {
        self.inner.serialize_f64(v)
    }
    fn serialize_char(self, v: char) -> Result<S::Ok, S::Error> {
        self.inner.serialize_char(v)
    }
    fn serialize_str(self, v: &str) -> Result<S::Ok, S::Error> {
        self.inner.serialize_str(v)
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<S::Ok, S::Error> {
        self.inner.serialize_bytes(v)
    }
    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.inner.serialize_none()
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        let within = self.within(value);
        self.inner.serialize_some(&within)
    }
    fn serialize_unit(self) -> Result<S::Ok, S::Error> {
        self.inner.serialize_unit()
    }
    fn serialize_unit_struct(self, name: &'static str) -> Result<S::Ok, S::Error> {
        self.inner.serialize_unit_struct(name)
    }
    fn serialize_unit_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
    ) -> Result<S::Ok, S::Error> {
        self.inner.serialize_unit_variant(name, index, variant)
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        let within = self.within(value);
        self.inner.serialize_newtype_struct(name, &within)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        self.inner.serialize_newtype_variant(name, index, variant, value)
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<S::SerializeSeq, S::Error> {
        self.inner.serialize_seq(len)
    }
    fn serialize_tuple(self, len: usize) -> Result<S::SerializeTuple, S::Error> {
        self.inner.serialize_tuple(len)
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<S::SerializeTupleStruct, S::Error> {
        self.inner.serialize_tuple_struct(name, len)
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<S::SerializeTupleVariant, S::Error> {
        self.inner.serialize_tuple_variant(name, index, variant, len)
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, S::Error> {
        let map = self.inner.serialize_map(len)?;
        Ok(IntoMap { map, context: self.context, at: self.at, child: None })
    }
    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, S::Error> {
        let map = self.inner.serialize_struct(name, len)?;
        Ok(IntoMap { map, context: self.context, at: self.at, child: None })
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<S::SerializeStructVariant, S::Error> {
        self.inner.serialize_struct_variant(name, index, variant, len)
    }
    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        self.inner.collect_str(value)
    }
    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }
}

impl<'t, M, U: Serialize + ?Sized> IntoMap<'t, M, U> {
    const fn entry<'v, T: ?Sized>(&self, value: &'v T, child: Option<usize>) -> Entry<'v, T, U>
    where
        't: 'v,
    {
        Entry { value, context: self.context, child }
    }

    fn child<K: Serialize + ?Sized>(&self, key: &K) -> Option<usize> {
        key.serialize(Child { paths: self.context.paths, at: self.at }).ok().flatten()
    }
}

impl<M: SerializeMap, U: Serialize + ?Sized> SerializeMap for IntoMap<'_, M, U> {
    type Ok = M::Ok;
    type Error = M::Error;

    fn serialize_key<K: Serialize + ?Sized>(&mut self, key: &K) -> Result<(), M::Error> {
        self.child = self.child(key);
        self.map.serialize_key(key)
    }

    fn serialize_value<V: Serialize + ?Sized>(&mut self, value: &V) -> Result<(), M::Error> {
        let entry = self.entry(value, self.child);
        self.map.serialize_value(&entry)
    }

    fn serialize_entry<K: Serialize + ?Sized, V: Serialize + ?Sized>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), M::Error> {
        let entry = self.entry(value, self.child(key));
        self.map.serialize_entry(key, &entry)
    }

    fn end(self) -> Result<M::Ok, M::Error> {
        self.map.end()
    }
}

impl<M: SerializeStruct, U: Serialize + ?Sized> SerializeStruct for IntoMap<'_, M, U> {
    type Ok = M::Ok;
    type Error = M::Error;

    fn serialize_field<V: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &V,
    ) -> Result<(), M::Error> {
        let entry = self.entry(value, self.context.paths.child(self.at, key));
        self.map.serialize_field(key, &entry)
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), M::Error> {
        self.map.skip_field(key)
    }

    fn end(self) -> Result<M::Ok, M::Error> {
        self.map.end()
    }
}

impl<'p, S: Serializer, U: Serialize + ?Sized> Serializer for Pick<'p, S, U> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeMap = PickMap<'p, S, U>;
    type SerializeStruct = PickMap<'p, S, U>;

    serializer_unsupported! {
        err = (S::Error::custom(UNPICKED));
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str bytes unit_struct
        unit_variant newtype_variant seq tuple tuple_struct tuple_variant struct_variant i128 u128
    }

    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.out.serialize_none()
    }

    fn serialize_unit(self) -> Result<S::Ok, S::Error> {
        self.out.serialize_none()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<S::Ok, S::Error> {
        value.serialize(self)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<PickMap<'p, S, U>, S::Error> {
        Ok(self.map())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<PickMap<'p, S, U>, S::Error> {
        Ok(self.map())
    }
}

impl<'p, S: Serializer, U: ?Sized> Pick<'p, S, U> {
    fn map(self) -> PickMap<'p, S, U> {
        let Self { path, out, context, knot } = self;
        PickMap { path, out: Some(out), context, knot, hit: false, done: None }
    }
}

impl<S: Serializer, U: Serialize + ?Sized> PickMap<'_, S, U> {
    fn take<V: Serialize + ?Sized>(&mut self, value: &V) -> Result<(), S::Error> {
        if !self.hit {
            return Ok(());
        }
        self.hit = false;
        let Some(out) = self.out.take() else { return Ok(()) };
        let (context, knot) = (self.context, self.knot);
        self.done = Some(match self.path {
            [_] if value.serialize(IsNull).unwrap_or(false) => out.serialize_none(),
            [_] if context.paths.parent(knot) => {
                out.serialize_some(&Json(&Within { value, context, at: Some(knot) }, context.form))
            }
            [_] => out.serialize_some(&Json(value, context.form)),
            [_, rest @ ..] => value.serialize(Pick { path: rest, out, context, knot }),
            [] => out.serialize_none(),
        }?);
        Ok(())
    }

    fn finish(self) -> Result<S::Ok, S::Error> {
        match (self.done, self.out) {
            (Some(done), _) => Ok(done),
            (None, Some(out)) => out.serialize_none(),
            (None, None) => Err(S::Error::custom(UNPICKED)),
        }
    }
}

impl<S: Serializer, U: Serialize + ?Sized> SerializeMap for PickMap<'_, S, U> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_key<K: Serialize + ?Sized>(&mut self, key: &K) -> Result<(), S::Error> {
        let first = self.path.first().map(core::slice::from_ref).unwrap_or_default();
        self.hit = self.out.is_some()
            && !first.is_empty()
            && key.serialize(Position(first)).ok().flatten().is_some();
        Ok(())
    }

    fn serialize_value<V: Serialize + ?Sized>(&mut self, value: &V) -> Result<(), S::Error> {
        self.take(value)
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        self.finish()
    }
}

impl<S: Serializer, U: Serialize + ?Sized> SerializeStruct for PickMap<'_, S, U> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<V: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &V,
    ) -> Result<(), S::Error> {
        self.hit = self.out.is_some() && self.path.first() == Some(&key);
        self.take(value)
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        self.finish()
    }
}

impl<T: Serialize + ?Sized> Serialize for Json<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        write_text(self.0, true, self.1, serializer)
    }
}

impl Serializer for IsNull {
    type Ok = bool;
    type Error = Unnamed;

    serializer_unsupported! {
        err = (Unnamed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str bytes unit_struct unit_variant
        newtype_variant seq tuple tuple_struct tuple_variant map struct struct_variant i128 u128
    }

    fn serialize_none(self) -> Result<bool, Unnamed> {
        Ok(true)
    }

    fn serialize_unit(self) -> Result<bool, Unnamed> {
        Ok(true)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<bool, Unnamed> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<bool, Unnamed> {
        value.serialize(self)
    }
}

impl Serializer for Child<'_> {
    type Ok = Option<usize>;
    type Error = Unnamed;

    serializer_unsupported! {
        err = (Unnamed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_str(self, name: &str) -> Result<Option<usize>, Unnamed> {
        Ok(self.paths.child(self.at, name))
    }
}

#[cfg(test)]
mod tests {
    use allocation_counter::measure;
    use rivule_core::{Form, Schema, Type};
    use serde_json::json;

    use super::{Retype, Stringify, StringifySettings, Targets, Whole};

    fn paths(fields: &str) -> Result<Stringify, String> {
        let settings = StringifySettings { _type: String::new(), fields: fields.into() };
        Stringify::new(&settings).map_err(|error| error.to_string())
    }

    fn geometry() -> Schema<'static> {
        Schema::logical(Type::Struct, "io.debezium.data.geometry.Geometry")
            .optional()
            .field("wkb", Schema::from(Type::Bytes))
            .field("srid", Schema::from(Type::Int32).optional())
    }

    fn row() -> Schema<'static> {
        Schema::logical(Type::Struct, "t.Value")
            .optional()
            .field("id", Schema::from(Type::Int32))
            .field("name", Schema::from(Type::String).optional())
            .field("g", geometry())
            .field("h", geometry())
    }

    fn envelope() -> Schema<'static> {
        let source = Schema::logical(Type::Struct, "io.debezium.connector.postgresql.Source")
            .field("lsn", Schema::from(Type::Int64).optional());
        let transaction = Schema::logical(Type::Struct, "event.block")
            .optional()
            .field("id", Schema::from(Type::String))
            .field("total_order", Schema::from(Type::Int64));
        Schema::logical(Type::Struct, "t.Envelope")
            .field("before", row())
            .field("after", row())
            .field("source", source)
            .field("transaction", transaction)
            .field("op", Schema::from(Type::String))
            .field("ts_ms", Schema::from(Type::Int64).optional())
    }

    fn retype(fields: &str) -> Result<Vec<String>, String> {
        let schema = envelope();
        let retyped = paths(fields)?.retype(&schema).map_err(String::from)?;
        Ok(retyped.leaves.iter().map(|leaf| leaf.join(".")).collect())
    }

    #[test]
    fn every_bad_path_is_reported_and_empty_lists_do_nothing() {
        assert!(paths(",").is_ok_and(|stringify| stringify.paths.is_empty()));
        let bad = paths("after..a, ok, before. ").err();
        assert_eq!(bad.as_deref(), Some("StringifyFields cannot use the path after..a, before."));
    }

    #[test]
    fn envelope_fields_whole_structs_and_struct_members_are_retyped_like_java() {
        let leaves = retype("ts_ms, op, source.lsn, transaction, after, before, missing.x");
        let expected = ["before", "after", "source.lsn", "transaction", "ts_ms"];
        assert_eq!(leaves, Ok(expected.map(String::from).to_vec()));
        let leaves = retype("after.g.srid, before.g.srid, after.h.srid, before.h.srid, after.g.no");
        let expected = ["before.g.srid", "before.h.srid", "after.g.srid", "after.h.srid"];
        assert_eq!(leaves, Ok(expected.map(String::from).to_vec()));
        assert_eq!(retype("after.name, before.name, after.name.x"), Ok(Vec::new()));
    }

    #[test]
    fn paths_java_cannot_follow_fail_with_its_messages() {
        assert_eq!(
            retype("after.id.x").err().as_deref(),
            Some(
                "Field path 'after.id' in 'fields' navigates into a non-struct field of type INT32; only struct fields can contain nested targets"
            )
        );
        assert_eq!(
            retype("ts_ms.x").err().as_deref(),
            Some(
                "Field path 'ts_ms' in 'fields' navigates into a non-struct field of type INT64; only struct fields can contain nested targets"
            )
        );
        assert_eq!(
            retype("before.id").err().as_deref(),
            Some(
                "The fields 'before' and 'after' share the schema 't.Value', but 'fields' retypes them differently; configure the same nested paths under both fields"
            )
        );
        assert_eq!(
            retype("before.g.srid, after.g.srid").err().as_deref(),
            Some(
                "The fields 'before.g' and 'before.h' share the schema 'io.debezium.data.geometry.Geometry', but 'fields' retypes them differently; configure the same nested paths under both fields"
            )
        );
        assert_eq!(retype("after, before.id"), Ok(vec!["before.id".into(), "after".into()]));
    }

    #[test]
    fn retyped_schemas_turn_targets_into_text_keeping_optionality() {
        let mut targets = Targets::default();
        targets.insert(&["after", "g", "srid"]);
        targets.insert(&["ts_ms"]);
        targets.insert(&["source"]);
        let schema = targets.schema(envelope());
        let shown = serde_json::to_value(&schema).unwrap_or_default();
        assert_eq!(
            shown["fields"][5],
            json!({"type": "string", "optional": true, "field": "ts_ms"})
        );
        assert_eq!(
            shown["fields"][2],
            json!({"type": "string", "optional": false, "field": "source"})
        );
        assert_eq!(shown["fields"][1]["fields"][2]["fields"][1]["type"], json!("string"));
        assert_eq!(shown["fields"][0]["fields"][2]["fields"][1]["type"], json!("int32"));
    }

    #[test]
    fn values_are_written_as_json_text_of_the_reference_without_the_heap() {
        let value = json!({
            "before": null,
            "after": {"g": {"wkb": "AAE=", "srid": 4326}, "h": null},
            "source": {"lsn": 7, "name": "x"},
            "ts_ms": 5,
            "op": "c"
        });
        let reference = json!({
            "before": null,
            "after": {"g": {"wkb": "AAE=", "srid": 4326}, "h": null},
            "source": {"lsn": 7, "name": "y"},
            "ts_ms": 5,
            "op": "c"
        });
        let mut paths = Targets::default();
        for path in [&["after", "g", "srid"][..], &["after", "h", "srid"], &["source"], &["ts_ms"]]
        {
            paths.insert(path);
        }
        let retype =
            Retype { value: &value, reference: &reference, paths: &paths, form: Form::TEXT };
        let written = serde_json::to_value(&retype).unwrap_or_default();
        let expected = json!({
            "before": null,
            "after": {"g": {"wkb": "AAE=", "srid": "4326"}, "h": null},
            "source": "{\"lsn\":7,\"name\":\"y\"}",
            "ts_ms": "5",
            "op": "c"
        });
        assert_eq!(written, expected);
        let mut out = Vec::with_capacity(4096);
        let heap = measure(|| {
            let _ = serde_json::to_writer(&mut out, &retype);
        });
        assert_eq!(heap.count_total, 0);
    }

    #[test]
    fn whole_structs_keep_the_text_an_earlier_step_made_of_their_fields() {
        let value = json!({"after": {"g": {"wkb": "AAE=", "srid": 4326}}, "source": {"lsn": 7}});
        let mut paths = Targets::default();
        for path in [&["after", "g", "srid"][..], &["source", "lsn"], &["after", "g"], &["source"]]
        {
            paths.insert(path);
        }
        let retype = Retype { value: &value, reference: &value, paths: &paths, form: Form::TEXT };
        let written = serde_json::to_value(&retype).unwrap_or_default();
        let expected = json!({
            "after": {"g": "{\"wkb\":\"AAE=\",\"srid\":\"4326\"}"},
            "source": "{\"lsn\":\"7\"}"
        });
        assert_eq!(written, expected);
    }

    #[test]
    fn a_whole_column_is_text_with_its_retyped_fields_without_the_heap() {
        let value = json!({"wkb": "AAE=", "srid": 4326});
        let mut paths = Targets::default();
        paths.insert(&["after", "g", "srid"]);
        paths.insert(&["after", "g"]);
        let knot = paths.locate(&["after", "g"]).unwrap_or_default();
        assert_eq!(knot.1, 2);
        let whole = Whole { value: &value, paths: &paths, knot, form: Form::TEXT };
        let written = serde_json::to_value(&whole).unwrap_or_default();
        assert_eq!(written, json!("{\"wkb\":\"AAE=\",\"srid\":\"4326\"}"));
        let mut out = Vec::with_capacity(4096);
        let heap = measure(|| {
            let _ = serde_json::to_writer(&mut out, &whole);
        });
        assert_eq!(heap.count_total, 0);
        let mut flat = Targets::default();
        flat.insert(&["g", "srid"]);
        flat.insert(&["g"]);
        assert_eq!(flat.locate(&["before", "g"]).map(|(_, depth)| depth), Some(1));
        assert_eq!(flat.locate(&["before", "h"]), None);
    }
}
