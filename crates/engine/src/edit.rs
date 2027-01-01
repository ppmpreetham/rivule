use std::fmt::{Display, Formatter, Result as Formatted};
use std::io::Write;

use arrayvec::ArrayVec;
use rivule_config::java_trim;
use rivule_core::{
    DOUBLE_VECTOR, Decimals, FLOAT_VECTOR, Fields, Form, GEOMETRY, JSON, JsonOptions, Node,
    Reshape, Row, SPARSE_VECTOR, Scalar, Schema, Source, Spatial, Type, serialize_buffered,
};
use rivule_format::{JavaSink, write_java, write_json};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;

use super::Error;
use super::enforce::{Cut, CutMap};
use super::stringify::{IsNull, Targets};
use super::zone::Shift;

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
const CHAIN: usize = 3;
const EDITED: usize = 1024;
const UNSTRUCTURED: &str =
    "Only Struct objects supported for [source field insertion], found: java.lang.String";
pub const UNLOOKED: &str = "Cannot look up fields on non-struct type";
pub const UNSOURCED: &str = "Field 'source' is not of type STRUCT";
pub const STRINGIFIED: Form =
    Form::Text(JsonOptions { decimals: Decimals::Numeric, replaces_null: false });

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edit {
    Json,
    Decimal,
    Zone(Shift),
    Swap(usize),
    Format(Format),
    Vector,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Wkb,
    Ewkb,
}

#[derive(Debug)]
pub enum Shaping {
    Swap(Box<[i32]>),
    Format(Format),
    Vector,
}

pub type Chain = ArrayVec<Edit, CHAIN>;

#[derive(Debug, Default)]
pub struct Edits {
    sides: [Box<[Chain]>; 2],
    source: Vec<(Box<str>, Chain)>,
    srids: Vec<Box<[i32]>>,
    skipped: Vec<(usize, Box<str>, &'static str)>,
    paths: Targets,
    failure: Option<(Box<str>, bool)>,
    unstructured: [bool; 2],
    looks: bool,
    any: bool,
    step: usize,
    log: Vec<(usize, usize, usize)>,
    texts: Vec<(usize, Box<str>)>,
}

#[derive(Clone, Copy)]
pub struct Edited<'a, R> {
    pub row: R,
    pub edits: &'a Edits,
    pub raw: bool,
    pub side: usize,
    pub cuts: &'a [Cut<'a>],
}

pub struct Sourced<'a, S> {
    pub source: &'a S,
    pub edits: &'a Edits,
    pub form: Form,
}

struct Unsetting<'m, M> {
    map: &'m mut M,
    unset: &'static [&'static str],
    skip: bool,
}

struct ShiftMap<'m, M> {
    map: &'m mut M,
    shifts: &'m [(Box<str>, Chain)],
    chain: Option<&'m Chain>,
}

struct Chained<'m, M> {
    map: &'m mut M,
    chain: &'m Chain,
}

struct Named<'a>(&'a [(Box<str>, Chain)]);

pub struct Position<'a>(pub &'a [&'a str]);

struct EditMap<'m, M, R> {
    map: &'m mut M,
    row: &'m R,
    chains: &'m [Chain],
    srids: &'m [Box<[i32]>],
    form: Form,
    raw: bool,
    at: usize,
    chain: Option<&'m Chain>,
}

struct Text<'a, T: ?Sized>(&'a T, bool);

struct Sink<'f, 'g>(&'f mut Formatter<'g>);

impl JavaSink for Sink<'_, '_> {}

impl Format {
    pub fn parse(text: &str) -> Option<Self> {
        let text = java_trim(text);
        [("wkb", Self::Wkb), ("ewkb", Self::Ewkb)]
            .into_iter()
            .find_map(|(name, format)| text.eq_ignore_ascii_case(name).then_some(format))
    }
}

impl Shaping {
    pub fn targets(&self, schema: &Schema<'_>) -> bool {
        let named = |schema: &Schema<'_>, name| schema.name.as_deref() == Some(name);
        match self {
            Self::Swap(_) => {
                named(schema, GEOMETRY)
                    || schema.r#type == Type::Array
                        && schema.items.as_deref().is_some_and(|items| named(items, GEOMETRY))
            }
            Self::Format(_) => named(schema, GEOMETRY),
            Self::Vector => [DOUBLE_VECTOR, FLOAT_VECTOR, SPARSE_VECTOR]
                .into_iter()
                .any(|name| named(schema, name)),
        }
    }
}

impl Edit {
    pub fn of(schema: &Schema<'_>) -> Self {
        if schema.name.as_deref() == Some(DECIMAL) { Self::Decimal } else { Self::Json }
    }

    const fn form(self) -> Form {
        match self {
            Self::Decimal => Form::Java,
            Self::Json => STRINGIFIED,
            Self::Zone(_) | Self::Swap(_) | Self::Format(_) | Self::Vector => Form::TEXT,
        }
    }

    const fn retypes(self) -> bool {
        matches!(self, Self::Json | Self::Decimal | Self::Vector)
    }

    const fn shapes(self) -> bool {
        matches!(self, Self::Swap(_) | Self::Format(_) | Self::Vector)
    }

    fn spatial(self, srids: &[Box<[i32]>]) -> Option<Spatial<'_>> {
        match self {
            Self::Swap(at) => srids.get(at).map(|srids| Spatial::Swap(srids)),
            Self::Format(Format::Wkb) => Some(Spatial::Wkb),
            Self::Format(Format::Ewkb) => Some(Spatial::Ewkb),
            Self::Json | Self::Decimal | Self::Zone(_) | Self::Vector => None,
        }
    }

    fn schema(self, schema: &Schema<'_>) -> Option<Schema<'static>> {
        if !self.retypes() {
            return None;
        }
        let typed = match self {
            Self::Vector => Schema::logical(Type::String, JSON),
            Self::Json | Self::Decimal | Self::Zone(_) | Self::Swap(_) | Self::Format(_) => {
                Schema::from(Type::String)
            }
        };
        Some(if schema.optional { typed.optional() } else { typed })
    }
}

impl Edits {
    pub fn new(columns: usize) -> Self {
        let side = || (0..columns).map(|_| Chain::new()).collect();
        let (source, srids, skipped) = (Vec::new(), Vec::new(), Vec::new());
        let (paths, failure) = (Targets::default(), None);
        let (step, log, texts) = (0, Vec::new(), Vec::new());
        Self {
            sides: [side(), side()],
            source,
            srids,
            skipped,
            paths,
            failure,
            unstructured: [false; 2],
            looks: false,
            any: false,
            step,
            log,
            texts,
        }
    }

    pub const fn at(&mut self, step: usize) {
        self.step = step;
    }

    pub fn text(&mut self, path: Box<str>) {
        self.texts.push((self.step, path));
    }

    pub fn texted(&self, path: &str, step: usize) -> bool {
        self.texts.iter().any(|(at, text)| *at < step && **text == *path)
    }

    pub fn edited(&self, side: usize, column: usize, step: usize) -> Option<(usize, bool)> {
        let logged = self
            .log
            .iter()
            .filter(|&&(at, logged, of)| at < step && logged == side && of == column);
        let len = logged.count();
        let chain = self.sides.get(side)?.get(column)?.get(..len)?;
        let shaped = chain.iter().all(|edit| matches!(edit, Edit::Swap(_) | Edit::Format(_)));
        (!shaped).then(|| (len, chain.iter().any(|edit| edit.retypes())))
    }

    pub fn column<'e, R: Row>(
        &'e self,
        row: &'e R,
        (side, at, len): (usize, usize, usize),
        form: Form,
    ) -> impl Serialize + 'e {
        let chain =
            self.sides[side.min(1)].get(at).map_or(&[][..], |chain| &chain[..len.min(chain.len())]);
        Column { row, at, chain, srids: &self.srids, form, raw: false }
    }

    pub fn shape(
        &mut self,
        shaping: &Shaping,
        columns: impl Iterator<Item = usize>,
    ) -> Result<(), Error> {
        let mut columns = columns.peekable();
        if columns.peek().is_none() {
            return Ok(());
        }
        let edit = match shaping {
            Shaping::Swap(srids) => {
                self.srids.push(srids.as_ref().into());
                Edit::Swap(self.srids.len() - 1)
            }
            Shaping::Format(format) => Edit::Format(*format),
            Shaping::Vector => Edit::Vector,
        };
        columns.try_for_each(|column| {
            self.push(0, column, edit)?;
            self.push(1, column, edit)
        })
    }

    pub fn push(&mut self, side: usize, at: usize, edit: Edit) -> Result<(), Error> {
        if let Some(chain) = self.sides.get_mut(side).and_then(|chains| chains.get_mut(at)) {
            if edit.shapes() && chain.iter().any(|done| !done.shapes()) {
                return Err(Error::ShapeAfterEdit);
            }
            chain.try_push(edit).map_err(|_| Error::Edits)?;
            self.log.push((self.step, side, at));
            self.any = true;
        }
        Ok(())
    }

    pub fn shift_source(&mut self, field: Box<str>, shift: Shift) -> Result<(), Error> {
        let at = self.source.iter().position(|(name, _)| *name == field);
        let at = at.unwrap_or_else(|| {
            self.source.push((field, Chain::new()));
            self.source.len() - 1
        });
        self.source[at].1.try_push(Edit::Zone(shift)).map_err(|_| Error::Edits)?;
        self.any = true;
        Ok(())
    }

    pub fn skip(&mut self, skipped: impl IntoIterator<Item = (usize, Box<str>, &'static str)>) {
        self.skipped.extend(skipped);
    }

    pub fn warn_skipped(&self, before: bool, after: bool) {
        let present = [before, after, true];
        for (_, field, logical) in self.skipped.iter().filter(|(side, ..)| present[*side]) {
            tracing::warn!(
                "Skipping conversion for unsupported logical type: {logical} for field: {field}"
            );
        }
    }

    pub const fn shifts_source(&self) -> bool {
        !self.source.is_empty()
    }

    pub fn write_source<S: Source, M: SerializeMap>(
        &self,
        source: &S,
        field: &str,
        name: &str,
        map: &mut M,
    ) -> Result<(), M::Error> {
        match self.source.iter().find(|(shifted, _)| **shifted == *field) {
            Some((_, chain)) => source.write_field(field, name, &mut Chained { map, chain }),
            None => source.write_field(field, name, map),
        }
    }

    pub const fn is_empty(&self) -> bool {
        !self.any
    }

    pub const fn paths(&self) -> &Targets {
        &self.paths
    }

    pub fn retype(&mut self, paths: Targets) {
        self.paths = paths;
    }

    pub fn fail(&mut self, failure: Box<str>, flat: bool) {
        self.failure.get_or_insert((failure, flat));
    }

    pub fn failure(&self, flat: bool) -> Option<&str> {
        self.failure.as_ref().filter(|(_, at)| *at == flat).map(|(failure, _)| &**failure)
    }

    pub const fn unstruct(&mut self, after: bool) {
        self.unstructured[after as usize] = true;
    }

    pub const fn look(&mut self) {
        self.looks = true;
    }

    pub const fn unstructured(&self, after: bool) -> bool {
        self.unstructured[after as usize]
    }

    pub const fn unvalued(&self, delete: bool, rewrites: bool) -> Option<&'static str> {
        if delete && !rewrites {
            return None;
        }
        if self.unstructured(!delete) {
            return Some(UNSTRUCTURED);
        }
        if self.looks { Some(UNLOOKED) } else { None }
    }

    pub const fn fails(&self) -> bool {
        self.failure.is_some()
    }

    pub fn value_schema<'a>(&self, value: Schema<'a>) -> Schema<'a> {
        self.paths.schema(value)
    }

    pub fn node<'s>(&self, row: &'s Schema<'s>, at: usize) -> Node<'s> {
        let field = &row.fields.as_deref().unwrap_or_default()[at];
        let chain = self.sides[1].get(at).map_or(&[][..], |chain| chain.as_slice());
        chain.iter().fold(Node::Shared(field.schema.as_ref()), |node, edit| {
            edit.schema(node.as_ref()).map_or(node, Node::Owned)
        })
    }

    pub fn schema<'a>(&self, row: Schema<'a>) -> Schema<'a> {
        if self.is_empty() {
            return row;
        }
        let mut row = row;
        let [before, after] = &self.sides;
        let chains = before.iter().zip(after).map(
            |(before, after)| {
                if after.is_empty() { before } else { after }
            },
        );
        for (field, chain) in row.fields.iter_mut().flatten().zip(chains) {
            for edit in chain {
                if let Some(schema) = edit.schema(field.schema.as_ref()) {
                    field.schema = schema.into();
                }
            }
        }
        row
    }
}

impl<R: Row> Fields for Edited<'_, R> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        if self.cuts.iter().any(|cut| cut.side() == self.side) {
            let (cuts, side) = (self.cuts, self.side);
            let mut cut = CutMap { map, cuts, side, form, at: 0, cut: None };
            return self.emit(form, &mut cut);
        }
        self.emit(form, map)
    }
}

impl<R: Row> Edited<'_, R> {
    fn chain(&self, at: usize) -> &[Edit] {
        let chains = self.edits.sides.get(self.side.min(1));
        chains.and_then(|chains| chains.get(at)).map_or(&[], |chain| chain.as_slice())
    }

    fn emit<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        if self.edits.is_empty() {
            return if self.raw {
                self.row.write_stored(form, map)
            } else {
                self.row.write(form, map)
            };
        }
        let chains = &self.edits.sides[self.side.min(1)];
        let srids = &self.edits.srids;
        let raw = self.raw;
        let mut edited =
            EditMap { map, row: &self.row, chains, srids, form, raw, at: 0, chain: None };
        if self.raw {
            self.row.write_stored(form, &mut edited)
        } else {
            self.row.write(form, &mut edited)
        }
    }
}

impl<M: SerializeMap, R: Row> SerializeMap for EditMap<'_, M, R> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.chain = self.chains.get(self.at).filter(|chain| !chain.is_empty());
        self.at += 1;
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        let Some(chain) = self.chain else { return self.map.serialize_value(value) };
        let (row, at, srids, form, raw) = (self.row, self.at - 1, self.srids, self.form, self.raw);
        self.map.serialize_value(&Column { row, at, chain, srids, form, raw })
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

struct Column<'e, R> {
    row: &'e R,
    at: usize,
    chain: &'e [Edit],
    srids: &'e [Box<[i32]>],
    form: Form,
    raw: bool,
}

impl<R: Row> Column<'_, R> {
    fn unedited<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.raw {
            self.row.stored(self.at, self.form).serialize(serializer)
        } else {
            self.row.value(self.at, self.form).serialize(serializer)
        }
    }

    fn applied<S: Serializer>(
        &self,
        edited: Option<impl Serialize>,
        chain: &[Edit],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match edited {
            None if !self.chain.iter().any(|edit| edit.retypes()) => self.unedited(serializer),
            edited => {
                let form = self.form;
                edited.as_ref().map(|value| Applied { value, chain, form }).serialize(serializer)
            }
        }
    }
}

impl<R: Row> Serialize for Column<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { row, at, srids, form: output, .. } = *self;
        if self.chain.is_empty() {
            return self.unedited(serializer);
        }
        let (shapes, chain) =
            self.chain.split_at(self.chain.iter().take_while(|edit| edit.shapes()).count());
        let form = chain.first().map_or(output, |edit| edit.form());
        if shapes.is_empty() {
            return self.applied(row.stored(at, form), chain, serializer);
        }
        let spatial = shapes.iter().filter_map(|edit| edit.spatial(srids));
        let spatial = spatial.collect::<ArrayVec<_, CHAIN>>();
        let reshape =
            if shapes.contains(&Edit::Vector) { Reshape::Json } else { Reshape::Spatial(&spatial) };
        self.applied(row.reshaped(at, form, reshape), chain, serializer)
    }
}

impl<R: Row> Row for Edited<'_, R> {
    type Key = R::Key;

    fn key(self) -> Option<R::Key> {
        self.row.key()
    }

    fn changes(self, old: Self) -> impl Iterator<Item = (impl Serialize, bool)> {
        self.row.changes(old.row)
    }

    fn value(&self, at: usize, form: Form) -> Option<impl Serialize> {
        let (row, chain, srids) = (&self.row, self.chain(at), &*self.edits.srids);
        let null = chain.is_empty() && row.value(at, form).is_none();
        (!null).then_some(Column { row, at, chain, srids, form, raw: self.raw })
    }

    fn scalar(&self, at: usize) -> Scalar<'_> {
        match self.row.scalar(at) {
            Scalar::Null => Scalar::Null,
            scalar if self.chain(at).is_empty() => scalar,
            _ => Scalar::Other,
        }
    }

    fn reshaped(&self, at: usize, form: Form, reshape: Reshape<'_>) -> Option<impl Serialize> {
        self.row.reshaped(at, form, reshape)
    }
}

struct Applied<'a, T: ?Sized> {
    value: &'a T,
    chain: &'a [Edit],
    form: Form,
}

impl<T: Serialize + ?Sized> Serialize for Applied<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.chain.split_last() {
            None => self.value.serialize(serializer),
            Some((&Edit::Zone(shift), rest)) => {
                let inner = Applied { value: self.value, chain: rest, form: Form::TEXT };
                shift.write(&inner, self.form, serializer)
            }
            Some((&edit, rest)) => {
                let inner = Applied { value: self.value, chain: rest, form: Form::TEXT };
                write_text(&inner, edit == Edit::Json, self.form, serializer)
            }
        }
    }
}

pub struct Texted<'a, T: ?Sized>(pub &'a T, pub Form);

impl<T: Serialize + ?Sized> Serialize for Texted<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0.serialize(IsNull).unwrap_or(false) {
            return serializer.serialize_none();
        }
        write_text(self.0, true, self.1, serializer)
    }
}

pub fn write_text<T: Serialize + ?Sized, S: Serializer>(
    value: &T,
    json: bool,
    form: Form,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let text = Text(value, json);
    match form {
        Form::Text(_) => serializer.collect_str(&text),
        Form::Binary | Form::Proto | Form::Java | Form::String => {
            serialize_buffered::<EDITED, S>(&text, serializer)
        }
    }
}

impl<T: Serialize + ?Sized> Display for Text<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let mut sink = Sink(f);
        let written =
            if self.1 { write_json(&self.0, &mut sink) } else { write_java(&self.0, &mut sink) };
        written.map_err(|_| std::fmt::Error)
    }
}

impl Write for Sink<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let text = str::from_utf8(bytes).map_err(std::io::Error::other)?;
        self.0.write_str(text).map_err(std::io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<S: Source> Serialize for Sourced<'_, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let nulls = self.form == Form::String || self.form.keeps_null();
        let unset = if nulls { self.source.unset() } else { &[] };
        if self.edits.source.is_empty() && unset.is_empty() {
            return self.source.serialize(serializer);
        }
        let mut map = serializer.serialize_map(None)?;
        let mut unsetting = Unsetting { map: &mut map, unset, skip: false };
        let mut shifted = ShiftMap { map: &mut unsetting, shifts: &self.edits.source, chain: None };
        self.source.write_all(&mut shifted)?;
        map.end()
    }
}

impl<M: SerializeMap> SerializeMap for Unsetting<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.skip =
            !self.unset.is_empty() && key.serialize(Position(self.unset)).ok().flatten().is_some();
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        if self.skip {
            return self.map.serialize_value(&None::<()>);
        }
        self.map.serialize_value(value)
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

impl<M: SerializeMap> SerializeMap for ShiftMap<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.chain = key.serialize(Named(self.shifts)).ok().flatten();
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        match self.chain {
            Some(chain) => self.map.serialize_value(&Applied { value, chain, form: Form::TEXT }),
            None => self.map.serialize_value(value),
        }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

impl<M: SerializeMap> SerializeMap for Chained<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        self.map.serialize_value(&Applied { value, chain: self.chain, form: Form::TEXT })
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

impl<'a> Serializer for Named<'a> {
    type Ok = Option<&'a Chain>;
    type Error = Unnamed;

    serializer_unsupported! {
        err = (Unnamed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_str(self, name: &str) -> Result<Option<&'a Chain>, Unnamed> {
        Ok(self.0.iter().find(|(field, _)| **field == *name).map(|(_, chain)| chain))
    }
}

impl Serializer for Position<'_> {
    type Ok = Option<usize>;
    type Error = Unnamed;

    serializer_unsupported! {
        err = (Unnamed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_str(self, name: &str) -> Result<Option<usize>, Unnamed> {
        Ok(self.0.iter().position(|known| *known == name))
    }
}

#[derive(Debug)]
pub struct Unnamed;

impl Display for Unnamed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("not a field name")
    }
}

impl std::error::Error for Unnamed {}

impl serde::ser::Error for Unnamed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Fields, Form, JsonOptions, Reshape, Row, Scalar};
    use serde::Serialize;
    use serde::ser::SerializeMap;
    use serde_json::{Value, json};

    use allocation_counter::measure;
    use serde::Serializer;
    use serde_serializer_quick_unsupported::serializer_unsupported;

    use super::{Edit, Edited, Edits, Unnamed};
    use crate::zone::{Shift, Unit, Zone};

    #[derive(Clone, Copy, PartialEq)]
    struct Unset(bool);

    impl Fields for Unset {
        fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("c", &self.value(0, form))
        }
    }

    impl Row for Unset {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl Serialize, bool)> {
            [("c", false)].into_iter()
        }

        fn value(&self, _: usize, form: Form) -> Option<impl Serialize> {
            (!form.keeps_null()).then_some("2020-01-01T00:00:00Z")
        }

        fn stored(&self, _: usize, _: Form) -> Option<impl Serialize> {
            self.0.then_some("2020-01-01T00:00:00Z")
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Null
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl Serialize> {
            None::<()>
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Numbers;

    impl Fields for Numbers {
        fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("c", &self.value(0, form))
        }
    }

    impl Row for Numbers {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl Serialize, bool)> {
            [("c", false)].into_iter()
        }

        fn value(&self, _: usize, form: Form) -> Option<impl Serialize> {
            Some((form.is_numeric(), form.keeps_null()))
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Other
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl Serialize> {
            None::<()>
        }
    }

    struct Whole<'a, R>(Edited<'a, R>, Form);

    impl<R: Row> Serialize for Whole<'_, R> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(None)?;
            self.0.write(self.1, &mut map)?;
            map.end()
        }
    }

    fn edited<R: Row>(row: R, edit: Edit, form: Form) -> Option<Value> {
        let mut edits = Edits::new(1);
        edits.push(1, 0, edit).ok()?;
        let raw = form == Form::String;
        let edited = Edited { row, edits: &edits, raw, side: 1, cuts: &[] };
        let column = serde_json::to_value(edited.value(0, form)).ok()?;
        let whole = serde_json::to_value(Whole(edited, form)).ok()?;
        (whole.get("c") == Some(&column)).then_some(column)
    }

    #[test]
    fn a_shifted_null_column_keeps_its_default_while_stringified_nulls_stay_null() {
        let zone = Zone::Named(chrono_tz::Europe::Berlin);
        let shift = Edit::Zone(Shift { zone, unit: Unit::Zoned });
        assert_eq!(edited(Unset(false), shift, Form::TEXT), Some(json!("2020-01-01T00:00:00Z")));
        assert_eq!(edited(Unset(false), Edit::Json, Form::TEXT), Some(Value::Null));
        let raw = JsonOptions { replaces_null: false, ..JsonOptions::KAFKA };
        assert_eq!(edited(Unset(false), shift, Form::Text(raw)), Some(Value::Null));
        assert_eq!(edited(Unset(false), shift, Form::String), Some(Value::Null));
        assert_eq!(
            edited(Unset(true), shift, Form::TEXT),
            Some(json!("2020-01-01T01:00:00+01:00"))
        );
    }

    struct Strings;

    impl Serializer for Strings {
        type Ok = ();
        type Error = Unnamed;

        serializer_unsupported! {
            err = (Unnamed);
            bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none unit unit_struct
            unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
            struct struct_variant i128 u128
        }

        fn serialize_str(self, _: &str) -> Result<(), Unnamed> {
            Ok(())
        }

        fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Unnamed> {
            value.serialize(self)
        }
    }

    #[test]
    fn edited_text_is_written_without_the_heap_by_serializers_that_only_take_str() {
        let zone = Zone::Named(chrono_tz::Europe::Berlin);
        let shift = Edit::Zone(Shift { zone, unit: Unit::Zoned });
        let cases = [(Edit::Json, Unset(true)), (shift, Unset(true))];
        for (edit, row) in cases {
            let mut edits = Edits::new(1);
            assert!(edits.push(1, 0, edit).is_ok());
            let edited = Edited { row, edits: &edits, raw: false, side: 1, cuts: &[] };
            let mut written = None;
            let heap = measure(|| {
                written =
                    edited.value(0, Form::Binary).map(|value| value.serialize(Strings).is_ok());
            });
            assert_eq!((written, heap.count_total), (Some(true), 0));
        }
    }

    #[test]
    fn stringified_values_are_read_with_numeric_decimals_and_nulls_kept() {
        assert_eq!(edited(Numbers, Edit::Json, Form::TEXT), Some(json!("[true,true]")));
    }
}
