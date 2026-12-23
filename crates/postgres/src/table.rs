use std::hash::{Hash, Hasher};
use std::iter::repeat;

use postgres_protocol::escape::escape_identifier;
use rivule_core::{Fields, Form, Reshape, Row as Record, Scalar, Schema};
use rivule_engine::Channel;
use serde::ser::SerializeMap;
use serde_json::value::to_raw_value;

use super::catalog::qualified;
use super::config::Config;
use super::error::Error;
use super::kind::Kind;
use super::literal::default_text;
use super::mapping::{Mapped, Mapping, Shaping};
use super::pgoutput::{Datum, Tuple};
use super::value::{Setup, Value};

pub struct Table {
    pub id: Box<str>,
    pub dot: usize,
    pub columns: Box<[Column]>,
    pub keys: Box<[usize]>,
    pub signals: bool,
    pub channel: Channel,
}

impl Table {
    pub fn names(&self) -> (&str, &str) {
        (&self.id[..self.dot], &self.id[self.dot + 1..])
    }

    pub fn qualified(&self) -> String {
        let (schema, name) = self.names();
        qualified(schema, name)
    }

    pub fn select(&self) -> String {
        let columns = self.columns.iter().map(|column| escape_identifier(&column.name));
        let columns = columns.reduce(|list, column| list + ", " + &column).unwrap_or_default();
        format!("SELECT {columns} FROM {}", self.qualified())
    }
}

impl Column {
    #[must_use]
    pub fn label(&self) -> &str {
        self.label.as_deref().unwrap_or(&self.name)
    }

    pub fn is_optional(&self) -> bool {
        self.field.as_ref().is_none_or(|field| field.optional)
    }

    fn stored<'a>(&'a self, field: &'a Field, datum: Datum<'a>, setup: Setup<'a>) -> Mapped<'a> {
        let value = field.stored(datum, setup);
        match &self.mapping {
            Some(mapping) => mapping.apply(value, setup.config),
            None => Mapped::Plain(value),
        }
    }

    fn value<'a>(&'a self, field: &'a Field, datum: Datum<'a>, setup: Setup<'a>) -> Mapped<'a> {
        match self.mapping.as_ref().map(|_| self.stored(field, datum, setup)) {
            Some(Mapped::Plain(Value::Null)) | None => Mapped::Plain(field.value(datum, setup)),
            Some(mapped) => mapped,
        }
    }

    fn changed<'a>(
        &'a self,
        field: &'a Field,
        [new, old]: [Datum<'a>; 2],
        setup: Setup<'a>,
    ) -> bool {
        let text = |datum| match self.value(field, datum, setup) {
            Mapped::Plain(Value::Text(text)) => Some(text),
            _ => None,
        };
        match &self.mapping {
            Some(Mapping::Mask(_)) => false,
            Some(Mapping::Truncate(_)) => match (text(new), text(old)) {
                (Some(new), Some(old)) => new != old,
                _ => new != old,
            },
            Some(Mapping::Hash(_)) | None => new != old,
        }
    }
}

#[derive(Debug)]
pub struct Column {
    pub name: Box<str>,
    pub label: Option<Box<str>>,
    pub visible: bool,
    pub field: Option<Field>,
    pub mapping: Option<Mapping>,
}

#[derive(Debug)]
pub struct Field {
    kind: Kind,
    array: bool,
    optional: bool,
    default: Option<Box<str>>,
}

impl Field {
    pub fn new(
        (kind, array): (Kind, bool),
        optional: bool,
        default: Option<&str>,
        config: &Config,
    ) -> Self {
        let setup = Setup { config, form: Form::Text };
        let default = default
            .and_then(|expression| default_text(kind, array, expression))
            .filter(|text| Value::declared(kind, array, text, setup).is_some())
            .map(Into::into);
        Self { kind, array, optional, default }
    }

    pub fn schema(&self, allowed: Option<&str>, config: &Config) -> Result<Schema<'static>, Error> {
        let schema = self.kind.schema(allowed, config);
        let schema = match self.array {
            true if self.kind.optional_items() => Schema::array(schema.optional()),
            true => Schema::array(schema),
            false => schema,
        };
        let default = self
            .default
            .as_ref()
            .map(|_| to_raw_value(&self.absent(Setup { config, form: Form::Text })));
        let optional = schema.optional || self.optional;
        Ok(Schema { optional, default: default.transpose()?, ..schema })
    }

    fn absent<'a>(&'a self, setup: Setup<'a>) -> Value<'a> {
        let (kind, text) = match &self.default {
            Some(text) => (self.kind, &**text),
            None if self.optional => return Value::Null,
            None if self.array => (self.kind, "{}"),
            None => self.kind.zero(),
        };
        Value::declared(kind, self.array, text, setup).unwrap_or(Value::Null)
    }

    fn stored<'a>(&'a self, datum: Datum<'a>, setup: Setup<'a>) -> Value<'a> {
        match datum {
            Datum::Null if self.optional => Value::Null,
            Datum::Text(_) if self.optional && self.kind == Kind::Unstreamed => Value::Null,
            datum => self.value(datum, setup),
        }
    }

    fn value<'a>(&'a self, datum: Datum<'a>, setup: Setup<'a>) -> Value<'a> {
        match datum {
            Datum::Null => self.absent(setup),
            Datum::Text(_) if self.kind == Kind::Unstreamed => self.absent(setup),
            Datum::Unchanged => Value::unchanged(self.kind, self.array, setup),
            Datum::Text(text) => {
                Value::new(self.kind, self.array, text, setup).unwrap_or_else(|| {
                    tracing::warn!(kind = ?self.kind, "cannot convert a value");
                    let nullable = !self.array && self.kind.schema(None, setup.config).optional;
                    if self.optional || nullable { Value::Null } else { self.absent(setup) }
                })
            }
        }
    }
}

#[derive(Clone, Copy)]
pub struct Row<'a> {
    pub table: &'a Table,
    pub config: &'a Config,
    pub tuple: Tuple<'a>,
    pub old: Option<Tuple<'a>>,
}

impl<'a> Row<'a> {
    fn data(self) -> impl Iterator<Item = Datum<'a>> {
        let mut old = self.old.map(Tuple::data);
        let data = self.tuple.data().chain(repeat(Datum::Null));
        data.map(move |datum| match (datum, old.as_mut().and_then(Iterator::next)) {
            (Datum::Unchanged, Some(text @ Datum::Text(_))) => text,
            _ => datum,
        })
    }

    fn columns(self) -> impl Iterator<Item = (&'a Column, &'a Field, Datum<'a>)> {
        let columns = self.table.columns.iter().zip(self.data());
        columns.filter_map(|(column, datum)| Some((column, column.field.as_ref()?, datum)))
    }

    fn shown(self) -> impl Iterator<Item = (&'a Column, &'a Field, Datum<'a>)> {
        self.columns().filter(|(column, ..)| column.visible)
    }

    fn at(self, at: usize, form: Form) -> Mapped<'a> {
        let setup = Setup { config: self.config, form };
        let shown = self.shown().nth(at);
        shown.map_or(Mapped::Plain(Value::Null), |(column, field, datum)| {
            column.value(field, datum, setup)
        })
    }
}

impl Fields for Row<'_> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let setup = Setup { config: self.config, form };
        self.shown().try_for_each(|(column, field, datum)| {
            map.serialize_entry(column.label(), &column.value(field, datum, setup))
        })
    }
}

impl<'a> Record for Row<'a> {
    type Key = Key<'a>;

    fn key(self) -> Option<Key<'a>> {
        (!self.table.keys.is_empty()).then_some(Key(self))
    }

    fn changes(self, old: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
        let setup = Setup { config: self.config, form: Form::Text };
        self.columns().zip(old.columns()).filter(|((column, ..), _)| column.visible).map(
            move |((column, field, new), (_, _, old))| {
                (column.label(), column.changed(field, [new, old], setup))
            },
        )
    }

    fn stored(&self, at: usize, form: Form) -> Option<impl serde::Serialize> {
        let (column, field, datum) = self.shown().nth(at)?;
        let setup = Setup { config: self.config, form };
        Some(column.stored(field, datum, setup)).filter(|value| !is_null(value))
    }

    fn write_stored<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let setup = Setup { config: self.config, form };
        self.shown().try_for_each(|(column, field, datum)| {
            map.serialize_entry(column.label(), &column.stored(field, datum, setup))
        })
    }

    fn value(&self, at: usize, form: Form) -> Option<impl serde::Serialize> {
        Some(self.at(at, form)).filter(|value| !is_null(value))
    }

    fn scalar(&self, at: usize) -> Scalar<'_> {
        match self.at(at, Form::Text) {
            Mapped::Plain(Value::Null) => Scalar::Null,
            Mapped::Plain(Value::Int(value)) => Scalar::Int(value),
            Mapped::Plain(Value::Text(text)) => Scalar::Text(text),
            _ => Scalar::Other,
        }
    }

    fn reshaped(
        &self,
        at: usize,
        form: Form,
        reshape: Reshape<'_>,
    ) -> Option<impl serde::Serialize> {
        let (column, field, datum) = self.shown().nth(at)?;
        let mapped = column.stored(field, datum, Setup { config: self.config, form });
        Some(Shaping { mapped, reshape }).filter(|shaping| !is_null(&shaping.mapped))
    }
}

const fn is_null(value: &Mapped<'_>) -> bool {
    matches!(value, Mapped::Plain(Value::Null))
}

#[derive(Clone, Copy)]
pub struct Key<'a>(Row<'a>);

impl<'a> Key<'a> {
    fn data(self) -> impl Iterator<Item = (&'a Column, Datum<'a>)> {
        let row = self.0;
        let keys = row.table.keys.iter();
        keys.filter_map(move |&at| Some((row.table.columns.get(at)?, row.data().nth(at)?)))
    }
}

impl Fields for Key<'_> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let setup = Setup { config: self.0.config, form };
        self.data().try_for_each(|(column, datum)| {
            let Some(field) = &column.field else { return Ok(()) };
            map.serialize_entry(column.label(), &field.value(datum, setup))
        })
    }
}

impl Hash for Key<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.data().for_each(|(_, datum)| datum.hash(state));
    }
}

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.data().map(|(_, datum)| datum).eq(other.data().map(|(_, datum)| datum))
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Form, Reshape, Row as Record, Scalar, Spatial as Step, Type};
    use rivule_engine::Channel;
    use serde_json::{Value as Json, json, to_value};

    use super::super::config::sample;
    use super::super::kind::{Kind, Spatial, Vector, Width};
    use super::super::pgoutput::{Datum, Frame, Message};
    use super::super::value::Setup;
    use super::{Column, Field, Row, Table};

    fn column(name: &str, field: Field) -> Column {
        Column { name: name.into(), label: None, visible: true, field: Some(field), mapping: None }
    }

    fn table(columns: Box<[Column]>) -> Table {
        let channel = Channel {
            shape: 0,
            table: None,
            database: None,
            slot: 0,
            topic: "t".into(),
            key: None,
            row: Type::Struct.into(),
            key_header: None,
            chunk: None,
        };
        Table { id: "s.t".into(), dot: 1, columns, keys: Box::new([]), signals: false, channel }
    }

    #[test]
    fn reshaped_columns_rewrite_geometries_and_vectors() {
        let config = sample("");
        let field = |kind, array| Field::new((kind, array), true, None, &config);
        let geometry = Kind::Spatial(Spatial::Geometry);
        let columns = [
            column("g", field(geometry, false)),
            column("a", field(geometry, true)),
            column("d", field(Kind::Vector(Vector::Double), false)),
            column("s", field(Kind::Vector(Vector::Sparse), false)),
        ];
        let table = table(columns.into());
        let point = "0101000020E6100000000000000000F03F0000000000000040";
        let values = [point, &format!("{{{point}:NULL}}"), "[1,2.5]", "{3:0.5,1:2}/5"];
        let mut bytes = [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], b"I\0\0\0\x09N\0\x04"].concat();
        for value in values {
            bytes.push(b't');
            bytes.extend((value.len() as u32).to_be_bytes());
            bytes.extend(value.bytes());
        }
        let Ok(Frame::Wal { message: Message::Insert { new, .. }, .. }) =
            Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        let row = Row { table: &table, config: &config, tuple: new, old: None };
        let shaped = |at, reshape| {
            row.reshaped(at, Form::Text, reshape).and_then(|value| to_value(value).ok())
        };
        let swap = [Step::Swap(&[4326]), Step::Wkb];
        let stripped =
            json!({"wkb": "AQEAAAAAAAAAAAAAQAAAAAAAAPA/", "srid": 4326, "extensions": null});
        assert_eq!(shaped(0, Reshape::Spatial(&swap)), Some(stripped));
        let swapped = json!({"wkb": "AQEAACDmEAAAAAAAAAAAAEAAAAAAAADwPw==", "srid": 4326, "extensions": null});
        let swap = [Step::Swap(&[4326])];
        assert_eq!(shaped(1, Reshape::Spatial(&swap)), Some(json!([swapped, null])));
        let dense = Json::from(r#"{ "values": [1.0, 2.5] }"#);
        assert_eq!(shaped(2, Reshape::Json), Some(dense));
        let sparse = Json::from(r#"{ "dimensions": 5, "vector": { "1": 2.0, "3": 0.5 } }"#);
        assert_eq!(shaped(3, Reshape::Json), Some(sparse));
    }

    #[test]
    fn unconvertible_values_of_optional_schemas_are_null_like_java() {
        let config = sample("");
        let setup = Setup { config: &config, form: Form::Text };
        let required = |kind| Field::new((kind, false), false, None, &config);
        let converted = |field: &Field| to_value(field.value(Datum::Text("zz"), setup)).ok();
        assert_eq!(converted(&required(Kind::Spatial(Spatial::Geometry))), Some(Json::Null));
        assert_eq!(converted(&required(Kind::Int(Width::Int))), Some(json!(0)));
    }

    #[test]
    fn columns_missing_from_the_tuple_are_read_as_null() {
        let config = sample("");
        let column = |name: &str, optional| {
            column(name, Field::new((Kind::Int(Width::Int), false), optional, None, &config))
        };
        let columns = [column("a", false), column("b", false), column("c", true)];
        let table = table(columns.into());
        let bytes = [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], b"I\0\0\0\x09N\0\x01t\0\0\0\x015"];
        let bytes = bytes.concat();
        let Ok(Frame::Wal { message: Message::Insert { new, .. }, .. }) =
            Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        let row = Row { table: &table, config: &config, tuple: new, old: None };
        let scalars = [0, 1, 2].map(|at| row.scalar(at));
        assert_eq!(scalars, [Scalar::Int(5), Scalar::Int(0), Scalar::Null]);
    }
}
