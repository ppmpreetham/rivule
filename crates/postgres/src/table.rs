use std::hash::{Hash, Hasher};
use std::iter::repeat;

use postgres_protocol::escape::escape_identifier;
use rivule_core::{Change, Fields, Form, Reshape, Row as Record, Scalar, Schema, same_name};
use rivule_engine::Channel;
use serde::ser::SerializeMap;
use serde_json::value::to_raw_value;

use super::array::Array;
use super::catalog::qualified;
use super::config::{Config, Converting};
use super::error::Error;
use super::kind::{Clock, Kind, Unit};
use super::literal::default_text;
use super::mapping::{Mapped, Mapping, Shaping};
use super::pgoutput::{Datum, Tuple};
use super::value::{Failed, Fault, Setup, Site, Value};

const NANOS: Kind = Kind::Timestamp(Clock::Epoch(Unit::Nanos));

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

    pub fn no_column(&self, name: &str, found: &[&str]) -> Error {
        Error::NoColumn(name.into(), found.join(", ").into(), (&*self.id).into())
    }

    pub fn pick<'n>(&self, names: &[&'n str]) -> Result<Box<[Option<usize>]>, &'n str> {
        let mut picks = vec![None; self.columns.len()];
        for (at, name) in names.iter().enumerate() {
            let mut columns = self.columns.iter();
            let owner = columns.rposition(|column| same_name(&column.name, name)).ok_or(*name)?;
            picks[owner] = Some(at);
        }
        Ok(picks.into())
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

    pub fn shape(&self) -> Option<(Kind, bool, &str)> {
        self.field.as_ref().map(|field| (field.kind, field.array, &*field.type_name))
    }

    fn site<'a>(&'a self, table: &'a str, setup: Setup<'a>) -> Site<'a> {
        Site { table, column: &self.name, setup }
    }

    fn stored<'a>(&'a self, field: &'a Field, datum: Datum<'a>, site: Site<'a>) -> Mapped<'a> {
        let value = field.stored(datum, site);
        match &self.mapping {
            Some(mapping) => mapping.apply(value, site.setup.config),
            None => Mapped::Plain(value),
        }
    }

    fn value<'a>(&'a self, field: &'a Field, datum: Datum<'a>, site: Site<'a>) -> Mapped<'a> {
        match self.mapping.as_ref().map(|_| self.stored(field, datum, site)) {
            Some(Mapped::Plain(Value::Null)) | None => Mapped::Plain(field.value(datum, site)),
            Some(mapped) => mapped,
        }
    }

    fn changed<'a>(&'a self, field: &'a Field, [new, old]: [Datum<'a>; 2], site: Site<'a>) -> bool {
        let text = |datum| match self.value(field, datum, site) {
            Mapped::Plain(Value::Text(text)) => Some(text),
            _ => None,
        };
        let hashed = |datum| match self.value(field, datum, site) {
            Mapped::Hashed(text, hash) => hash.hex(text).ok(),
            _ => None,
        };
        match &self.mapping {
            Some(Mapping::Mask(_)) => false,
            Some(Mapping::Truncate(_)) => match (text(new), text(old)) {
                (Some(new), Some(old)) => new != old,
                _ => new != old,
            },
            Some(Mapping::Hash(_)) => match (hashed(new), hashed(old)) {
                (Some(new), Some(old)) => new != old,
                _ => new != old,
            },
            None => new != old,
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
    type_name: Box<str>,
}

impl Field {
    pub fn new(
        (kind, array): (Kind, bool),
        (optional, default): (bool, Option<&str>),
        type_name: &str,
        config: &Config,
    ) -> Self {
        let setup = Setup { config, form: Form::TEXT };
        let default = default
            .filter(|_| array || !kind.is_struct(config.decimal))
            .and_then(|expression| default_text(kind, array, type_name, expression))
            .filter(|text| Value::declared(kind, array, text, setup).is_some())
            .map(Into::into);
        Self { kind, array, optional, default, type_name: type_name.into() }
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
            .map(|_| to_raw_value(&self.absent(Setup { config, form: Form::TEXT })));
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

    pub fn type_name(&self) -> &str {
        &self.type_name
    }

    fn lenient(&self, config: &Config) -> bool {
        self.optional || !self.array && self.kind.schema(None, config).optional
    }

    fn unset(&self, datum: Datum<'_>) -> bool {
        match datum {
            Datum::Null => self.optional,
            Datum::Text(_) => self.optional && self.kind == Kind::Unstreamed,
            Datum::Unchanged => false,
        }
    }

    fn stored<'a>(&'a self, datum: Datum<'a>, site: Site<'a>) -> Value<'a> {
        if self.unset(datum) { Value::Null } else { self.value(datum, site) }
    }

    fn convert<'a>(&'a self, datum: Datum<'a>, setup: Setup<'a>) -> Result<Value<'a>, Fault> {
        match datum {
            Datum::Null if self.kind == NANOS && !self.array && !self.optional => {
                Err(Fault::Missing)
            }
            Datum::Null => Ok(self.absent(setup)),
            Datum::Text(_) if self.kind == Kind::Unstreamed => Ok(self.absent(setup)),
            Datum::Unchanged => Value::unchanged(self.kind, self.array, setup),
            Datum::Text(text) => Value::new(self.kind, self.array, text, setup)
                .ok_or_else(|| Fault::of(self.kind, self.array, text)),
        }
    }

    fn settle(&self, fault: Fault, config: &Config, key: bool) -> Settled {
        match fault {
            Fault::Interval => Settled::Stop(Fault::Interval),
            _ if key => Settled::Stop(Fault::Convert),
            Fault::Unexpected | Fault::Binary if self.lenient(config) => Settled::Null,
            _ if config.converting == Converting::Fail => Settled::Stop(Fault::Convert),
            _ if self.lenient(config) => Settled::Null,
            _ if self.default.is_some() => Settled::Default,
            _ => Settled::Stop(Fault::Required),
        }
    }

    fn value<'a>(&'a self, datum: Datum<'a>, site: Site<'a>) -> Value<'a> {
        if site.setup.form.keeps_null() && self.unset(datum) {
            return Value::Null;
        }
        self.convert(datum, site.setup).unwrap_or_else(|fault| {
            match self.settle(fault, site.setup.config, false) {
                Settled::Null => Value::Null,
                Settled::Default if site.setup.form == Form::String => Value::Null,
                Settled::Default if site.setup.form.keeps_null() => {
                    Value::Failed(Failed { field: self, site, fault: Fault::NoDefault })
                }
                Settled::Default => self.absent(site.setup),
                Settled::Stop(fault) => Value::Failed(Failed { field: self, site, fault }),
            }
        })
    }

    fn check<'a>(&'a self, datum: Datum<'a>, site: Site<'a>, key: bool) -> Result<(), Failed<'a>> {
        let failed = |fault| Failed { field: self, site, fault };
        if matches!(datum, Datum::Text(_)) && !self.array && !self.kind.fallible() {
            return Ok(());
        }
        let fault = match (self.convert(datum, site.setup), datum) {
            (Err(fault), Datum::Text(text)) => {
                Array::unparsed(self.kind, self.array, text);
                fault
            }
            (Err(fault), _) => fault,
            (Ok(_), Datum::Text(text))
                if Array::unexpected(self.kind, self.array, text, site.setup) =>
            {
                tracing::warn!("{}", failed(Fault::Unexpected));
                return Ok(());
            }
            (Ok(_), _) => return Ok(()),
        };
        let config = site.setup.config;
        let missing = matches!(fault, Fault::Missing);
        if missing && key {
            let Site { table, column, .. } = site;
            let name = self.type_name();
            tracing::error!(
                "Failed to properly convert key value for '{table}.{column}' of type {name}"
            );
        }
        let key = key && !missing;
        let settled = self.settle(fault, config, key);
        match (fault, &settled) {
            (Fault::Unexpected | Fault::Binary, Settled::Null) => {
                tracing::warn!("{}", failed(fault));
            }
            (Fault::Interval, _) => {}
            _ if key => {}
            _ => match config.converting {
                Converting::Fail => tracing::error!("{}", failed(Fault::Convert)),
                Converting::Warn => tracing::warn!("{}", failed(Fault::Convert)),
                Converting::Skip => tracing::debug!("{}", failed(Fault::Convert)),
            },
        }
        match settled {
            Settled::Stop(fault) => Err(failed(fault)),
            Settled::Null | Settled::Default => Ok(()),
        }
    }
}

enum Settled {
    Null,
    Default,
    Stop(Fault),
}

pub fn check(change: &Change<Row<'_>>) -> Result<(), Error> {
    let rows = match *change {
        Change::Read(row) | Change::Create(row) | Change::Delete(row) => [None, Some(row)],
        Change::Update(old, new) => [old, Some(new)],
        Change::Truncate => [None, None],
    };
    let tuples = rows.into_iter().flatten().flat_map(|row| [row.old, Some(row.tuple)]);
    let length = rows.into_iter().flatten().next().map_or(0, |row| row.table.columns.len());
    if tuples.flatten().any(|tuple| tuple.width() > length) {
        return Err(Error::Bounds(length));
    }
    let checked = match *change {
        Change::Read(row) | Change::Create(row) | Change::Delete(row) => row.check(true),
        Change::Update(old, new) => {
            old.map_or(Ok(()), |old| old.check(false)).and_then(|()| new.check(true))
        }
        Change::Truncate => Ok(()),
    };
    checked.map_err(|failed| Error::Converting(failed.to_string().into()))
}

pub fn unchanged(table: &Table, config: &Config, old: Tuple<'_>, new: Tuple<'_>) -> bool {
    let after = Row { table, config, tuple: new, old: Some(old) };
    let before = Row { table, config, tuple: old, old: None };
    !after.changes(before).any(|(_, changed)| changed)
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

    fn check(self, keyed: bool) -> Result<(), Failed<'a>> {
        let setup = self.setup(Form::TEXT);
        let mut columns = self.table.columns.iter().zip(self.data()).enumerate();
        columns.try_for_each(|(at, (column, datum))| {
            let Some(field) = &column.field else { return Ok(()) };
            let key = keyed && self.table.keys.contains(&at);
            if !key && !column.visible {
                return Ok(());
            }
            field.check(datum, column.site(&self.table.id, setup), key)
        })
    }

    const fn setup(self, form: Form) -> Setup<'a> {
        Setup { config: self.config, form }
    }

    fn at(self, at: usize, form: Form) -> Mapped<'a> {
        let shown = self.shown().nth(at);
        shown.map_or(Mapped::Plain(Value::Null), |(column, field, datum)| {
            column.value(field, datum, column.site(&self.table.id, self.setup(form)))
        })
    }
}

impl Fields for Row<'_> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let setup = self.setup(form);
        self.shown().try_for_each(|(column, field, datum)| {
            let site = column.site(&self.table.id, setup);
            map.serialize_entry(column.label(), &column.value(field, datum, site))
        })
    }
}

impl<'a> Record for Row<'a> {
    type Key = Key<'a>;

    fn key(self) -> Option<Key<'a>> {
        (!self.table.keys.is_empty()).then_some(Key(self))
    }

    fn changes(self, old: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
        let setup = self.setup(Form::TEXT);
        let table = &self.table.id;
        self.columns().zip(old.columns()).filter(|((column, ..), _)| column.visible).map(
            move |((column, field, new), (_, _, old))| {
                (column.label(), column.changed(field, [new, old], column.site(table, setup)))
            },
        )
    }

    fn stored(&self, at: usize, form: Form) -> Option<impl serde::Serialize> {
        let (column, field, datum) = self.shown().nth(at)?;
        let site = column.site(&self.table.id, self.setup(form));
        Some(column.stored(field, datum, site)).filter(|value| !is_null(value))
    }

    fn write_stored<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let setup = self.setup(form);
        self.shown().try_for_each(|(column, field, datum)| {
            let site = column.site(&self.table.id, setup);
            map.serialize_entry(column.label(), &column.stored(field, datum, site))
        })
    }

    fn value(&self, at: usize, form: Form) -> Option<impl serde::Serialize> {
        Some(self.at(at, form)).filter(|value| !is_null(value))
    }

    fn scalar(&self, at: usize) -> Scalar<'_> {
        match self.at(at, Form::TEXT) {
            Mapped::Plain(Value::Null) => Scalar::Null,
            Mapped::Plain(Value::Int(value)) => Scalar::Int(value),
            Mapped::Plain(Value::Text(text)) => Scalar::Text(text),
            Mapped::Hashed(text, hash) => hash.hex(text).map_or(Scalar::Other, Scalar::Hashed),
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
        let mapped = column.stored(field, datum, column.site(&self.table.id, self.setup(form)));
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
        let setup = self.0.setup(form);
        self.data().try_for_each(|(column, datum)| {
            let Some(field) = &column.field else { return Ok(()) };
            let site = column.site(&self.0.table.id, setup);
            map.serialize_entry(column.label(), &field.value(datum, site))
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
    use rivule_core::{
        Change, Form, JsonOptions, Reshape, Row as Record, Scalar, Spatial as Step, Structure, Type,
    };
    use rivule_engine::Channel;
    use serde_json::{Value as Json, json, to_value};

    use super::super::config::{Action, Hashing, sample};
    use super::super::kind::{Calendar, Clock, Kind, Spatial, Text, Unit, Vector, Width};
    use super::super::mapping::Mapping;
    use super::super::pgoutput::{Datum, Frame, Message};
    use super::super::value::{Failed, Setup, Site, Value};
    use super::{Column, Field, Row, Table, check, unchanged};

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
    fn a_result_is_matched_by_column_name_like_javas_column_with_name() {
        let plain = |name: &str| Column {
            name: name.into(),
            label: None,
            visible: true,
            field: None,
            mapping: None,
        };
        let columns = table(["id", "v", "w"].map(plain).into());
        assert_eq!(columns.pick(&["V", "id", "x"]), Err("x"));
        let picked = columns.pick(&["V", "id", "v"]);
        assert_eq!(picked.as_deref(), Ok(&[Some(1), Some(2), None][..]));
        let shadowed = table(["a", "A"].map(plain).into());
        assert_eq!(shadowed.pick(&["a"]).as_deref(), Ok(&[None, Some(0)][..]));
        assert_eq!(
            columns.no_column("x", &["V", "id", "x"]).to_string(),
            "Column 'x' not found in result set 'V, id, x' for table 's.t'"
        );
    }

    #[test]
    fn reshaped_columns_rewrite_geometries_and_vectors() {
        let config = sample("");
        let field = |kind, array| Field::new((kind, array), (true, None), "", &config);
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
            row.reshaped(at, Form::TEXT, reshape).and_then(|value| to_value(value).ok())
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
    fn updates_without_a_change_in_shown_columns_are_unchanged_as_java_equals() {
        let config = sample("");
        let date = || Field::new(DATE, (true, None), "date", &config);
        let hidden = Column { visible: false, ..column("h", date()) };
        let table = table([column("a", date()), column("b", date()), hidden].into());
        let same = |message: &[u8]| {
            let bytes = [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], b"U\0\0\0\x09", message];
            let bytes = bytes.concat();
            let Ok(Frame::Wal { message: Message::Update { old, new, .. }, .. }) =
                Frame::try_from(bytes.as_slice())
            else {
                unreachable!()
            };
            old.map(|old| unchanged(&table, &config, old, new))
        };
        let old = b"O\0\x03t\0\0\0\x011t\0\0\0\x012t\0\0\0\x013";
        let tuple = |new: &[u8]| [&old[..], b"N\0\x03", new].concat();
        assert_eq!(same(&tuple(b"t\0\0\0\x011t\0\0\0\x012t\0\0\0\x013")), Some(true));
        assert_eq!(same(&tuple(b"t\0\0\0\x011t\0\0\0\x019t\0\0\0\x013")), Some(false));
        assert_eq!(same(&tuple(b"t\0\0\0\x011nt\0\0\0\x013")), Some(false));
        assert_eq!(same(&tuple(b"t\0\0\0\x011t\0\0\0\x012t\0\0\0\x019")), Some(true));
        assert_eq!(same(&tuple(b"t\0\0\0\x011ut\0\0\0\x013")), Some(true));
        assert_eq!(same(b"N\0\x03t\0\0\0\x011t\0\0\0\x012t\0\0\0\x013"), None);
    }

    fn emitted(options: &str, field: &Field, datum: Datum<'_>, key: bool) -> Result<Json, String> {
        let config = sample(options);
        let setup = Setup { config: &config, form: Form::TEXT };
        let site = Site { table: "s.t", column: "c", setup };
        field.check(datum, site, key).map_err(|failed| failed.to_string())?;
        to_value(field.value(datum, site)).map_err(|error| error.to_string())
    }

    fn converted(options: &str, field: &Field, datum: Datum<'_>) -> Result<Json, String> {
        emitted(options, field, datum, false)
    }

    fn field(kind: (Kind, bool), required: bool, default: Option<&str>, name: &str) -> Field {
        Field::new(kind, (!required, default), name, &sample(""))
    }

    fn failed(name: &str) -> Result<Json, String> {
        Err(format!("Failed to properly convert data value for 's.t.c' of type {name}"))
    }

    fn required(schema: &str) -> Result<Json, String> {
        Err(format!(r#"Invalid value: null used for required field: "c", schema type: {schema}"#))
    }

    const FAIL: &str = "debezium.source.event.converting.failure.handling.mode=fail";
    const SKIP: &str = "debezium.source.event.converting.failure.handling.mode=SKIP";
    const DATE: (Kind, bool) = (Kind::Date(Calendar::Days), false);

    #[test]
    fn a_failed_conversion_is_null_with_warn_and_skip_and_stops_with_fail() {
        let date = field(DATE, false, None, "date");
        for options in ["", SKIP] {
            assert_eq!(converted(options, &date, Datum::Text("zz")), Ok(Json::Null));
        }
        assert_eq!(converted(FAIL, &date, Datum::Text("zz")), failed("date"));
        assert_eq!(converted(FAIL, &date, Datum::Text("1970-01-02")), Ok(json!(1)));
        let sparse = field((Kind::Vector(Vector::Sparse), false), false, None, "sparsevec");
        let wide = Datum::Text("{1:0.5}/40000");
        assert_eq!(converted("", &sparse, wide), Ok(Json::Null));
        assert_eq!(converted(FAIL, &sparse, wide), failed("sparsevec"));
    }

    #[test]
    fn json_without_null_replacement_keeps_the_null_of_an_optional_column() {
        let config = sample("");
        let kept = JsonOptions { replaces_null: false, ..JsonOptions::KAFKA };
        let written = |field: &Field, datum, form| {
            let site = Site { table: "s.t", column: "c", setup: Setup { config: &config, form } };
            to_value(field.value(datum, site)).ok()
        };
        let int = (Kind::Int(Width::Int), false);
        let optional = field(int, false, Some("5"), "int4");
        let required = field(int, true, Some("5"), "int4");
        assert_eq!(written(&optional, Datum::Null, Form::TEXT), Some(json!(5)));
        assert_eq!(written(&optional, Datum::Null, Form::Text(kept)), Some(Json::Null));
        assert_eq!(written(&required, Datum::Null, Form::Text(kept)), Some(json!(5)));
        assert_eq!(written(&optional, Datum::Text("7"), Form::Text(kept)), Some(json!(7)));
        let date = field(DATE, true, Some("1970-01-02"), "date");
        assert_eq!(written(&date, Datum::Text("zz"), Form::TEXT), Some(json!(1)));
        assert_eq!(written(&date, Datum::Text("zz"), Form::Text(kept)), None);
        let config = sample("");
        let site = Site {
            table: "s.t",
            column: "c",
            setup: Setup { config: &config, form: Form::Text(kept) },
        };
        let error =
            to_value(date.value(Datum::Text("zz"), site)).map_err(|error| error.to_string());
        let message =
            "Conversion error: null value for field that is required and has no default value";
        assert_eq!(error, Err(message.into()));
        assert_eq!(written(&date, Datum::Text("zz"), Form::String), Some(Json::Null));
    }

    #[test]
    fn a_key_column_that_fails_stops_in_every_mode() {
        let date = field(DATE, true, Some("1970-01-02"), "date");
        for options in ["", SKIP, FAIL] {
            assert_eq!(emitted(options, &date, Datum::Text("zz"), true), failed("date"));
        }
        assert_eq!(emitted("", &date, Datum::Text("zz"), false), Ok(json!(1)));
    }

    #[test]
    fn a_failure_the_converter_does_not_throw_is_null_without_the_mode() {
        let geometry = field((Kind::Spatial(Spatial::Geometry), false), true, None, "geometry");
        assert_eq!(converted(FAIL, &geometry, Datum::Text("zz")), Ok(Json::Null));
        let geography = field((Kind::Spatial(Spatial::Geography), false), true, None, "geography");
        assert_eq!(converted("", &geography, Datum::Text("zz")), required("STRUCT"));
        assert_eq!(converted(FAIL, &geography, Datum::Text("zz")), failed("geography"));
        let points = field((Kind::Point, true), false, None, "_point");
        assert_eq!(
            converted(FAIL, &points, Datum::Text(r#"{"(1,2)","(x,2)"}"#)),
            Ok(
                json!([{"x": 1.0, "y": 2.0, "wkb": "AQEAAAAAAAAAAADwPwAAAAAAAABA", "srid": null}, null])
            )
        );
    }

    #[test]
    fn a_required_nanosecond_timestamp_without_a_value_fails_like_java_null_conversion() {
        let nanos = (Kind::Timestamp(Clock::Epoch(Unit::Nanos)), false);
        let stamp = field(nanos, true, None, "timestamp");
        assert_eq!(converted("", &stamp, Datum::Null), required("INT64"));
        assert_eq!(converted(FAIL, &stamp, Datum::Null), failed("timestamp"));
        let far = Datum::Text("1600-01-01 00:00:00");
        assert_eq!(converted("", &stamp, far), required("INT64"));
        let infinite =
            field(nanos, true, Some("'infinity'::timestamp without time zone"), "timestamp");
        assert_eq!(converted("", &infinite, Datum::Null), required("INT64"));
        let second = "'1970-01-01 00:00:01'::timestamp without time zone";
        let defaulted = field(nanos, true, Some(second), "timestamp");
        assert_eq!(converted("", &defaulted, Datum::Null), Ok(json!(1_000_000_000)));
        assert_eq!(converted("", &defaulted, far), Ok(json!(1_000_000_000)));
        assert_eq!(emitted(FAIL, &defaulted, Datum::Null, true), failed("timestamp"));
        assert_eq!(emitted("", &defaulted, Datum::Null, true), Ok(json!(1_000_000_000)));
        assert_eq!(emitted("", &stamp, Datum::Null, true), required("INT64"));
        assert_eq!(emitted("", &defaulted, far, true), failed("timestamp"));
        let optional = field(nanos, false, None, "timestamp");
        assert_eq!(converted(FAIL, &optional, Datum::Null), Ok(Json::Null));
        let micros =
            field((Kind::Timestamp(Clock::Epoch(Unit::Micros)), false), true, None, "timestamp");
        assert_eq!(converted(FAIL, &micros, Datum::Null), Ok(json!(0)));
    }

    #[test]
    fn a_required_column_takes_its_default_or_fails_the_event_like_the_struct_check() {
        let date = field(DATE, true, None, "date");
        for options in ["", SKIP] {
            assert_eq!(converted(options, &date, Datum::Text("zz")), required("INT32"));
        }
        let defaulted = field(DATE, true, Some("1970-01-02"), "date");
        assert_eq!(converted("", &defaulted, Datum::Text("zz")), Ok(json!(1)));
        assert_eq!(converted(FAIL, &defaulted, Datum::Text("zz")), failed("date"));
        let times = field((Kind::Structured(Structure::Time(6)), true), true, None, "_time");
        let midnight = Datum::Text("{12:00:00,24:00:00}");
        let options = "debezium.source.time.precision.mode=structured";
        assert_eq!(converted(options, &times, midnight), required("ARRAY"));
    }

    #[test]
    fn unchanged_toasted_values_without_placeholder_follow_the_mode_like_java() {
        let geometry =
            |required| field((Kind::Spatial(Spatial::Geometry), false), required, None, "geometry");
        let ints = |required| field((Kind::Int(Width::Short), true), required, None, "_int2");
        let dates = field((Kind::Date(Calendar::Iso), true), false, None, "_date");
        for required in [false, true] {
            assert_eq!(converted(SKIP, &geometry(required), Datum::Unchanged), Ok(Json::Null));
            assert_eq!(converted(FAIL, &geometry(required), Datum::Unchanged), failed("geometry"));
            assert_eq!(converted(FAIL, &ints(required), Datum::Unchanged), failed("_int2"));
        }
        assert_eq!(converted("", &ints(false), Datum::Unchanged), Ok(Json::Null));
        assert_eq!(converted("", &ints(true), Datum::Unchanged), required("ARRAY"));
        assert_eq!(converted(FAIL, &dates, Datum::Unchanged), failed("_date"));
        let base64 = "debezium.source.binary.handling.mode=base64";
        let bytes = |required| field((Kind::Bytes, false), required, None, "bytea");
        assert_eq!(
            converted(&format!("{base64}\n{FAIL}"), &bytes(false), Datum::Unchanged),
            Ok(Json::Null)
        );
        assert_eq!(converted(base64, &bytes(true), Datum::Unchanged), required("STRING"));
        let config = sample(base64);
        let site =
            Site { table: "s.t", column: "c", setup: Setup { config: &config, form: Form::TEXT } };
        let fault = Value::unchanged(Kind::Unknown, false, site.setup).expect_err("a fault");
        let warning = Failed { field: &bytes(false), site, fault }.to_string();
        assert!(
            warning.starts_with("Unexpected JDBC BINARY value for field c with schema Schema{STRING}: class=class java.lang.Object, value=java.lang.Object@"),
            "{warning}"
        );
    }

    #[test]
    fn an_interval_beyond_java_hours_fails_the_event_in_every_mode() {
        let interval = field((Kind::Interval, false), false, None, "interval");
        let intervals = field((Kind::Interval, true), false, None, "_interval");
        let failed = Err("org.postgresql.util.PSQLException: Conversion of interval failed".into());
        for options in ["", SKIP, FAIL] {
            assert_eq!(converted(options, &interval, Datum::Text("2562047788:00:00")), failed);
            let many = Datum::Text(r#"[0:1]={"01:00:00","2562047788:00:00"}"#);
            assert_eq!(converted(options, &intervals, many), failed);
        }
        assert_eq!(
            converted("", &interval, Datum::Text("2147483647:00:00")),
            Ok(json!(7_730_941_129_200_000_000_i64))
        );
    }

    #[test]
    fn array_failures_null_the_whole_array_or_stop() {
        let dates = field((Kind::Date(Calendar::Days), true), false, None, "_date");
        let nested = Datum::Text("{{2020-01-01}}");
        assert_eq!(converted("", &dates, nested), Ok(Json::Null));
        assert_eq!(converted(FAIL, &dates, nested), failed("_date"));
        let unknown = field((Kind::Unknown, true), false, None, "_x");
        assert_eq!(converted("", &unknown, Datum::Text("{a,NULL}")), Ok(Json::Null));
        assert_eq!(converted(FAIL, &unknown, Datum::Text("{a,NULL}")), failed("_x"));
        let sparse = field((Kind::Vector(Vector::Sparse), true), false, None, "_sparsevec");
        let wide = Datum::Text(r#"{"{1:1}/3","{1:1}/40000"}"#);
        assert_eq!(converted("", &sparse, wide), Ok(Json::Null));
    }

    #[test]
    fn columns_missing_from_the_tuple_are_read_as_null() {
        let config = sample("");
        let column = |name: &str, optional| {
            column(name, Field::new((Kind::Int(Width::Int), false), (optional, None), "", &config))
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

    #[test]
    fn a_tuple_wider_than_the_columns_fails_like_java() {
        let config = sample("");
        let int = Field::new((Kind::Int(Width::Int), false), (true, None), "", &config);
        let table = table([column("a", int)].into());
        let bytes = [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], b"I\0\0\0\x09N\0\x02nn"];
        let bytes = bytes.concat();
        let Ok(Frame::Wal { message: Message::Insert { new, .. }, .. }) =
            Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        let row = Row { table: &table, config: &config, tuple: new, old: None };
        let failed = check(&Change::Create(row)).map_err(|error| error.to_string());
        assert_eq!(
            failed,
            Err("java.lang.IndexOutOfBoundsException: Index 1 out of bounds for length 1".into())
        );
        assert!(check(&Change::Update(None, row)).is_err());
    }

    #[test]
    fn a_hashed_column_reads_as_its_hash_text() {
        let config = sample("");
        let hashing = Hashing { algorithm: "SHA-256".into(), salt: "salt".into(), v2: true };
        let text = Field::new((Kind::Text(Text::Plain), false), (true, None), "", &config);
        let mapping = Mapping::new(Action::Hash(&hashing), true, 10).expect("a known algorithm");
        let table = table([Column { mapping, ..column("a", text) }].into());
        let bytes =
            [&b"w"[..], &7_u64.to_be_bytes(), &[0; 16], b"I\0\0\0\x09N\0\x01t\0\0\0\x05hello"];
        let bytes = bytes.concat();
        let Ok(Frame::Wal { message: Message::Insert { new, .. }, .. }) =
            Frame::try_from(bytes.as_slice())
        else {
            unreachable!()
        };
        let row = Row { table: &table, config: &config, tuple: new, old: None };
        let Scalar::Hashed(hex) = row.scalar(0) else { unreachable!() };
        assert_eq!(hex.as_str(), "cd31b3b98e");
        let text = Field::new((Kind::Text(Text::Plain), false), (true, None), "", &config);
        let mapping = Mapping::new(Action::Hash(&hashing), true, 1).expect("a known algorithm");
        let column = Column { mapping, ..column("a", text) };
        let setup = Setup { config: &config, form: Form::TEXT };
        let Some(field) = &column.field else { unreachable!() };
        let changed = |new, old| {
            column.changed(field, [Datum::Text(new), Datum::Text(old)], column.site("t", setup))
        };
        assert!(!changed("hello", "a"));
        assert!(changed("hello", "b"));
    }
}
