use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::{Formatter, Result as Formatted};
use std::num::ParseFloatError;
use std::str::FromStr;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::BigInt;
use chrono::{DateTime, Utc};
use fluss::client::{AppendWriter, FlussConnection, UpsertWriter, WriteResultFuture};
use fluss::config::Config;
use fluss::metadata::{
    DataField, DataType, DataTypes, DecimalType, Schema, TableDescriptor, TablePath,
};
use fluss::row::{Date, Datum, Decimal, GenericRow, Time, TimestampLtz, TimestampNtz};
use rivule_config::{Properties, any_case, flag};
use serde::de::{DeserializeOwned, DeserializeSeed, Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::{Chain, Retry, within};

const PREFIX: &str = "debezium.sink.fluss.";
const TIMEOUT: Duration = Duration::from_secs(120);
const ENVELOPE: &str = ".Envelope";
const PRECISION: &str = "connect.decimal.precision";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "bootstrap.servers")]
    servers: String,
    #[serde(rename = "default.database")]
    database: String,
    #[serde(rename = "primary.key.mode", default, deserialize_with = "any_case")]
    mode: Mode,
    #[serde(rename = "table.auto.create", default, deserialize_with = "flag")]
    create: bool,
    #[serde(rename = "retries.max", default = "default::retries")]
    retries: u32,
    #[serde(rename = "retries.interval.ms", default = "default::interval")]
    interval: u64,
    #[serde(rename = "retries.max.interval.ms", default = "default::longest")]
    longest: u64,
    #[serde(rename = "retries.backoff.multiplier", default = "default::multiplier")]
    multiplier: f64,
}

mod default {
    pub const fn retries() -> u32 {
        5
    }

    pub const fn interval() -> u64 {
        1000
    }

    pub const fn longest() -> u64 {
        60_000
    }

    pub const fn multiplier() -> f64 {
        2.0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    #[default]
    Auto,
    Upsert,
    Append,
}

#[derive(Deserialize)]
struct Framed<'a> {
    #[serde(borrow)]
    schema: &'a RawValue,
    #[serde(borrow)]
    payload: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    op: &'a str,
    #[serde(borrow)]
    before: Option<&'a RawValue>,
    #[serde(borrow)]
    after: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Default, Deserialize)]
struct Shape {
    r#type: Box<str>,
    #[serde(default)]
    name: Box<str>,
    #[serde(default)]
    field: Box<str>,
    #[serde(default)]
    fields: Vec<Self>,
    #[serde(default)]
    parameters: HashMap<String, String>,
}

#[derive(Deserialize)]
struct Variable {
    scale: i64,
    value: String,
}

#[derive(Deserialize)]
struct Geometry {
    wkb: String,
}

enum Writer {
    Append(AppendWriter),
    Upsert(UpsertWriter),
}

struct Column {
    name: Box<str>,
    step: i32,
}

struct Target {
    writer: Writer,
    sent: Vec<WriteResultFuture>,
    columns: Box<[Column]>,
    text: Box<str>,
    enveloped: bool,
    row: Shape,
}

pub struct Fluss {
    connection: FlussConnection,
    settings: Settings,
    targets: HashMap<Box<str>, Target>,
}

fn read<'a, T: Deserialize<'a>>(value: &'a RawValue) -> Result<T, Error> {
    Ok(serde_json::from_str(value.get())?)
}

fn owned<T: DeserializeOwned>(value: &RawValue) -> Result<T, Error> {
    Ok(serde_json::from_str(value.get())?)
}

fn number<T: FromStr<Err = ParseFloatError>>(value: &RawValue) -> Result<T, Error> {
    value.get().trim_matches('"').parse().map_err(Error::fluss)
}

fn bytes(text: &str) -> Result<Vec<u8>, Error> {
    STANDARD.decode(text).map_err(Error::fluss)
}

impl From<&DataField> for Column {
    fn from(field: &DataField) -> Self {
        let step = match field.data_type() {
            DataType::Time(time) => 10_i32.pow(3_u32.saturating_sub(time.precision())),
            _ => 1,
        };
        Self { name: field.name().into(), step }
    }
}

impl Shape {
    fn decimal(&self) -> (u32, u32) {
        let number = |name| self.parameters.get(name).and_then(|text| text.parse().ok());
        (number(PRECISION).unwrap_or(38), number("scale").unwrap_or_default())
    }

    fn column(&self) -> Result<DataType, Error> {
        Ok(match &*self.name {
            "org.apache.kafka.connect.data.Decimal" => {
                let (precision, scale) = self.decimal();
                DataType::Decimal(DecimalType::new(precision, scale).map_err(Error::fluss)?)
            }
            "io.debezium.data.VariableScaleDecimal" => DataTypes::string(),
            "io.debezium.data.geometry.Geometry"
            | "io.debezium.data.geometry.Geography"
            | "io.debezium.data.geometry.Point" => DataTypes::bytes(),
            "io.debezium.time.Date" | "org.apache.kafka.connect.data.Date" => DataTypes::date(),
            "io.debezium.time.Time" | "org.apache.kafka.connect.data.Time" => {
                DataTypes::time_with_precision(0)
            }
            "io.debezium.time.Timestamp"
            | "org.apache.kafka.connect.data.Timestamp"
            | "io.debezium.time.MicroTimestamp" => DataTypes::timestamp(),
            "io.debezium.time.ZonedTimestamp" => DataTypes::timestamp_ltz(),
            _ => match &*self.r#type {
                "int8" => DataTypes::tinyint(),
                "int16" => DataTypes::smallint(),
                "int32" => DataTypes::int(),
                "int64" => DataTypes::bigint(),
                "float" => DataTypes::float(),
                "double" => DataTypes::double(),
                "boolean" => DataTypes::boolean(),
                "string" => DataTypes::string(),
                "bytes" => DataTypes::bytes(),
                _ => return Err(Error::FlussType(self.field.as_ref().into())),
            },
        })
    }

    fn datum<'a>(&self, value: &'a RawValue) -> Result<Datum<'a>, Error> {
        if value.get() == "null" {
            return Ok(Datum::Null);
        }
        let micros = |micros: i64| {
            let nanos = (micros.rem_euclid(1000) * 1000) as i32;
            TimestampNtz::from_millis_nanos(micros.div_euclid(1000), nanos).map_err(Error::fluss)
        };
        Ok(match &*self.name {
            "org.apache.kafka.connect.data.Decimal" => {
                let (precision, scale) = self.decimal();
                let unscaled = bytes(read(value)?)?;
                let decimal = Decimal::from_unscaled_bytes(&unscaled, precision, scale);
                Datum::Decimal(decimal.map_err(Error::fluss)?)
            }
            "io.debezium.data.VariableScaleDecimal" => {
                let Variable { scale, value } = owned(value)?;
                let unscaled = BigInt::from_signed_bytes_be(&bytes(&value)?);
                BigDecimal::new(unscaled, scale).to_plain_string().into()
            }
            "io.debezium.data.geometry.Geometry"
            | "io.debezium.data.geometry.Geography"
            | "io.debezium.data.geometry.Point" => bytes(&owned::<Geometry>(value)?.wkb)?.into(),
            "io.debezium.time.Date" | "org.apache.kafka.connect.data.Date" => {
                Datum::Date(Date::new(read(value)?))
            }
            "io.debezium.time.Time" | "org.apache.kafka.connect.data.Time" => {
                Datum::Time(Time::new(read(value)?))
            }
            "io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp" => {
                let millis = read(value)?;
                Datum::TimestampNtz(
                    TimestampNtz::from_millis_nanos(millis, 0).map_err(Error::fluss)?,
                )
            }
            "io.debezium.time.MicroTimestamp" => Datum::TimestampNtz(micros(read(value)?)?),
            "io.debezium.time.ZonedTimestamp" => {
                let moment = read::<&str>(value)?.parse::<DateTime<Utc>>().map_err(Error::fluss)?;
                let nanos = (moment.timestamp_subsec_nanos() % 1_000_000) as i32;
                let moment = TimestampLtz::from_millis_nanos(moment.timestamp_millis(), nanos);
                Datum::TimestampLtz(moment.map_err(Error::fluss)?)
            }
            _ => match &*self.r#type {
                "int8" => Datum::Int8(read(value)?),
                "int16" => Datum::Int16(read(value)?),
                "int32" => Datum::Int32(read(value)?),
                "int64" => Datum::Int64(read(value)?),
                "float" => number::<f32>(value)?.into(),
                "double" => number::<f64>(value)?.into(),
                "boolean" => Datum::Bool(read(value)?),
                "string" => Datum::String(read::<Text<'_>>(value)?.0),
                "bytes" => bytes(read(value)?)?.into(),
                _ => return Err(Error::FlussType(self.field.as_ref().into())),
            },
        })
    }
}

impl Target {
    fn learn(&mut self, schema: &RawValue) -> Result<(), Error> {
        if &*self.text != schema.get() {
            (self.enveloped, self.row) = row_shape(schema)?;
            self.text = schema.get().into();
        }
        Ok(())
    }

    fn row<'a>(&self, row: &'a RawValue) -> Result<GenericRow<'a>, Error> {
        Ok(Row { columns: &self.columns, fields: &self.row.fields }.deserialize(row)?)
    }

    fn put(&mut self, value: &[u8]) -> Result<(), Error> {
        let Framed { schema, payload } = serde_json::from_slice(value)?;
        let Some(payload) = payload else { return Ok(()) };
        self.learn(schema)?;
        let Envelope { op, before, after } = if self.enveloped {
            read(payload)?
        } else {
            Envelope { op: "c", before: None, after: Some(payload) }
        };
        let sent = match (&self.writer, op, before, after) {
            (Writer::Append(writer), op, _, Some(after)) if op != "d" => {
                writer.append(&self.row(after)?)
            }
            (Writer::Upsert(writer), "d", Some(before), _) => writer.delete(&self.row(before)?),
            (Writer::Upsert(writer), _, _, Some(after)) => writer.upsert(&self.row(after)?),
            _ => return Ok(()),
        };
        self.sent.push(sent.map_err(Error::fluss)?);
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), Error> {
        match &self.writer {
            Writer::Append(writer) => writer.flush().await,
            Writer::Upsert(writer) => writer.flush().await,
        }
        .map_err(Error::fluss)?;
        for sent in self.sent.drain(..) {
            sent.await.map_err(Error::fluss)?;
        }
        Ok(())
    }
}

struct Row<'t> {
    columns: &'t [Column],
    fields: &'t [Shape],
}

impl<'de> DeserializeSeed<'de> for Row<'_> {
    type Value = GenericRow<'de>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Row<'_> {
    type Value = GenericRow<'de>;

    fn expecting(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("a row")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let Self { columns, fields } = self;
        let mut values = columns.iter().map(|_| Datum::Null).collect::<Vec<_>>();
        while let Some((Text(name), value)) = map.next_entry::<_, &RawValue>()? {
            let column = columns.iter().position(|column| *column.name == *name);
            let field = fields.iter().find(|field| *field.field == *name);
            if let Some((column, field)) = column.zip(field) {
                values[column] = match field.datum(value).map_err(|error| {
                    A::Error::custom(format_args!("column {name}: {}", Chain(&error)))
                })? {
                    Datum::Time(time) => {
                        let millis = time.get_inner();
                        Datum::Time(Time::new(millis - millis % columns[column].step))
                    }
                    datum => datum,
                };
            }
        }
        Ok(GenericRow { values })
    }
}

fn row_shape(schema: &RawValue) -> Result<(bool, Shape), Error> {
    let shape = owned::<Shape>(schema)?;
    if !shape.name.ends_with(ENVELOPE) {
        return Ok((false, shape));
    }
    let after = shape.fields.into_iter().find(|field| &*field.field == "after");
    Ok((true, after.unwrap_or_default()))
}

impl Fluss {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        let config = Config {
            bootstrap_servers: settings.servers.as_str().into(),
            writer_buffer_wait_timeout_ms: TIMEOUT.as_millis() as u64,
            ..Config::default()
        };
        let connection =
            within(TIMEOUT, async { FlussConnection::new(config).await.map_err(Error::fluss) });
        let connection = connection.await?;
        Ok(Self { connection, settings, targets: HashMap::new() })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        within(TIMEOUT, self.publish(batch)).await
    }

    async fn publish(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { connection, settings, targets } = self;
        let retry = Retry {
            attempts: settings.retries,
            delay: Duration::from_millis(settings.interval),
            longest: Duration::from_millis(settings.longest),
            factor: settings.multiplier,
        };
        let messages = batch.sorted(|topic| topic);
        for messages in messages.chunk_by(|left, right| left.topic == right.topic) {
            let mut values =
                messages.iter().filter_map(|message: &Message<'_>| message.value).peekable();
            let Some(first) = values.peek() else { continue };
            let target = match targets.entry(messages[0].topic.into()) {
                Entry::Occupied(target) => target.into_mut(),
                Entry::Vacant(place) => {
                    let open = Box::pin(settings.open(connection, messages[0].topic, first));
                    place.insert(open.await?)
                }
            };
            for value in values {
                retry
                    .run(async || target.put(value), |error| matches!(error, Error::Fluss(_)))
                    .await?;
            }
            target.flush().await?;
        }
        Ok(())
    }
}

impl Settings {
    async fn open(
        &self,
        connection: &FlussConnection,
        topic: &str,
        first: &[u8],
    ) -> Result<Target, Error> {
        let allowed = |char: char| char.is_ascii_alphanumeric() || "_-".contains(char);
        let name = topic.chars().map(|char| if allowed(char) { char } else { '_' });
        let path = TablePath::new(self.database.as_str(), name.collect::<String>());
        let Framed { schema, .. } = serde_json::from_slice(first)?;
        let (enveloped, row) = row_shape(schema)?;
        let admin = connection.get_admin().map_err(Error::fluss)?;
        if self.create && !admin.table_exists(&path).await.map_err(Error::fluss)? {
            let columns = row.fields.iter().map(|field| Ok((&*field.field, field.column()?)));
            let columns = columns.collect::<Result<Vec<_>, Error>>()?;
            let schema = columns
                .into_iter()
                .fold(Schema::builder(), |schema, (name, kind)| schema.column(name, kind));
            let table = TableDescriptor::builder().schema(schema.build().map_err(Error::fluss)?);
            let table = table.build().map_err(Error::fluss)?;
            admin.create_table(&path, &table, true).await.map_err(Error::fluss)?;
        }
        let table = connection.get_table(&path).await.map_err(Error::fluss)?;
        let keyed = table.has_primary_key();
        let append = match self.mode {
            Mode::Auto => !keyed,
            Mode::Upsert if !keyed => return Err(Error::FlussKey(topic.into())),
            Mode::Upsert => false,
            Mode::Append => true,
        };
        let writer = if append {
            table.new_append().and_then(|table| table.create_writer()).map(Writer::Append)
        } else {
            table.new_upsert().and_then(|table| table.create_writer()).map(Writer::Upsert)
        };
        let columns = table.get_table_info().row_type().fields().iter();
        Ok(Target {
            writer: writer.map_err(Error::fluss)?,
            sent: Vec::new(),
            columns: columns.map(Column::from).collect(),
            text: schema.get().into(),
            enveloped,
            row,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{from_str, value::to_raw_value};

    use super::*;

    fn shape(kind: &str, name: &str) -> Shape {
        Shape { r#type: kind.into(), name: name.into(), field: "a".into(), ..Shape::default() }
    }

    #[test]
    fn rows_follow_the_columns_of_the_table() -> Result<(), Error> {
        let column = |name: &str, kind| Column::from(&DataTypes::field(name, kind));
        let columns = [
            column("b", DataTypes::int()),
            column("missing", DataTypes::int()),
            column("a", DataTypes::string()),
            column("t", DataTypes::time()),
        ];
        let schema = r#"[{"type":"string","field":"a"},{"type":"int32","field":"b"},
            {"type":"int32","name":"io.debezium.time.Time","field":"t"}]"#;
        let fields = from_str::<Vec<Shape>>(schema)?;
        let row = from_str::<&RawValue>(r#"{"a":"x\"y","b":7,"other":[1],"t":1234}"#)?;
        let row = Row { columns: &columns, fields: &fields }.deserialize(row)?;
        assert_eq!(
            row.values,
            [Datum::Int32(7), Datum::Null, "x\"y".into(), Datum::Time(Time::new(1000))]
        );
        Ok(())
    }

    #[test]
    fn numbers_and_times_outside_json_are_read() -> Result<(), Error> {
        let datum = |kind, name, text: &str| {
            let value = to_raw_value(text)?;
            shape(kind, name).datum(&value).map(Datum::into_owned)
        };
        assert_eq!(datum("double", "", "-Infinity")?, f64::NEG_INFINITY.into());
        assert!(matches!(datum("float", "", "NaN")?, Datum::Float32(of) if of.is_nan()));
        let zoned = "io.debezium.time.ZonedTimestamp";
        let far = TimestampLtz::from_millis_nanos(253_402_300_800_000, 0).map_err(Error::fluss)?;
        assert_eq!(datum("string", zoned, "+10000-01-01T00:00:00Z")?, Datum::TimestampLtz(far));
        Ok(())
    }

    #[test]
    fn a_delete_without_a_row_is_empty() -> Result<(), Error> {
        let Framed { payload, .. } = from_str(r#"{"schema":{"type":"struct"},"payload":null}"#)?;
        assert!(payload.is_none());
        Ok(())
    }

    #[test]
    fn a_bad_value_names_its_column() -> Result<(), Error> {
        let columns = [Column::from(&DataTypes::field("a", DataTypes::double()))];
        let row = from_str::<&RawValue>(r#"{"a":"x"}"#)?;
        let row = Row { columns: &columns, fields: &[shape("double", "")] }.deserialize(row);
        let text = row.err().map(|error| error.to_string()).unwrap_or_default();
        assert!(text.contains("column a") && text.contains("invalid float"), "{text}");
        Ok(())
    }

    #[test]
    fn wide_decimals_are_an_error() {
        let parameters = [(PRECISION, "50"), ("scale", "2")];
        let parameters = parameters.map(|(name, value)| (name.into(), value.into())).into();
        let shape = Shape { parameters, ..shape("bytes", "org.apache.kafka.connect.data.Decimal") };
        assert!(matches!(shape.column(), Err(Error::Fluss(_))));
    }
}
