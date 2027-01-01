use std::borrow::Cow;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rivule_core::{Schema, Type, deep};
use serde_json::{Map, Value, json};

use super::{DECIMAL, Error};

const DEFAULT_PRECISION: &str = "64";
pub const ANONYMOUS: &str = "io.confluent.connect.avro.ConnectDefault";
const MAP_ENTRY: &str = "io.confluent.connect.avro.MapEntry";
const LEVELS: usize = 64;

pub fn schema_text(schema: &Schema<'_>) -> Result<String, Error> {
    if levels(schema) > LEVELS {
        return Err(Error::AvroDepth(LEVELS));
    }
    Ok(Names::default().convert(schema).to_string())
}

fn levels(schema: &Schema<'_>) -> usize {
    deep(|| {
        let inner = [&schema.keys, &schema.values, &schema.items].into_iter().flatten();
        let fields = schema.fields.iter().flatten().map(|field| field.schema.as_ref());
        1 + inner.map(AsRef::as_ref).chain(fields).map(levels).max().unwrap_or(0)
    })
}

#[derive(Default)]
pub struct Names<'s> {
    seen: Vec<&'s str>,
    anonymous: Vec<Value>,
    space: String,
}

fn relative(full: &str, space: &str) -> Value {
    match full.rsplit_once('.') {
        Some((namespace, name)) if namespace == space => name.into(),
        _ => full.into(),
    }
}

impl<'s> Names<'s> {
    pub fn convert(&mut self, schema: &'s Schema<'_>) -> Value {
        let base = self.base(schema);
        match (schema.optional, default(schema)) {
            (false, _) => base,
            (true, None) => json!(["null", base]),
            (true, Some(_)) => json!([base, "null"]),
        }
    }

    fn base(&mut self, schema: &'s Schema<'_>) -> Value {
        match schema.r#type {
            Type::Boolean => annotated("boolean", schema, []),
            Type::Int8 | Type::Int16 | Type::Int32 => annotated("int", schema, []),
            Type::Int64 => annotated("long", schema, []),
            Type::Float => annotated("float", schema, []),
            Type::Double => annotated("double", schema, []),
            Type::String => annotated("string", schema, []),
            Type::Bytes => annotated("bytes", schema, []),
            Type::Array => {
                let items =
                    schema.items.as_deref().map_or(Value::Null, |items| self.convert(items));
                annotated("array", schema, [("items", items)])
            }
            Type::Map
                if schema
                    .keys
                    .as_deref()
                    .is_some_and(|keys| keys.r#type != Type::String || keys.optional) =>
            {
                let entry = self.entry(schema);
                annotated("array", schema, [("items", entry)])
            }
            Type::Map => {
                let values =
                    schema.values.as_deref().map_or(Value::Null, |values| self.convert(values));
                annotated("map", schema, [("values", values)])
            }
            Type::Struct => self.record(schema),
        }
    }

    fn record(&mut self, schema: &'s Schema<'_>) -> Value {
        let full = match schema.name.as_deref() {
            Some(name) if self.seen.contains(&name) => return relative(name, &self.space),
            Some(name) => {
                self.seen.push(name);
                Cow::Borrowed(name)
            }
            None => {
                let shape = json!(schema);
                let known = self.anonymous.iter().position(|known| *known == shape);
                let name: Cow<'_, str> = match known.unwrap_or(self.anonymous.len()) {
                    0 => ANONYMOUS.into(),
                    at => format!("{ANONYMOUS}{}", at + 1).into(),
                };
                if known.is_some() {
                    return relative(&name, &self.space);
                }
                self.anonymous.push(shape);
                name
            }
        };
        let (namespace, name) = full.rsplit_once('.').unwrap_or(("", &full));
        let outer = std::mem::replace(&mut self.space, namespace.into());
        let fields = schema
            .fields
            .iter()
            .flatten()
            .map(|field| self.field(&field.name, field.schema.as_ref()))
            .collect::<Value>();
        self.space = outer;
        let head = [("name", name.into()), ("namespace", namespace.into()), ("fields", fields)];
        annotated("record", schema, head)
    }

    fn entry(&mut self, schema: &'s Schema<'_>) -> Value {
        if self.seen.contains(&MAP_ENTRY) {
            return relative(MAP_ENTRY, &self.space);
        }
        self.seen.push(MAP_ENTRY);
        let (namespace, name) = MAP_ENTRY.rsplit_once('.').unwrap_or_default();
        let outer = std::mem::replace(&mut self.space, namespace.into());
        let sides = [("key", schema.keys.as_deref()), ("value", schema.values.as_deref())];
        let fields = sides
            .into_iter()
            .filter_map(|(side, schema)| Some(self.field(side, schema?)))
            .collect::<Value>();
        self.space = outer;
        json!({ "type": "record", "name": name, "namespace": namespace, "fields": fields })
    }

    fn field(&mut self, name: &str, schema: &'s Schema<'_>) -> Value {
        let default = field_default(schema);
        if default.is_none() && schema.default.is_some() {
            tracing::warn!("Ignoring invalid default for field {name}");
        }
        with(json!({ "name": name, "type": self.convert(schema) }), [("default", default)])
    }
}

fn field_default(schema: &Schema<'_>) -> Option<Value> {
    match default(schema) {
        None => schema.optional.then_some(Value::Null),
        Some(value) => valid(schema, &value).then_some(value),
    }
}

fn valid(schema: &Schema<'_>, value: &Value) -> bool {
    if schema.optional && default(schema).is_none() {
        return value.is_null();
    }
    let all = |items: &[Value], schema: Option<&Schema<'_>>| {
        items.iter().all(|item| schema.is_some_and(|schema| valid(schema, item)))
    };
    match schema.r#type {
        Type::Boolean => value.is_boolean(),
        Type::Int8 | Type::Int16 | Type::Int32 => {
            value.as_i64().is_some_and(|number| i32::try_from(number).is_ok())
        }
        Type::Int64 => value.as_i64().is_some(),
        Type::Float | Type::Double => {
            value.is_number() || matches!(value.as_str(), Some("NaN" | "Infinity" | "-Infinity"))
        }
        Type::String | Type::Bytes => value.is_string(),
        Type::Array => value.as_array().is_some_and(|items| all(items, schema.items.as_deref())),
        Type::Map
            if schema
                .keys
                .as_deref()
                .is_some_and(|keys| keys.r#type != Type::String || keys.optional) =>
        {
            value.as_array().is_some_and(Vec::is_empty)
        }
        Type::Map => value.as_object().is_some_and(|entries| {
            entries
                .values()
                .all(|entry| schema.values.as_deref().is_some_and(|of| valid(of, entry)))
        }),
        Type::Struct => value.as_object().is_some_and(|object| {
            let mut fields = schema.fields.iter().flatten();
            fields.all(|field| member(field.schema.as_ref(), object.get(&*field.name)))
        }),
    }
}

fn member(schema: &Schema<'_>, value: Option<&Value>) -> bool {
    match value {
        Some(value) => valid(schema, value),
        None => field_default(schema).is_some(),
    }
}

fn with<const N: usize>(mut base: Value, entries: [(&str, Option<Value>); N]) -> Value {
    if let Value::Object(map) = &mut base {
        map.extend(entries.into_iter().filter_map(|(name, value)| Some((name.into(), value?))));
    }
    base
}

fn annotated<const N: usize>(name: &str, schema: &Schema<'_>, head: [(&str, Value); N]) -> Value {
    let mut map = Map::new();
    map.insert("type".into(), name.into());
    map.extend(head.into_iter().map(|(key, value)| (key.to_owned(), value)));
    let mut put = |key: &str, value: Option<Value>| {
        map.extend(value.map(|value| (key.to_owned(), value)));
    };
    let small = match schema.r#type {
        Type::Int8 => Some("int8"),
        Type::Int16 => Some("int16"),
        _ => None,
    };
    put("connect.type", small.map(Into::into));
    put("connect.doc", schema.doc.as_deref().map(Into::into));
    put("connect.version", schema.version.map(Into::into));
    put("connect.parameters", (!schema.parameters.is_empty()).then(|| json!(schema.parameters)));
    put("connect.default", default(schema));
    put("connect.name", schema.name.as_deref().map(Into::into));
    if schema.name.as_deref() == Some(DECIMAL) {
        let number = |key, missing| {
            schema.parameters.get(key).map_or(missing, AsRef::as_ref).parse::<i32>().ok()
        };
        put("logicalType", Some("decimal".into()));
        let precision = number("connect.decimal.precision", DEFAULT_PRECISION);
        put("precision", precision.map(Into::into));
        put("scale", number("scale", "0").map(Into::into));
    }
    let logical = match schema.name.as_deref() {
        Some("org.apache.kafka.connect.data.Date") => Some("date"),
        Some("org.apache.kafka.connect.data.Time") => Some("time-millis"),
        Some("org.apache.kafka.connect.data.Timestamp") => Some("timestamp-millis"),
        _ => None,
    };
    put("logicalType", logical.map(Into::into));
    let container = matches!(schema.r#type, Type::Array | Type::Map | Type::Struct);
    if map.len() == 1 && !container {
        return name.into();
    }
    map.into()
}

fn default(schema: &Schema<'_>) -> Option<Value> {
    let value = serde_json::from_str(schema.default.as_deref()?.get()).ok()?;
    match (schema.r#type, value) {
        (Type::Bytes, Value::String(text)) => {
            let bytes = STANDARD.decode(text).ok()?;
            Some(bytes.into_iter().map(char::from).collect::<String>().into())
        }
        (_, value) => Some(value),
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Schema, Type};
    use serde_json::value::to_raw_value;

    use super::Names;

    fn with_default(schema: Schema<'static>, default: &serde_json::Value) -> Schema<'static> {
        Schema { default: to_raw_value(default).ok(), ..schema }
    }

    fn converted(column: Schema<'static>) -> String {
        let schema = Schema { name: Some("V".into()), ..Type::Struct.into() }.field("c", column);
        Names::default().convert(&schema).to_string()
    }

    #[test]
    fn invalid_field_defaults_are_ignored_as_avro_validates_them() {
        let texts = || Schema::array(Schema::from(Type::String).optional());
        let words = serde_json::json!(["a", "b"]);
        let cases = [
            (
                with_default(texts().optional(), &words),
                r#"{"type":"record","name":"V","namespace":"","fields":[{"name":"c","type":[{"type":"array","items":["null","string"],"connect.default":["a","b"]},"null"]}],"connect.name":"V"}"#,
            ),
            (
                with_default(texts(), &words),
                r#"{"type":"record","name":"V","namespace":"","fields":[{"name":"c","type":{"type":"array","items":["null","string"],"connect.default":["a","b"]}}],"connect.name":"V"}"#,
            ),
            (
                with_default(texts(), &serde_json::json!([])),
                r#"{"type":"record","name":"V","namespace":"","fields":[{"name":"c","type":{"type":"array","items":["null","string"],"connect.default":[]},"default":[]}],"connect.name":"V"}"#,
            ),
            (
                with_default(Schema::array(Type::String.into()), &words),
                r#"{"type":"record","name":"V","namespace":"","fields":[{"name":"c","type":{"type":"array","items":"string","connect.default":["a","b"]},"default":["a","b"]}],"connect.name":"V"}"#,
            ),
        ];
        for (column, expected) in cases {
            assert_eq!(converted(column), expected);
        }
        let wide = with_default(Type::Int32.into(), &serde_json::json!(3_000_000_000_i64));
        assert!(!converted(wide).contains(r#""default""#));
        let nan = with_default(Type::Double.into(), &serde_json::json!("NaN"));
        assert!(converted(nan).contains(r#""default":"NaN""#));
        let long = with_default(Type::Int64.into(), &serde_json::json!(3_000_000_000_i64));
        assert!(converted(long).contains(r#""default":3000000000"#));
    }

    #[test]
    fn only_empty_defaults_of_maps_without_string_keys_are_valid() {
        let map = || Schema::map(Type::Int32.into(), Type::Int32.into());
        let entries = serde_json::json!([{ "key": 1, "value": 2 }]);
        assert!(!converted(with_default(map(), &entries)).contains(r#""default""#));
        let pairs = serde_json::json!([[1, 2]]);
        assert!(!converted(with_default(map(), &pairs)).contains(r#""default""#));
        assert!(converted(with_default(map(), &serde_json::json!([]))).contains(r#""default":[]"#));
    }

    #[test]
    fn decimal_defaults_keep_every_unscaled_byte_like_avro_data() {
        use base64::Engine;
        for (bytes, scale, java) in [
            (&[0x00, 0x96][..], "2", "\u{0}\u{96}"),
            (&[0xff, 0x6a], "2", "\u{ff}j"),
            (&[0x00], "2", "\u{0}"),
            (&[0x7b], "-2", "{"),
            (
                &[0x02, 0x1e, 0x19, 0xe0, 0xc9, 0xba, 0xb2, 0x3f, 0xff, 0xff],
                "2",
                "\u{2}\u{1e}\u{19}\u{e0}\u{c9}\u{ba}\u{b2}?\u{ff}\u{ff}",
            ),
            (&[0x00, 0xff], "0", "\u{0}\u{ff}"),
        ] {
            let decimal =
                Schema::logical(Type::Bytes, rivule_core::DECIMAL).parameter("scale", scale);
            let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
            let text = converted(with_default(decimal, &serde_json::json!(encoded)));
            let avro: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            let field = &avro["fields"][0];
            assert_eq!(field["default"], serde_json::json!(java), "{text}");
            assert_eq!(field["type"]["connect.default"], serde_json::json!(java), "{text}");
        }
    }

    #[test]
    fn negative_decimal_scales_are_written_like_avro_data() {
        let decimal = Schema::logical(Type::Bytes, rivule_core::DECIMAL)
            .parameter("scale", "-2")
            .parameter("connect.decimal.precision", "5")
            .optional();
        let text = converted(decimal);
        assert!(text.contains(r#""precision":5"#) && text.contains(r#""scale":-2"#), "{text}");
    }
}
