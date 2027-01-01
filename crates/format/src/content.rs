use std::borrow::Cow;

use rivule_config::java_int;
use serde_json::Value;

type Checked<T> = Result<T, Cow<'static, str>>;

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
const DATE: &str = "org.apache.kafka.connect.data.Date";
const TIME: &str = "org.apache.kafka.connect.data.Time";
const TIMESTAMP: &str = "org.apache.kafka.connect.data.Timestamp";
const DAY_MILLIS: i64 = 86_400_000;

pub fn check_default(schema: &Value, replaces: bool) -> Checked<()> {
    let Some(default) = schema.get("default") else { return Ok(()) };
    let present = convert(schema, Some(default), false, replaces)?;
    let valid = if present {
        kind(schema) != "struct"
            && validate(schema, Some(default), false, replaces, "value").is_ok()
    } else {
        optional(schema)
    };
    if valid { Ok(()) } else { Err("Invalid default value".into()) }
}

fn kind(schema: &Value) -> &str {
    schema.get("type").and_then(Value::as_str).unwrap_or_default()
}

fn optional(schema: &Value) -> bool {
    schema.get("optional").and_then(Value::as_bool).unwrap_or(false)
}

fn child<'v>(schema: &'v Value, key: &str) -> &'v Value {
    schema.get(key).unwrap_or(&Value::Null)
}

fn type_name(schema: &Value) -> &'static str {
    match kind(schema) {
        "boolean" => "BOOLEAN",
        "int8" => "INT8",
        "int16" => "INT16",
        "int32" => "INT32",
        "int64" => "INT64",
        "float" => "FLOAT32",
        "double" => "FLOAT64",
        "bytes" => "BYTES",
        "string" => "STRING",
        "array" => "ARRAY",
        "map" => "MAP",
        _ => "STRUCT",
    }
}

const fn node_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOLEAN",
        Value::Number(_) => "NUMBER",
        Value::String(_) => "STRING",
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
    }
}

fn has_default(schema: &Value, replaces: bool) -> bool {
    schema
        .get("default")
        .is_some_and(|default| matches!(convert(schema, Some(default), false, replaces), Ok(true)))
}

fn each(value: &Value, visit: impl FnMut(&Value) -> Checked<()>) -> Checked<()> {
    match value {
        Value::Array(items) => items.iter().try_for_each(visit),
        Value::Object(entries) => entries.values().try_for_each(visit),
        _ => Ok(()),
    }
}

fn convert(schema: &Value, value: Option<&Value>, defaults: bool, replaces: bool) -> Checked<bool> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        if defaults && has_default(schema, replaces) {
            return Ok(true);
        }
        if optional(schema) {
            return Ok(false);
        }
        return Err(format!("Invalid null value for required {} field", type_name(schema)).into());
    };
    if let Some(present) = logical(schema, value)? {
        return Ok(present);
    }
    match kind(schema) {
        "bytes" => match value {
            Value::String(text) => {
                decoded(text).map(|_| true).ok_or_else(|| "Invalid bytes field".into())
            }
            _ => Ok(false),
        },
        "string" => Ok(value.is_string()),
        "array" => {
            let items = child(schema, "items");
            each(value, |item| convert(items, Some(item), replaces, replaces).map(drop))?;
            Ok(true)
        }
        "map" => map(schema, value, replaces),
        "struct" => {
            let Value::Object(entries) = value else {
                let found = node_type(value);
                return Err(format!(
                    "Structs should be encoded as JSON objects, but found {found}"
                )
                .into());
            };
            let fields = schema.get("fields").and_then(Value::as_array).into_iter().flatten();
            for field in fields {
                let name = field.get("field").and_then(Value::as_str).unwrap_or_default();
                let value = entries.get(name);
                convert(field, value, replaces, replaces)?;
                validate(field, value, replaces, replaces, &format!("field: \"{name}\""))?;
            }
            Ok(true)
        }
        _ => Ok(true),
    }
}

fn map(schema: &Value, value: &Value, replaces: bool) -> Checked<bool> {
    let (keys, values) = (child(schema, "keys"), child(schema, "values"));
    if kind(keys) == "string" {
        let Value::Object(entries) = value else {
            let found = node_type(value);
            return Err(format!(
                "Maps with string fields should be encoded as JSON objects, but found {found}"
            )
            .into());
        };
        entries
            .values()
            .try_for_each(|item| convert(values, Some(item), replaces, replaces).map(drop))?;
        return Ok(true);
    }
    let Value::Array(entries) = value else {
        let found = node_type(value);
        return Err(format!(
            "Maps with non-string fields should be encoded as JSON array of tuples, but found {found}"
        )
        .into());
    };
    for entry in entries {
        let Value::Array(pair) = entry else {
            let found = node_type(entry);
            return Err(format!("Found invalid map entry instead of array tuple: {found}").into());
        };
        if pair.len() != 2 {
            let length = pair.len();
            return Err(
                format!("Found invalid map entry, expected length 2 but found :{length}").into()
            );
        }
        convert(keys, pair.first(), replaces, replaces)?;
        convert(values, pair.get(1), replaces, replaces)?;
    }
    Ok(true)
}

fn logical(schema: &Value, value: &Value) -> Checked<Option<bool>> {
    let int = || value.as_i64().and_then(|number| i32::try_from(number).ok());
    let found = node_type(value);
    Ok(Some(match schema.get("name").and_then(Value::as_str) {
        Some(DECIMAL) => match value {
            Value::Number(_) => true,
            Value::String(text) => {
                let scale = schema.get("parameters").and_then(|parameters| parameters.get("scale"));
                let scale = scale.and_then(Value::as_str).and_then(java_int::<i32>);
                let bytes = decoded(text).filter(|&length| length > 0);
                bytes.zip(scale).map(|_| true).ok_or("Invalid bytes for Decimal field")?
            }
            _ => {
                return Err(format!("Invalid type for Decimal, underlying representation should be numeric or bytes but was {found}").into());
            }
        },
        Some(DATE) => {
            int().ok_or_else(|| {
                format!("Invalid type for Date, underlying representation should be integer but was {found}")
            })?;
            true
        }
        Some(TIME) => {
            let millis = int().ok_or_else(|| {
                format!("Invalid type for Time, underlying representation should be integer but was {found}")
            })?;
            if !(0..=DAY_MILLIS).contains(&i64::from(millis)) {
                return Err("Time values must use number of milliseconds greater than 0 and less than 86400000".into());
            }
            true
        }
        Some(TIMESTAMP) => {
            if !(value.is_i64() || value.is_u64()) {
                return Err(format!("Invalid type for Timestamp, underlying representation should be integral but was {found}").into());
            }
            true
        }
        _ => return Ok(None),
    }))
}

fn validate(
    schema: &Value,
    value: Option<&Value>,
    defaults: bool,
    replaces: bool,
    location: &str,
) -> Checked<()> {
    let present = convert(schema, value, defaults, replaces)?;
    let Some(value) = value.filter(|value| !value.is_null()) else {
        if present || optional(schema) {
            return Ok(());
        }
        return Err(required(schema, location));
    };
    if !present {
        return if optional(schema) { Ok(()) } else { Err(required(schema, location)) };
    }
    if schema
        .get("name")
        .and_then(Value::as_str)
        .is_some_and(|name| [DECIMAL, DATE, TIME, TIMESTAMP].contains(&name))
    {
        return Ok(());
    }
    match kind(schema) {
        "array" => {
            let (items, at) = (child(schema, "items"), format!("element of array {location}"));
            each(value, |item| validate(items, Some(item), replaces, replaces, &at))
        }
        "map" => {
            let (keys, values) = (child(schema, "keys"), child(schema, "values"));
            let (key_at, value_at) =
                (format!("key of map {location}"), format!("value of map {location}"));
            match value {
                Value::Object(entries) => entries.values().try_for_each(|item| {
                    validate(values, Some(item), replaces, replaces, &value_at)
                }),
                Value::Array(entries) => entries.iter().try_for_each(|entry| {
                    validate(keys, entry.get(0), replaces, replaces, &key_at)?;
                    validate(values, entry.get(1), replaces, replaces, &value_at)
                }),
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

fn required(schema: &Value, location: &str) -> Cow<'static, str> {
    let kind = type_name(schema);
    format!("Invalid value: null used for required {location}, schema type: {kind}").into()
}

fn decoded(text: &str) -> Option<usize> {
    let sextet = |byte: u8| match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    let mut chars = text.chars();
    let mut next = || chars.next().map(|char| u8::try_from(char).ok().and_then(sextet).ok_or(char));
    let mut length = 0;
    loop {
        let first = loop {
            match next() {
                None => return Some(length),
                Some(Err(char)) if char <= ' ' => {}
                Some(first) => break first,
            }
        };
        first.ok()?;
        next()?.ok()?;
        match next()? {
            Ok(_) => {}
            Err('=') => {
                (next()? == Err('=')).then_some(())?;
                length += 1;
                continue;
            }
            Err(_) => return None,
        }
        length += match next()? {
            Ok(_) => 3,
            Err('=') => 2,
            Err(_) => return None,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::decoded;

    #[test]
    fn base64_is_read_like_jackson() {
        for (text, length) in [
            ("AA==", Some(1)),
            ("AA", None),
            ("A", None),
            ("AA=", None),
            (" AA==", Some(1)),
            ("AA== ", Some(1)),
            ("A A==", None),
            ("AA==AA==", Some(2)),
            ("a-_b", None),
            ("AAA=", Some(2)),
            ("", Some(0)),
            ("====", None),
            ("AB==", Some(1)),
            ("QUJD\nREVG", Some(6)),
            ("AA\n==", None),
            ("\tAA==", Some(1)),
            ("AAAA\0", Some(3)),
            ("AAé=", None),
        ] {
            assert_eq!(decoded(text), length, "{text:?}");
        }
    }
}
