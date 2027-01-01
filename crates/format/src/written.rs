use std::fmt::Write as _;

use rivule_core::{JavaBuffer, JavaReal};
use serde_avro_fast::schema::{Record, RecordField, RegularType, SchemaMut, SchemaNode};
use serde_json::{Map, Value};

use super::Error;

#[derive(Debug)]
pub struct Written {
    source: SchemaMut,
    target: SchemaMut,
    text: Box<str>,
}

#[derive(Clone, Copy)]
struct Pair<'s> {
    local: &'s [SchemaNode],
    written: &'s [SchemaNode],
}

#[derive(Clone, Copy)]
struct Datum {
    node: usize,
    at: usize,
}

enum Problem {
    Cast { datum: Datum, expected: usize },
    Null { expected: usize },
    NotEnum { datum: Datum, expected: usize },
}

enum Step {
    Field { record: usize, index: usize },
    Item(u64),
    Key(usize),
    Branch(usize),
}

enum Fault {
    Traced(Box<(Problem, Vec<Step>)>),
    Union { union: usize, datum: Datum },
    Field { record: usize, index: usize, datum: Datum },
    Index { index: usize, length: usize },
    Broken,
}

impl Fault {
    fn traced(problem: Problem) -> Self {
        Self::Traced(Box::new((problem, Vec::new())))
    }

    fn step(mut self, step: Step) -> Self {
        if let Self::Traced(traced) = &mut self {
            traced.1.push(step);
        }
        self
    }

    fn in_field(self, record: usize, index: usize, datum: Datum) -> Self {
        match self {
            Self::Union { .. } | Self::Field { .. } => Self::Field { record, index, datum },
            other => other.step(Step::Field { record, index }),
        }
    }
}

impl Written {
    pub fn new(source: SchemaMut, target: SchemaMut, text: &str) -> Option<Self> {
        let pair = Pair { local: source.nodes(), written: target.nodes() };
        (!pair.same(0, 0)).then(|| Self { source, target, text: text.into() })
    }

    pub fn rewrite(&self, out: &mut Vec<u8>, start: usize) -> Result<(), Error> {
        let pair = Pair { local: self.source.nodes(), written: self.target.nodes() };
        let end = out.len();
        let mut at = start;
        let copied = pair.copy(0, 0, out, &mut at);
        let copied = copied.and_then(|()| (at == end).then_some(()).ok_or(Fault::Broken));
        match copied {
            Ok(()) => {
                out.copy_within(end.., start);
                out.truncate(out.len() - (end - start));
                Ok(())
            }
            Err(fault) => {
                let message = self.message(pair, fault, &out[..end]);
                out.truncate(start);
                Err(Error::Written(message.into()))
            }
        }
    }

    fn message(&self, pair: Pair<'_>, fault: Fault, bytes: &[u8]) -> String {
        let mut text = String::new();
        let shown = match fault {
            Fault::Traced(traced) => {
                let (problem, steps) = *traced;
                let shown = match problem {
                    Problem::Cast { datum, expected } => write!(
                        text,
                        "java.lang.ClassCastException: value {} cannot be cast to expected type {}",
                        pair.described(datum, bytes),
                        pair.describe(expected)
                    ),
                    Problem::Null { expected } => write!(
                        text,
                        "java.lang.NullPointerException: null value for (non-nullable) {}",
                        pair.describe(expected)
                    ),
                    Problem::NotEnum { datum, expected } => write!(
                        text,
                        "org.apache.avro.AvroTypeException: value {} is not a {}",
                        pair.described(datum, bytes),
                        pair.describe(expected)
                    ),
                };
                if !steps.is_empty() {
                    text.push_str(" at ");
                    text.push_str(&pair.describe(0));
                }
                for step in steps.iter().rev() {
                    pair.trace(step, bytes, &mut text);
                }
                shown
            }
            Fault::Union { union, datum } => {
                let schema = if union == 0 { self.root_json() } else { pair.json(union) };
                write!(
                    text,
                    "org.apache.avro.UnresolvedUnionException: Not in union {schema}: {}",
                    pair.plain(datum, bytes)
                )
            }
            Fault::Field { record, index, datum } => {
                let field = pair.field(record, index);
                let schema = self.field_json(pair, record, index);
                write!(
                    text,
                    "org.apache.avro.UnresolvedUnionException: Not in union {schema}: {} (field={})",
                    pair.plain(datum, bytes),
                    field.map_or("", |field| &field.name)
                )
            }
            Fault::Index { index, length } => write!(
                text,
                "java.lang.ArrayIndexOutOfBoundsException: Index {index} out of bounds for length {length}"
            ),
            Fault::Broken => write!(text, "the Avro value could not be read back"),
        };
        if shown.is_err() {
            text.clear();
        }
        text
    }

    fn root_json(&self) -> String {
        let Ok(root) = serde_json::from_str::<Value>(&self.text) else {
            return self.text.to_string();
        };
        let mut text = String::new();
        printed(&root, "", "", &mut text);
        text
    }

    fn field_json(&self, pair: Pair<'_>, record: usize, index: usize) -> String {
        let found = pair.written.get(record).and_then(|node| match &node.type_ {
            RegularType::Record(record) => Some(record.name.fully_qualified_name()),
            _ => None,
        });
        let root = serde_json::from_str::<Value>(&self.text).ok();
        let field = root.as_ref().zip(found).and_then(|(root, full)| {
            let (record, space) = record_json(root, "", full)?;
            Some((record.get("fields")?.get(index)?.get("type")?, space))
        });
        match (field, pair.field(record, index)) {
            (Some((field, space)), _) => {
                let mut text = String::new();
                printed(field, &space, "", &mut text);
                text
            }
            (None, Some(field)) => pair.json(field.type_.idx()),
            (None, None) => String::new(),
        }
    }
}

fn qualify(object: &Map<String, Value>, space: &str) -> (String, String) {
    let name = object.get("name").and_then(Value::as_str).unwrap_or_default();
    let own = object.get("namespace").and_then(Value::as_str).unwrap_or(space);
    match name.rsplit_once('.') {
        Some((space, _)) => (space.to_owned(), name.to_owned()),
        None if own.is_empty() => (String::new(), name.to_owned()),
        None => (own.to_owned(), format!("{own}.{name}")),
    }
}

fn record_json<'v>(node: &'v Value, space: &str, full: &str) -> Option<(&'v Value, String)> {
    match node {
        Value::Array(items) => items.iter().find_map(|item| record_json(item, space, full)),
        Value::Object(object) => {
            let (space, qualified) = if object.contains_key("name") {
                qualify(object, space)
            } else {
                (space.to_owned(), String::new())
            };
            let fields = object.get("fields").and_then(Value::as_array);
            if fields.is_some() && qualified == full {
                return Some((node, space));
            }
            let fields = fields.into_iter().flatten().filter_map(|field| field.get("type"));
            ["type", "items", "values"]
                .into_iter()
                .filter_map(|key| object.get(key))
                .chain(fields)
                .find_map(|inner| record_json(inner, &space, full))
        }
        _ => None,
    }
}

fn printed(node: &Value, space: &str, shown: &str, text: &mut String) {
    let object = match node {
        Value::Object(object) => object,
        Value::Array(items) => {
            text.push('[');
            for (at, item) in items.iter().enumerate() {
                if at > 0 {
                    text.push(',');
                }
                printed(item, space, shown, text);
            }
            text.push(']');
            return;
        }
        other => {
            text.push_str(&other.to_string());
            return;
        }
    };
    let named = object.contains_key("name");
    let (space, full) =
        if named { qualify(object, space) } else { (space.to_owned(), String::new()) };
    let inner = if named { space.as_str() } else { shown };
    text.push('{');
    let mut first = true;
    let mut put = |key: &str, text: &mut String| {
        if !first {
            text.push(',');
        }
        first = false;
        text.push_str(&Value::from(key).to_string());
        text.push(':');
    };
    for (key, value) in object {
        match key.as_str() {
            "namespace" if named => {}
            "name" if named => {
                put(key, text);
                let short = full.rsplit_once('.').map_or(full.as_str(), |(_, name)| name);
                text.push_str(&Value::from(short).to_string());
                if !space.is_empty() && space != shown {
                    put("namespace", text);
                    text.push_str(&Value::from(space.as_str()).to_string());
                }
            }
            "fields" => {
                put(key, text);
                text.push('[');
                for (at, field) in value.as_array().into_iter().flatten().enumerate() {
                    if at > 0 {
                        text.push(',');
                    }
                    printed_field(field, &space, inner, text);
                }
                text.push(']');
            }
            "type" | "items" | "values" => {
                put(key, text);
                printed(value, &space, inner, text);
            }
            _ => {
                put(key, text);
                text.push_str(&value.to_string());
            }
        }
    }
    text.push('}');
}

fn printed_field(field: &Value, space: &str, shown: &str, text: &mut String) {
    let Value::Object(object) = field else {
        text.push_str(&field.to_string());
        return;
    };
    text.push('{');
    for (at, (key, value)) in object.iter().enumerate() {
        if at > 0 {
            text.push(',');
        }
        text.push_str(&Value::from(key.as_str()).to_string());
        text.push(':');
        if key == "type" {
            printed(value, space, shown, text);
        } else {
            text.push_str(&value.to_string());
        }
    }
    text.push('}');
}

fn read_long(bytes: &[u8], at: &mut usize) -> Result<i64, Fault> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*at).ok_or(Fault::Broken)?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
    }
    Err(Fault::Broken)
}

fn put_long(out: &mut Vec<u8>, value: i64) {
    let mut rest = ((value << 1) ^ (value >> 63)) as u64;
    while rest > 0x7f {
        out.push((rest & 0x7f) as u8 | 0x80);
        rest >>= 7;
    }
    out.push(rest as u8);
}

fn read<const N: usize>(bytes: &[u8], at: &mut usize) -> Result<[u8; N], Fault> {
    let part = bytes.get(*at..*at + N).and_then(|part| part.try_into().ok());
    *at += N;
    part.ok_or(Fault::Broken)
}

fn span(bytes: &[u8], at: &mut usize) -> Result<std::ops::Range<usize>, Fault> {
    let length = usize::try_from(read_long(bytes, at)?).map_err(|_| Fault::Broken)?;
    let start = *at;
    *at += length;
    if *at > bytes.len() {
        return Err(Fault::Broken);
    }
    Ok(start..*at)
}

fn block(bytes: &[u8], at: &mut usize) -> Result<u64, Fault> {
    let count = read_long(bytes, at)?;
    if count < 0 {
        read_long(bytes, at)?;
    }
    Ok(count.unsigned_abs())
}

#[derive(Clone, Copy)]
enum Number {
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
}

impl Number {
    const fn int(self) -> i32 {
        match self {
            Self::Int(value) => value,
            Self::Long(value) => value as i32,
            Self::Float(value) => value as i32,
            Self::Double(value) => value as i32,
        }
    }

    const fn long(self) -> i64 {
        match self {
            Self::Int(value) => value as i64,
            Self::Long(value) => value,
            Self::Float(value) => value as i64,
            Self::Double(value) => value as i64,
        }
    }

    const fn float(self) -> f32 {
        match self {
            Self::Int(value) => value as f32,
            Self::Long(value) => value as f32,
            Self::Float(value) => value,
            Self::Double(value) => value as f32,
        }
    }

    const fn double(self) -> f64 {
        match self {
            Self::Int(value) => value as f64,
            Self::Long(value) => value as f64,
            Self::Float(value) => value as f64,
            Self::Double(value) => value,
        }
    }
}

const fn kind_name(kind: &RegularType) -> &'static str {
    match kind {
        RegularType::Null => "null",
        RegularType::Boolean => "boolean",
        RegularType::Int => "int",
        RegularType::Long => "long",
        RegularType::Float => "float",
        RegularType::Double => "double",
        RegularType::Bytes => "bytes",
        RegularType::String => "string",
        RegularType::Array(_) => "array",
        RegularType::Map(_) => "map",
        RegularType::Union(_) => "union",
        RegularType::Record(_) => "record",
        RegularType::Enum(_) => "enum",
        RegularType::Fixed(_) => "fixed",
    }
}

fn full_name(kind: &RegularType) -> &str {
    kind.name().map_or_else(|| kind_name(kind), |name| name.fully_qualified_name())
}

fn short_name(kind: &RegularType) -> &str {
    kind.name().map_or_else(|| kind_name(kind), |name| name.name())
}

const fn class(kind: &RegularType) -> &'static str {
    match kind {
        RegularType::Boolean => "java.lang.Boolean",
        RegularType::Int => "java.lang.Integer",
        RegularType::Long => "java.lang.Long",
        RegularType::Float => "java.lang.Float",
        RegularType::Double => "java.lang.Double",
        RegularType::String => "java.lang.String",
        RegularType::Bytes => "java.nio.HeapByteBuffer",
        RegularType::Array(_) => "java.util.ArrayList",
        RegularType::Map(_) => "java.util.HashMap",
        _ => "org.apache.avro.generic.GenericData$Record",
    }
}

fn escaped(text: &mut String, chars: impl Iterator<Item = char>) -> Option<()> {
    for char in chars {
        match char {
            '"' => text.push_str("\\\""),
            '\\' => text.push_str("\\\\"),
            '\u{8}' => text.push_str("\\b"),
            '\u{c}' => text.push_str("\\f"),
            '\n' => text.push_str("\\n"),
            '\r' => text.push_str("\\r"),
            '\t' => text.push_str("\\t"),
            '\0'..='\u{1f}' | '\u{7f}'..='\u{9f}' | '\u{2000}'..='\u{20ff}' => {
                write!(text, "\\u{:04X}", u32::from(char)).ok()?;
            }
            other => text.push(other),
        }
    }
    Some(())
}

impl<'s> Pair<'s> {
    fn source(self, key: usize) -> Result<&'s RegularType, Fault> {
        self.local.get(key).map(|node| &node.type_).ok_or(Fault::Broken)
    }

    fn target(self, key: usize) -> Result<&'s RegularType, Fault> {
        self.written.get(key).map(|node| &node.type_).ok_or(Fault::Broken)
    }

    fn same(self, from: usize, to: usize) -> bool {
        let (Ok(source), Ok(target)) = (self.source(from), self.target(to)) else {
            return false;
        };
        match (source, target) {
            (RegularType::Array(own), RegularType::Array(other)) => {
                self.same(own.items.idx(), other.items.idx())
            }
            (RegularType::Map(own), RegularType::Map(other)) => {
                self.same(own.values.idx(), other.values.idx())
            }
            (RegularType::Union(own), RegularType::Union(other)) => {
                own.variants.len() == other.variants.len()
                    && own.variants.iter().zip(&other.variants).all(|(own, other)| {
                        let names = self.source(own.idx()).ok().map(full_name)
                            == self.target(other.idx()).ok().map(full_name);
                        names && self.same(own.idx(), other.idx())
                    })
            }
            (RegularType::Record(own), RegularType::Record(other)) => {
                own.fields.len() == other.fields.len()
                    && own
                        .fields
                        .iter()
                        .zip(&other.fields)
                        .all(|(own, other)| self.same(own.type_.idx(), other.type_.idx()))
            }
            (RegularType::Enum(_) | RegularType::Fixed(_), _)
            | (_, RegularType::Enum(_) | RegularType::Fixed(_)) => false,
            (own, other) => std::mem::discriminant(own) == std::mem::discriminant(other),
        }
    }

    fn resolve(self, from: usize, bytes: &[u8], at: &mut usize) -> Result<usize, Fault> {
        match self.source(from)? {
            RegularType::Union(union) => {
                let index = usize::try_from(read_long(bytes, at)?).map_err(|_| Fault::Broken)?;
                union.variants.get(index).map(|variant| variant.idx()).ok_or(Fault::Broken)
            }
            _ => Ok(from),
        }
    }

    fn number(
        self,
        source: &RegularType,
        bytes: &[u8],
        at: &mut usize,
    ) -> Result<Option<Number>, Fault> {
        Ok(Some(match source {
            RegularType::Int => Number::Int(read_long(bytes, at)? as i32),
            RegularType::Long => Number::Long(read_long(bytes, at)?),
            RegularType::Float => Number::Float(f32::from_le_bytes(read(bytes, at)?)),
            RegularType::Double => Number::Double(f64::from_le_bytes(read(bytes, at)?)),
            _ => return Ok(None),
        }))
    }

    fn copy(self, from: usize, to: usize, out: &mut Vec<u8>, at: &mut usize) -> Result<(), Fault> {
        let from = self.resolve(from, out, at)?;
        let datum = Datum { node: from, at: *at };
        let source = self.source(from)?;
        let target = self.target(to)?;
        let cast = || Fault::traced(Problem::Cast { datum, expected: to });
        match target {
            RegularType::Null => return self.skip(from, out, at),
            RegularType::Union(union) => {
                let name = full_name(source);
                let found = union.variants.iter().enumerate().find(|(_, variant)| {
                    self.target(variant.idx()).is_ok_and(|kind| full_name(kind) == name)
                });
                let Some((index, branch)) = found else {
                    return Err(Fault::Union { union: to, datum });
                };
                put_long(out, index as i64);
                return self
                    .copy(from, branch.idx(), out, at)
                    .map_err(|fault| fault.step(Step::Branch(branch.idx())));
            }
            RegularType::Enum(_) => {
                return Err(Fault::traced(Problem::NotEnum { datum, expected: to }));
            }
            RegularType::Record(record) if record.fields.is_empty() => {
                return self.skip(from, out, at);
            }
            _ if matches!(source, RegularType::Null) => {
                return Err(Fault::traced(Problem::Null { expected: to }));
            }
            _ => {}
        }
        match (source, target) {
            (RegularType::Record(own), RegularType::Record(record)) => {
                self.fields(own, record, to, out, at)
            }
            (RegularType::Array(own), RegularType::Array(array)) => {
                let mut item = 0;
                loop {
                    let count = block(out, at)?;
                    put_long(out, count as i64);
                    if count == 0 {
                        return Ok(());
                    }
                    for _ in 0..count {
                        self.copy(own.items.idx(), array.items.idx(), out, at)
                            .map_err(|fault| fault.step(Step::Item(item)))?;
                        item += 1;
                    }
                }
            }
            (RegularType::Map(own), RegularType::Map(map)) => loop {
                let count = block(out, at)?;
                put_long(out, count as i64);
                if count == 0 {
                    return Ok(());
                }
                for _ in 0..count {
                    let key = *at;
                    let range = span(out, at)?;
                    put_long(out, range.len() as i64);
                    out.extend_from_within(range);
                    self.copy(own.values.idx(), map.values.idx(), out, at)
                        .map_err(|fault| fault.step(Step::Key(key)))?;
                }
            },
            (RegularType::String, RegularType::String)
            | (RegularType::Bytes, RegularType::Bytes) => {
                let range = span(out, at)?;
                put_long(out, range.len() as i64);
                out.extend_from_within(range);
                Ok(())
            }
            (RegularType::Boolean, RegularType::Boolean) => {
                let [flag] = read(out, at)?;
                out.push(flag);
                Ok(())
            }
            (
                _,
                RegularType::Int | RegularType::Long | RegularType::Float | RegularType::Double,
            ) => {
                let number = self.number(source, out, at)?.ok_or_else(cast)?;
                match target {
                    RegularType::Int => put_long(out, number.int().into()),
                    RegularType::Long => put_long(out, number.long()),
                    RegularType::Float => out.extend(number.float().to_le_bytes()),
                    _ => out.extend(number.double().to_le_bytes()),
                }
                Ok(())
            }
            _ => Err(cast()),
        }
    }

    fn fields(
        self,
        own: &Record,
        record: &Record,
        to: usize,
        out: &mut Vec<u8>,
        at: &mut usize,
    ) -> Result<(), Fault> {
        for (index, field) in record.fields.iter().enumerate() {
            let length = own.fields.len();
            let mine = own.fields.get(index).ok_or(Fault::Index { index, length })?;
            let datum = Datum { node: mine.type_.idx(), at: *at };
            self.copy(mine.type_.idx(), field.type_.idx(), out, at)
                .map_err(|fault| fault.in_field(to, index, datum))?;
        }
        for mine in own.fields.iter().skip(record.fields.len()) {
            self.skip(mine.type_.idx(), out, at)?;
        }
        Ok(())
    }

    fn skip(self, from: usize, bytes: &[u8], at: &mut usize) -> Result<(), Fault> {
        let from = self.resolve(from, bytes, at)?;
        match self.source(from)? {
            RegularType::Null | RegularType::Union(_) => {}
            RegularType::Boolean => *at += 1,
            RegularType::Int | RegularType::Long | RegularType::Enum(_) => {
                read_long(bytes, at)?;
            }
            RegularType::Float => *at += 4,
            RegularType::Double => *at += 8,
            RegularType::Fixed(fixed) => *at += fixed.size,
            RegularType::Bytes | RegularType::String => {
                span(bytes, at)?;
            }
            RegularType::Array(array) => {
                while let count @ 1.. = block(bytes, at)? {
                    for _ in 0..count {
                        self.skip(array.items.idx(), bytes, at)?;
                    }
                }
            }
            RegularType::Map(map) => {
                while let count @ 1.. = block(bytes, at)? {
                    for _ in 0..count {
                        span(bytes, at)?;
                        self.skip(map.values.idx(), bytes, at)?;
                    }
                }
            }
            RegularType::Record(record) => {
                for field in &record.fields {
                    self.skip(field.type_.idx(), bytes, at)?;
                }
            }
        }
        Ok(())
    }

    fn field(self, record: usize, index: usize) -> Option<&'s RecordField> {
        match self.target(record).ok()? {
            RegularType::Record(record) => record.fields.get(index),
            _ => None,
        }
    }

    fn describe(self, to: usize) -> String {
        match self.target(to) {
            Ok(RegularType::Union(union)) => {
                let branches: Vec<_> =
                    union.variants.iter().map(|variant| self.describe(variant.idx())).collect();
                format!("[{}]", branches.join(", "))
            }
            Ok(RegularType::Map(map)) => {
                format!("Map<String, {}>", self.describe(map.values.idx()))
            }
            Ok(RegularType::Array(array)) => format!("List<{}>", self.describe(array.items.idx())),
            Ok(kind) => short_name(kind).to_owned(),
            Err(_) => String::new(),
        }
    }

    fn json(self, to: usize) -> String {
        match self.target(to) {
            Ok(RegularType::Union(union)) => {
                let branches: Vec<_> =
                    union.variants.iter().map(|variant| self.json(variant.idx())).collect();
                format!("[{}]", branches.join(","))
            }
            Ok(RegularType::Map(map)) => {
                format!(r#"{{"type":"map","values":{}}}"#, self.json(map.values.idx()))
            }
            Ok(RegularType::Array(array)) => {
                format!(r#"{{"type":"array","items":{}}}"#, self.json(array.items.idx()))
            }
            Ok(kind) => Value::from(full_name(kind)).to_string(),
            Err(_) => String::new(),
        }
    }

    fn trace(self, step: &Step, bytes: &[u8], text: &mut String) {
        match *step {
            Step::Field { record, index } => {
                if let Some(field) = self.field(record, index) {
                    text.push('.');
                    text.push_str(&field.name);
                }
            }
            Step::Item(item) => {
                let _ = write!(text, "[{item}]");
            }
            Step::Key(mut at) => {
                if let Ok(range) = span(bytes, &mut at) {
                    let key = String::from_utf8_lossy(&bytes[range]);
                    let _ = write!(text, "[\"{key}\"]");
                }
            }
            Step::Branch(to) => {
                if let Ok(kind) = self.target(to) {
                    let _ = write!(text, "[{}]", short_name(kind));
                }
            }
        }
    }

    fn described(self, datum: Datum, bytes: &[u8]) -> String {
        let mut at = datum.at;
        let Ok(node) = self.resolve(datum.node, bytes, &mut at) else { return String::new() };
        match self.source(node) {
            Ok(RegularType::Null) => "null".to_owned(),
            Ok(kind) => format!("{} (a {})", self.plain(Datum { node, at }, bytes), class(kind)),
            Err(_) => String::new(),
        }
    }

    fn plain(self, datum: Datum, bytes: &[u8]) -> String {
        let mut text = String::new();
        let mut at = datum.at;
        if self.show(datum.node, bytes, &mut at, false, &mut text).is_none() {
            text.clear();
        }
        text
    }

    fn show(
        self,
        from: usize,
        bytes: &[u8],
        at: &mut usize,
        json: bool,
        text: &mut String,
    ) -> Option<()> {
        let from = self.resolve(from, bytes, at).ok()?;
        let source = self.source(from).ok()?;
        match source {
            RegularType::Null => text.push_str("null"),
            RegularType::Boolean => {
                let [flag] = read(bytes, at).ok()?;
                text.push_str(if flag == 0 { "false" } else { "true" });
            }
            RegularType::String | RegularType::Bytes => {
                let part = &bytes[span(bytes, at).ok()?];
                match (json, source) {
                    (false, RegularType::Bytes) => {
                        write!(text, "{}", JavaBuffer(part.len())).ok()?;
                    }
                    (false, _) => text.push_str(&String::from_utf8_lossy(part)),
                    (true, RegularType::Bytes) => {
                        text.push('"');
                        escaped(text, part.iter().map(|&byte| char::from(byte)))?;
                        text.push('"');
                    }
                    (true, _) => {
                        text.push('"');
                        escaped(text, String::from_utf8_lossy(part).chars())?;
                        text.push('"');
                    }
                }
            }
            RegularType::Array(array) => {
                text.push('[');
                let mut first = true;
                while let count @ 1.. = block(bytes, at).ok()? {
                    for _ in 0..count {
                        if !first {
                            text.push_str(", ");
                        }
                        first = false;
                        self.show(array.items.idx(), bytes, at, json, text)?;
                    }
                }
                text.push(']');
            }
            RegularType::Map(map) => {
                text.push('{');
                let mut first = true;
                while let count @ 1.. = block(bytes, at).ok()? {
                    for _ in 0..count {
                        if !first {
                            text.push_str(", ");
                        }
                        first = false;
                        let key = String::from_utf8_lossy(&bytes[span(bytes, at).ok()?]);
                        if json {
                            text.push('"');
                            escaped(text, key.chars())?;
                            text.push_str("\": ");
                        } else {
                            text.push_str(&key);
                            text.push('=');
                        }
                        self.show(map.values.idx(), bytes, at, json, text)?;
                    }
                }
                text.push('}');
            }
            RegularType::Record(record) => {
                text.push('{');
                for (index, field) in record.fields.iter().enumerate() {
                    if index > 0 {
                        text.push_str(", ");
                    }
                    text.push('"');
                    escaped(text, field.name.chars())?;
                    text.push_str("\": ");
                    self.show(field.type_.idx(), bytes, at, true, text)?;
                }
                text.push('}');
            }
            other => match self.number(other, bytes, at).ok()?? {
                Number::Int(value) => write!(text, "{value}").ok()?,
                Number::Long(value) => write!(text, "{value}").ok()?,
                Number::Float(value) if json && !value.is_finite() => {
                    write!(text, "\"{}\"", JavaReal(value)).ok()?;
                }
                Number::Double(value) if json && !value.is_finite() => {
                    write!(text, "\"{}\"", JavaReal(value)).ok()?;
                }
                Number::Float(value) => write!(text, "{}", JavaReal(value)).ok()?,
                Number::Double(value) => write!(text, "{}", JavaReal(value)).ok()?,
            },
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::fmt::Write as _;

    use allocation_counter::measure;
    use serde_json::Value;

    use super::Written;
    use crate::Error;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().fold(String::new(), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .filter_map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok())
            .collect()
    }

    #[test]
    fn registry_schemas_are_written_by_position_like_java() -> Result<(), Box<dyn StdError>> {
        let data: Value = serde_json::from_str(include_str!("../data/written.json"))?;
        for case in data["cases"].as_array().into_iter().flatten() {
            let name = case["name"].as_str().unwrap_or_default();
            let local = &data["locals"][case["local"].as_str().unwrap_or_default()];
            let input = unhex(local["bytes"].as_str().unwrap_or_default());
            let target = case["schema"].to_string();
            let written =
                Written::new(local["schema"].to_string().parse()?, target.parse()?, &target);
            let mut out = vec![9];
            out.extend_from_slice(&input);
            let result = written.as_ref().map_or(Ok(()), |written| written.rewrite(&mut out, 1));
            match (case["bytes"].as_str(), result) {
                (Some(expected), Ok(())) => {
                    assert_eq!(hex(&out[1..]), expected, "{name}");
                    assert_eq!(out[0], 9, "{name}");
                    assert_eq!(written.is_none(), out[1..] == input, "{name}");
                }
                (None, Err(Error::Written(message))) => {
                    assert_eq!(Some(&*message), case["error"].as_str(), "{name}");
                }
                (_, other) => panic!("{name}: {other:?}"),
            }
        }
        Ok(())
    }

    #[test]
    fn rewriting_allocates_nothing() -> Result<(), Box<dyn StdError>> {
        let local = r#"{"type":"record","name":"V","fields":[{"name":"a","type":"long"},{"name":"b","type":{"type":"map","values":["null","string"]}}]}"#;
        let target = r#"{"type":"record","name":"W","fields":[{"name":"x","type":"int"},{"name":"y","type":{"type":"map","values":["string","null"]}}]}"#;
        let written = Written::new(local.parse()?, target.parse()?, target).ok_or("identical")?;
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(&unhex("80f882ad1604026102026202620000"));
        let mut result = Ok(());
        let counted = measure(|| result = written.rewrite(&mut out, 0));
        result?;
        assert_eq!(counted.count_total, 0);
        assert_eq!(hex(&out), "ff87fdd20904026100026202620200");
        Ok(())
    }
}
