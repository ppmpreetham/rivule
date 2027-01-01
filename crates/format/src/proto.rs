use std::fmt::{Display, Formatter, Result as Formatted};
use std::str::FromStr;

use rivule_core::{Field, Schema, Type, deep};
use smallvec::SmallVec;

use super::{DECIMAL, Error};

const WRAPPERS: &str = include_str!("wrappers.proto");

type Imports = SmallVec<[&'static str; 4]>;

#[derive(Debug)]
pub struct Message {
    pub name: Box<str>,
    package: Box<str>,
    pub fields: Box<[Slot]>,
}

#[derive(Debug)]
pub struct Slot {
    pub name: Box<str>,
    pub tag: u32,
    pub repeated: bool,
    pub kind: Kind,
}

#[derive(Debug)]
pub enum Kind {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    String,
    Bytes,
    Decimal { precision: u32, scale: i32 },
    Moment(Moment),
    Entry(Box<str>),
    Message(Message),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    Date,
    TimeOfDay,
    Timestamp,
}

impl Moment {
    fn new(name: Option<&str>) -> Option<Self> {
        match name? {
            "org.apache.kafka.connect.data.Date" => Some(Self::Date),
            "org.apache.kafka.connect.data.Time" => Some(Self::TimeOfDay),
            "org.apache.kafka.connect.data.Timestamp" => Some(Self::Timestamp),
            _ => None,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Date => "google.type.Date",
            Self::TimeOfDay => "google.type.TimeOfDay",
            Self::Timestamp => "google.protobuf.Timestamp",
        }
    }
}

#[derive(Default)]
struct Names {
    entries: u32,
    messages: Vec<Box<str>>,
}

#[derive(Debug)]
pub enum Root {
    Record(Message),
    Wrapper(Slot),
}

impl TryFrom<&Schema<'_>> for Root {
    type Error = Error;

    fn try_from(schema: &Schema<'_>) -> Result<Self, Error> {
        let names = &mut Names::default();
        Ok(match schema.r#type {
            Type::Struct => Self::Record(Message::new(schema, names)?),
            Type::Map => return Err(Error::ProtobufSchema("a bare map")),
            _ => Self::Wrapper(Slot {
                name: "value".into(),
                tag: 1,
                repeated: false,
                kind: Kind::new(schema, names)?,
            }),
        })
    }
}

impl Root {
    pub const fn index(&self) -> &'static [u8] {
        match self {
            Self::Record(_) => &[0],
            Self::Wrapper(slot) => match slot.kind {
                Kind::Double | Kind::Decimal { .. } | Kind::Moment(_) => &[0],
                Kind::Float => &[2, 2],
                Kind::Int64 => &[2, 4],
                Kind::Int8 | Kind::Int16 | Kind::Int32 => &[2, 8],
                Kind::Bool => &[2, 12],
                Kind::String => &[2, 14],
                Kind::Bytes | Kind::Entry(_) | Kind::Message(_) => &[2, 16],
            },
        }
    }
}

impl Message {
    fn new(schema: &Schema<'_>, names: &mut Names) -> Result<Self, Error> {
        let full = schema.name.as_deref().unwrap_or_default();
        let (package, name) = full.rsplit_once('.').unwrap_or(("", full));
        let seen = names.messages.iter().any(|seen| **seen == *full);
        let entries = names.entries;
        if !seen {
            names.messages.push(full.into());
        }
        let fields = deep(|| {
            (1..)
                .zip(schema.fields.iter().flatten())
                .map(|(tag, field)| Slot::new(tag, field, names))
                .collect::<Result<_, _>>()
        })?;
        if seen {
            names.entries = entries;
        }
        Ok(Self { name: name.into(), package: package.into(), fields })
    }
}

impl Slot {
    fn new(tag: u32, field: &Field<'_>, names: &mut Names) -> Result<Self, Error> {
        let schema = field.schema.as_ref();
        let mut kind = Kind::new(schema.items.as_deref().unwrap_or(schema), names)?;
        if let Kind::Message(message) = &mut kind
            && *message.name == *field.name
        {
            message.name = format!("{}Message", message.name).into();
        }
        let repeated = matches!(schema.r#type, Type::Array | Type::Map);
        Ok(Self { name: field.name.as_ref().into(), tag, repeated, kind })
    }
}

fn parameter<T: FromStr>(schema: &Schema<'_>, key: &str) -> Option<T> {
    schema.parameters.get(key).and_then(|text| text.parse().ok())
}

impl Kind {
    fn new(schema: &Schema<'_>, names: &mut Names) -> Result<Self, Error> {
        if let Some(moment) = Moment::new(schema.name.as_deref()) {
            return Ok(Self::Moment(moment));
        }
        Ok(match schema.r#type {
            Type::Boolean => Self::Bool,
            Type::Int8 => Self::Int8,
            Type::Int16 => Self::Int16,
            Type::Int32 => Self::Int32,
            Type::Int64 => Self::Int64,
            Type::Float => Self::Float,
            Type::Double => Self::Double,
            Type::String => Self::String,
            Type::Bytes if schema.name.as_deref() == Some(DECIMAL) => Self::Decimal {
                precision: parameter(schema, "connect.decimal.precision").unwrap_or(0),
                scale: parameter(schema, "scale").unwrap_or(0),
            },
            Type::Bytes => Self::Bytes,
            Type::Array => return Err(Error::ProtobufSchema("an array in an array")),
            Type::Map => {
                names.entries += 1;
                let name = format!("ConnectDefault{}Entry", names.entries).into_boxed_str();
                let (Some(keys), Some(values)) = (schema.keys.as_deref(), schema.values.as_deref())
                else {
                    return Ok(Self::Entry(name));
                };
                if keys.r#type == Type::String {
                    return Ok(Self::Entry(name));
                }
                let mut slot = |name: &str, tag, schema| {
                    Ok::<_, Error>(Slot {
                        name: name.into(),
                        tag,
                        repeated: false,
                        kind: Self::new(schema, names)?,
                    })
                };
                let fields = Box::new([slot("key", 1, keys)?, slot("value", 2, values)?]);
                Self::Message(Message { name, package: "".into(), fields })
            }
            Type::Struct => Self::Message(Message::new(schema, names)?),
        })
    }

    fn name(&self) -> &str {
        match self {
            Self::Bool => "bool",
            Self::Int8 | Self::Int16 | Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::Float => "float",
            Self::Double => "double",
            Self::String => "string",
            Self::Bytes => "bytes",
            Self::Decimal { .. } => "confluent.type.Decimal",
            Self::Moment(moment) => moment.name(),
            Self::Entry(name) => name,
            Self::Message(message) => &message.name,
        }
    }

    fn imports(&self, found: &mut Imports) {
        let import = match self {
            Self::Decimal { .. } => "confluent/type/decimal.proto",
            Self::Moment(Moment::Date) => "google/type/date.proto",
            Self::Moment(Moment::TimeOfDay) => "google/type/timeofday.proto",
            Self::Moment(Moment::Timestamp) => "google/protobuf/timestamp.proto",
            Self::Message(message) => return deep(|| message.imports(found)),
            _ => return,
        };
        if !found.contains(&import) {
            found.push(import);
        }
    }
}

impl Message {
    fn imports(&self, found: &mut Imports) {
        self.fields.iter().for_each(|field| field.kind.imports(found));
    }

    fn write(&self, f: &mut Formatter<'_>, depth: usize) -> Formatted {
        let pad = depth * 2;
        if self.fields.is_empty() {
            return writeln!(f, "{:pad$}message {} {{}}", "", self.name);
        }
        writeln!(f, "{:pad$}message {} {{", "", self.name)?;
        self.fields.iter().try_for_each(|field| field.write(f, pad + 2))?;
        for (index, field) in self.fields.iter().enumerate() {
            let first =
                !self.fields[..index].iter().any(|seen| seen.kind.name() == field.kind.name());
            match &field.kind {
                Kind::Message(message) if first => deep(|| message.write(f, depth + 1))?,
                Kind::Entry(name) if first => {
                    let pad = pad + 2;
                    writeln!(f, "{:pad$}message {name} {{", "")?;
                    writeln!(f, "{:pad$}  string key = 1;\n{:pad$}  string value = 2;", "", "")?;
                    writeln!(f, "{:pad$}}}", "")?;
                }
                _ => {}
            }
        }
        writeln!(f, "{:pad$}}}", "")
    }
}

impl Slot {
    fn write(&self, f: &mut Formatter<'_>, pad: usize) -> Formatted {
        let repeated = if self.repeated { "repeated " } else { "" };
        write!(f, "{:pad$}{repeated}{} {} = {}", "", self.kind.name(), self.name, self.tag)?;
        match self.kind {
            Kind::Int8 => write_params(f, &[("connect.type", &"int8")])?,
            Kind::Int16 => write_params(f, &[("connect.type", &"int16")])?,
            Kind::Decimal { precision: 0, scale } => write_params(f, &[("scale", &scale)])?,
            Kind::Decimal { precision, scale } => {
                write_params(f, &[("precision", &precision), ("scale", &scale)])?;
            }
            _ => {}
        }
        writeln!(f, ";")
    }
}

fn write_params(f: &mut Formatter<'_>, params: &[(&str, &dyn Display)]) -> Formatted {
    f.write_str(" [(confluent.field_meta) = { params: [")?;
    for (index, (key, value)) in params.iter().enumerate() {
        let comma = if index > 0 { ", " } else { "" };
        write!(f, r#"{comma}{{ key: "{key}", value: "{value}" }}"#)?;
    }
    f.write_str("] }]")
}

impl Display for Root {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let Self::Record(message) = self else { return f.write_str(WRAPPERS) };
        writeln!(f, "syntax = \"proto3\";\npackage {};\n", message.package)?;
        let mut imports = Imports::new();
        message.imports(&mut imports);
        for import in &imports {
            writeln!(f, "import \"{import}\";")?;
        }
        if !imports.is_empty() {
            writeln!(f)?;
        }
        message.write(f, 0)
    }
}
