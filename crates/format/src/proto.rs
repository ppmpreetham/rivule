use std::fmt::{Display, Formatter, Result as Formatted};

use rivule_core::{Field, Schema, Type, deep};

use super::{DECIMAL, Error};

const ENTRY: &str = "ConnectDefault1Entry";
const WRAPPERS: &str = include_str!("wrappers.proto");
const CONNECT_TEMPORAL: [&str; 3] = [
    "org.apache.kafka.connect.data.Date",
    "org.apache.kafka.connect.data.Time",
    "org.apache.kafka.connect.data.Timestamp",
];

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
    Decimal { precision: u32, scale: u32 },
    Entry,
    Message(Message),
}

#[derive(Debug)]
pub enum Root {
    Record(Message),
    Wrapper(Slot),
}

impl TryFrom<&Schema<'_>> for Root {
    type Error = Error;

    fn try_from(schema: &Schema<'_>) -> Result<Self, Error> {
        Ok(match schema.r#type {
            Type::Struct => Self::Record(schema.try_into()?),
            Type::Map => return Err(Error::ProtobufSchema("a bare map")),
            _ => Self::Wrapper(Slot {
                name: "value".into(),
                tag: 1,
                repeated: false,
                kind: schema.try_into()?,
            }),
        })
    }
}

impl Root {
    pub const fn index(&self) -> &'static [u8] {
        match self {
            Self::Record(_) => &[0],
            Self::Wrapper(slot) => match slot.kind {
                Kind::Double | Kind::Decimal { .. } => &[0],
                Kind::Float => &[2, 2],
                Kind::Int64 => &[2, 4],
                Kind::Int8 | Kind::Int16 | Kind::Int32 => &[2, 8],
                Kind::Bool => &[2, 12],
                Kind::String => &[2, 14],
                Kind::Bytes | Kind::Entry | Kind::Message(_) => &[2, 16],
            },
        }
    }
}

impl TryFrom<&Schema<'_>> for Message {
    type Error = Error;

    fn try_from(schema: &Schema<'_>) -> Result<Self, Error> {
        let full = schema.name.as_deref().unwrap_or_default();
        let (package, name) = full.rsplit_once('.').unwrap_or(("", full));
        let fields = deep(|| {
            (1..)
                .zip(schema.fields.iter().flatten())
                .map(|(tag, field)| Slot::new(tag, field))
                .collect::<Result<_, _>>()
        })?;
        Ok(Self { name: name.into(), package: package.into(), fields })
    }
}

impl Slot {
    fn new(tag: u32, field: &Field<'_>) -> Result<Self, Error> {
        let schema = field.schema.as_ref();
        if schema.items.as_deref().is_some_and(|items| items.r#type == Type::Map) {
            return Err(Error::ProtobufSchema("an array of maps"));
        }
        let mut kind = Kind::try_from(schema.items.as_deref().unwrap_or(schema))?;
        if let Kind::Message(message) = &mut kind
            && *message.name == *field.name
        {
            message.name = format!("{}Message", message.name).into();
        }
        let repeated = matches!(schema.r#type, Type::Array | Type::Map);
        Ok(Self { name: field.name.as_ref().into(), tag, repeated, kind })
    }
}

impl TryFrom<&Schema<'_>> for Kind {
    type Error = Error;

    fn try_from(schema: &Schema<'_>) -> Result<Self, Error> {
        let number =
            |key| schema.parameters.get(key).and_then(|text| text.parse().ok()).unwrap_or(0);
        if schema.name.as_deref().is_some_and(|name| CONNECT_TEMPORAL.contains(&name)) {
            return Err(Error::ProtobufSchema("a Kafka Connect date, time or timestamp"));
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
                precision: number("connect.decimal.precision"),
                scale: number("scale"),
            },
            Type::Bytes => Self::Bytes,
            Type::Array => return Err(Error::ProtobufSchema("an array in an array")),
            Type::Map if schema.keys.as_deref().is_some_and(|keys| keys.r#type != Type::String) => {
                return Err(Error::ProtobufSchema("a map with keys other than strings"));
            }
            Type::Map => Self::Entry,
            Type::Struct => Self::Message(schema.try_into()?),
        })
    }
}

impl Kind {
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
            Self::Entry => ENTRY,
            Self::Message(message) => &message.name,
        }
    }

    fn has_decimal(&self) -> bool {
        match self {
            Self::Decimal { .. } => true,
            Self::Message(message) => deep(|| message.has_decimal()),
            _ => false,
        }
    }
}

impl Message {
    fn has_decimal(&self) -> bool {
        self.fields.iter().any(|field| field.kind.has_decimal())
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
                Kind::Entry if first => {
                    let pad = pad + 2;
                    writeln!(f, "{:pad$}message {ENTRY} {{", "")?;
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
        if message.has_decimal() {
            writeln!(f, "import \"confluent/type/decimal.proto\";\n")?;
        }
        message.write(f, 0)
    }
}
