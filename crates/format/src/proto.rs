use std::fmt::{Display, Formatter, Result};

use rivule_core::{Field, Schema, Type};

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
const ENTRY: &str = "ConnectDefault1Entry";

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

impl From<&Schema<'_>> for Message {
    fn from(schema: &Schema<'_>) -> Self {
        let full = schema.name.as_deref().unwrap_or_default();
        let (package, name) = full.rsplit_once('.').unwrap_or(("", full));
        Self {
            name: name.into(),
            package: package.into(),
            fields: (1..).zip(&schema.fields).map(|(tag, field)| Slot::new(tag, field)).collect(),
        }
    }
}

impl Slot {
    fn new(tag: u32, field: &Field<'_>) -> Self {
        let schema = field.schema.as_ref();
        let kind = Kind::from(schema.items.as_deref().unwrap_or(schema));
        let repeated = matches!(schema.r#type, Type::Array | Type::Map);
        Self { name: field.name.as_ref().into(), tag, repeated, kind }
    }
}

impl From<&Schema<'_>> for Kind {
    fn from(schema: &Schema<'_>) -> Self {
        let number =
            |key| schema.parameters.get(key).and_then(|text| text.parse().ok()).unwrap_or(0);
        match schema.r#type {
            Type::Boolean => Self::Bool,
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
            Type::Bytes | Type::Array => Self::Bytes,
            Type::Map => Self::Entry,
            Type::Struct => Self::Message(schema.into()),
        }
    }
}

impl Kind {
    fn name(&self) -> &str {
        match self {
            Self::Bool => "bool",
            Self::Int16 | Self::Int32 => "int32",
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
            Self::Message(message) => message.has_decimal(),
            _ => false,
        }
    }
}

impl Message {
    fn has_decimal(&self) -> bool {
        self.fields.iter().any(|field| field.kind.has_decimal())
    }

    fn write(&self, f: &mut Formatter<'_>, depth: usize) -> Result {
        let pad = depth * 2;
        writeln!(f, "{:pad$}message {} {{", "", self.name)?;
        self.fields.iter().try_for_each(|field| field.write(f, pad + 2))?;
        for (index, field) in self.fields.iter().enumerate() {
            let first =
                !self.fields[..index].iter().any(|seen| seen.kind.name() == field.kind.name());
            match &field.kind {
                Kind::Message(message) if first => message.write(f, depth + 1)?,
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
    fn write(&self, f: &mut Formatter<'_>, pad: usize) -> Result {
        let repeated = if self.repeated { "repeated " } else { "" };
        write!(f, "{:pad$}{repeated}{} {} = {}", "", self.kind.name(), self.name, self.tag)?;
        match self.kind {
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

fn write_params(f: &mut Formatter<'_>, params: &[(&str, &dyn Display)]) -> Result {
    f.write_str(" [(confluent.field_meta) = { params: [")?;
    for (index, (key, value)) in params.iter().enumerate() {
        let comma = if index > 0 { ", " } else { "" };
        write!(f, r#"{comma}{{ key: "{key}", value: "{value}" }}"#)?;
    }
    f.write_str("] }]")
}

pub struct Document<'a>(pub &'a Message);

impl Display for Document<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        writeln!(f, "syntax = \"proto3\";\npackage {};\n", self.0.package)?;
        if self.0.has_decimal() {
            writeln!(f, "import \"confluent/type/decimal.proto\";\n")?;
        }
        self.0.write(f, 0)
    }
}
