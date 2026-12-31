use thiserror::Error;

const MAGIC: [u8; 4] = [0xac, 0xed, 0x00, 0x05];
const NULL: u8 = 0x70;
const REFERENCE: u8 = 0x71;
const CLASS: u8 = 0x72;
const OBJECT: u8 = 0x73;
const STRING: u8 = 0x74;
const ARRAY: u8 = 0x75;
const BLOCK: u8 = 0x77;
const END: u8 = 0x78;
const LONG_BLOCK: u8 = 0x7a;
const LONG_STRING: u8 = 0x7c;
const PROXY: u8 = 0x7d;
const ENUM: u8 = 0x7e;
const BASE: u32 = 0x007e_0000;
const DEPTH: u32 = 64;
const WRITE_METHOD: u8 = 0x01;
const SERIALIZABLE: u8 = 0x02;
const EXTERNALIZABLE: u8 = 0x04;
const BLOCK_DATA: u8 = 0x08;

pub struct Class {
    pub name: &'static str,
    uid: u64,
    flags: u8,
    fields: &'static [(u8, &'static str, &'static str)],
    parent: Option<&'static Self>,
}

const STRING_TYPE: &str = "Ljava/lang/String;";

pub const OBJECTS: Class = class("[Ljava.lang.Object;", 0x90ce_589f_1073_296c, &[], None);
const NUMBER: Class = class("java.lang.Number", 0x86ac_951d_0b94_e08b, &[], None);
pub const INTEGER: Class =
    class("java.lang.Integer", 0x12e2_a0a4_f781_8738, &[(b'I', "value", "")], Some(&NUMBER));
pub const LONG: Class =
    class("java.lang.Long", 0x3b8b_e490_cc8f_23df, &[(b'J', "value", "")], Some(&NUMBER));
pub const BOOLEAN: Class =
    class("java.lang.Boolean", 0xcd20_7280_d59c_faee, &[(b'Z', "value", "")], None);
pub const FLOAT: Class =
    class("java.lang.Float", 0xdaed_c9a2_db3c_f0ec, &[(b'F', "value", "")], Some(&NUMBER));
pub const DOUBLE: Class =
    class("java.lang.Double", 0x80b3_c24a_296b_fb04, &[(b'D', "value", "")], Some(&NUMBER));
pub const UUID: Class = class(
    "java.util.UUID",
    0xbc99_03f7_986d_852f,
    &[(b'J', "leastSigBits", ""), (b'J', "mostSigBits", "")],
    None,
);
pub const BYTES: Class = class("[B", 0xacf3_17f8_0608_54e0, &[], None);
pub const BIG_DECIMAL: Class = Class {
    flags: SERIALIZABLE | WRITE_METHOD,
    ..class(
        "java.math.BigDecimal",
        0x54c7_1557_f981_284f,
        &[(b'I', "scale", ""), (b'L', "intVal", "Ljava/math/BigInteger;")],
        Some(&NUMBER),
    )
};
pub const BIG_INTEGER: Class = Class {
    flags: SERIALIZABLE | WRITE_METHOD,
    ..class(
        "java.math.BigInteger",
        0x8cfc_9f1f_a93b_fb1d,
        &[
            (b'I', "bitCount", ""),
            (b'I', "bitLength", ""),
            (b'I', "firstNonzeroByteNum", ""),
            (b'I', "lowestSetBit", ""),
            (b'I', "signum", ""),
            (b'[', "magnitude", "[B"),
        ],
        Some(&NUMBER),
    )
};
pub const SPECIAL_DECIMAL: Class = class(
    "io.debezium.data.SpecialValueDecimal",
    1,
    &[
        (b'L', "decimalValue", "Ljava/math/BigDecimal;"),
        (b'L', "specialValue", "Lio/debezium/data/SpecialValueDecimal$SpecialValue;"),
    ],
    None,
);
const ENUMERATION: Class = Class { flags: 0x12, ..class("java.lang.Enum", 0, &[], None) };
pub const SPECIAL_VALUE: Class = Class {
    flags: 0x12,
    ..class("io.debezium.data.SpecialValueDecimal$SpecialValue", 0, &[], Some(&ENUMERATION))
};
pub const TIME: Class = Class {
    flags: EXTERNALIZABLE | BLOCK_DATA,
    ..class("java.time.Ser", 0x955d_84ba_1b22_48b2, &[], None)
};
pub const PG_OBJECT: Class = class(
    "org.postgresql.util.PGobject",
    0x4bf8_95ca_ac6f_6444,
    &[(b'L', "type", STRING_TYPE), (b'L', "value", STRING_TYPE)],
    None,
);

const fn class(
    name: &'static str,
    uid: u64,
    fields: &'static [(u8, &'static str, &'static str)],
    parent: Option<&'static Class>,
) -> Class {
    Class { name, uid, flags: SERIALIZABLE, fields, parent }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shared<'k> {
    Integer(i32),
    Long(i64),
    Boolean(bool),
    Special(&'static str),
    BigInteger(i8),
    Infinity(u8, usize),
    TypeName(&'k str),
}

pub struct Writer<'k> {
    bytes: Vec<u8>,
    next: u32,
    classes: Vec<(&'static str, u32)>,
    types: Vec<(&'static str, u32)>,
    shared: Vec<(Shared<'k>, u32)>,
}

impl<'k> Writer<'k> {
    pub fn new() -> Self {
        let (classes, types, shared) = (Vec::new(), Vec::new(), Vec::new());
        Self { bytes: MAGIC.to_vec(), next: 0, classes, types, shared }
    }

    pub fn finish(self) -> Vec<u8> {
        self.bytes
    }

    const fn assign(&mut self) -> u32 {
        self.next += 1;
        self.next - 1
    }

    fn reference(&mut self, handle: u32) {
        self.bytes.push(REFERENCE);
        self.int(BASE.wrapping_add(handle).cast_signed());
    }

    pub fn null(&mut self) {
        self.bytes.push(NULL);
    }

    pub fn byte(&mut self, value: u8) {
        self.bytes.push(value);
    }

    pub fn int(&mut self, value: i32) {
        self.bytes.extend(value.to_be_bytes());
    }

    pub fn long(&mut self, value: i64) {
        self.bytes.extend(value.to_be_bytes());
    }

    pub fn class(&mut self, class: &'static Class) {
        if let Some(&(_, handle)) = self.classes.iter().find(|(name, _)| *name == class.name) {
            return self.reference(handle);
        }
        self.bytes.push(CLASS);
        let handle = self.assign();
        self.classes.push((class.name, handle));
        self.utf(class.name);
        self.long(class.uid.cast_signed());
        self.bytes.push(class.flags);
        let count = u16::try_from(class.fields.len()).unwrap_or_default();
        self.bytes.extend(count.to_be_bytes());
        for &(code, name, kind) in class.fields {
            self.bytes.push(code);
            self.utf(name);
            if !kind.is_empty() {
                self.signature(kind);
            }
        }
        self.bytes.push(END);
        match class.parent {
            Some(parent) => self.class(parent),
            None => self.null(),
        }
    }

    fn signature(&mut self, kind: &'static str) {
        if let Some(&(_, handle)) = self.types.iter().find(|(name, _)| *name == kind) {
            return self.reference(handle);
        }
        self.bytes.push(STRING);
        let handle = self.assign();
        self.types.push((kind, handle));
        self.utf(kind);
    }

    pub fn object(&mut self, class: &'static Class) -> u32 {
        self.bytes.push(OBJECT);
        self.class(class);
        self.assign()
    }

    pub fn recall(&mut self, value: Shared<'k>) -> bool {
        let Some(&(_, handle)) = self.shared.iter().find(|(known, _)| *known == value) else {
            return false;
        };
        self.reference(handle);
        true
    }

    pub fn remember(&mut self, value: Shared<'k>, handle: u32) {
        self.shared.push((value, handle));
    }

    pub fn shared(&mut self, class: &'static Class, value: Shared<'k>) -> bool {
        if self.recall(value) {
            return true;
        }
        let handle = self.object(class);
        let cached = match value {
            Shared::Integer(value) => (-128..=127).contains(&value),
            Shared::Long(value) => (-128..=127).contains(&value),
            _ => true,
        };
        if cached {
            self.remember(value, handle);
        }
        false
    }

    pub fn enumeration(&mut self, class: &'static Class, name: &str) {
        self.bytes.push(ENUM);
        self.class(class);
        self.assign();
        self.string(name);
    }

    pub fn string(&mut self, text: &str) -> u32 {
        let length = modified_length(text);
        let handle = if let Ok(length) = u16::try_from(length) {
            self.bytes.push(STRING);
            let handle = self.assign();
            self.bytes.extend(length.to_be_bytes());
            handle
        } else {
            self.bytes.push(LONG_STRING);
            let handle = self.assign();
            self.bytes.extend((length as u64).to_be_bytes());
            handle
        };
        self.modified(text);
        handle
    }

    pub fn bytes(&mut self, bytes: &[u8]) {
        self.bytes.push(ARRAY);
        self.class(&BYTES);
        self.assign();
        self.int(i32::try_from(bytes.len()).unwrap_or(i32::MAX));
        self.bytes.extend_from_slice(bytes);
    }

    pub fn array(&mut self, length: usize) {
        self.bytes.push(ARRAY);
        self.class(&OBJECTS);
        self.assign();
        self.int(i32::try_from(length).unwrap_or(i32::MAX));
    }

    pub fn block(&mut self, data: &[u8]) {
        self.bytes.push(BLOCK);
        self.bytes.push(u8::try_from(data.len()).unwrap_or(u8::MAX));
        self.bytes.extend_from_slice(data);
        self.end();
    }

    pub fn end(&mut self) {
        self.bytes.push(END);
    }

    fn utf(&mut self, text: &str) {
        let length = u16::try_from(modified_length(text)).unwrap_or(u16::MAX);
        self.bytes.extend(length.to_be_bytes());
        self.modified(text);
    }

    fn modified(&mut self, text: &str) {
        for unit in text.encode_utf16() {
            match unit {
                0x0001..=0x007f => self.bytes.push(unit.to_be_bytes()[1]),
                0x0000 | 0x0080..=0x07ff => self.bytes.extend([
                    0xc0 | u8::try_from(unit >> 6).unwrap_or_default(),
                    0x80 | u8::try_from(unit & 0x3f).unwrap_or_default(),
                ]),
                _ => self.bytes.extend([
                    0xe0 | u8::try_from(unit >> 12).unwrap_or_default(),
                    0x80 | u8::try_from((unit >> 6) & 0x3f).unwrap_or_default(),
                    0x80 | u8::try_from(unit & 0x3f).unwrap_or_default(),
                ]),
            }
        }
    }
}

fn modified_length(text: &str) -> usize {
    text.encode_utf16()
        .map(|unit| match unit {
            0x0001..=0x007f => 1,
            0x0000 | 0x0080..=0x07ff => 2,
            _ => 3,
        })
        .sum()
}

#[derive(Debug, Error)]
pub enum Malformed {
    #[error("the stream ends early")]
    Ended,
    #[error("unexpected type code 0x{0:02x}")]
    Code(u8),
    #[error("no object with handle {0}")]
    Handle(u32),
    #[error("{0} is not supported")]
    Unsupported(String),
    #[error("the data nests deeper than {DEPTH} levels or refers to itself")]
    Nested,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Element {
    Null,
    Handle(usize),
    Integer(i64),
    Real(f64),
}

#[derive(Debug)]
pub struct Desc {
    pub name: String,
    flags: u8,
    fields: Vec<(u8, String)>,
    parent: Option<usize>,
}

#[derive(Debug)]
pub enum Item {
    Class(Desc),
    Text(String),
    Bytes(Vec<u8>),
    Array(Vec<Element>),
    Object { class: usize, fields: Vec<(String, Element)>, block: Vec<u8> },
    Enum { class: usize, name: String },
}

pub struct Reader<'b> {
    bytes: &'b [u8],
    items: Vec<Item>,
    depth: u32,
}

impl<'b> Reader<'b> {
    pub fn read(bytes: &'b [u8]) -> Result<(Self, Element), Malformed> {
        let (head, bytes) = bytes.split_first_chunk::<4>().ok_or(Malformed::Ended)?;
        if *head != MAGIC {
            return Err(Malformed::Code(head[0]));
        }
        let mut reader = Self { bytes, items: Vec::new(), depth: 0 };
        let root = reader.content()?;
        Ok((reader, root))
    }

    pub fn item(&self, element: Element) -> Option<&Item> {
        match element {
            Element::Handle(at) => self.items.get(at),
            _ => None,
        }
    }

    pub fn class_name(&self, class: usize) -> &str {
        match self.items.get(class) {
            Some(Item::Class(desc)) => &desc.name,
            _ => "",
        }
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], Malformed> {
        let (head, rest) = self.bytes.split_first_chunk::<N>().ok_or(Malformed::Ended)?;
        self.bytes = rest;
        Ok(*head)
    }

    fn slice(&mut self, length: usize) -> Result<&'b [u8], Malformed> {
        let (head, rest) = self.bytes.split_at_checked(length).ok_or(Malformed::Ended)?;
        self.bytes = rest;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8, Malformed> {
        Ok(self.take::<1>()?[0])
    }

    fn length(&mut self) -> Result<usize, Malformed> {
        usize::try_from(i32::from_be_bytes(self.take()?)).map_err(|_| Malformed::Ended)
    }

    fn push(&mut self, item: Item) -> usize {
        self.items.push(item);
        self.items.len() - 1
    }

    fn utf(&mut self, length: usize) -> Result<String, Malformed> {
        let bytes = self.slice(length)?;
        let mut units = Vec::with_capacity(length);
        let mut at = 0;
        while let Some(&first) = bytes.get(at) {
            let width = match first >> 4 {
                0..=7 => 1,
                12 | 13 => 2,
                14 => 3,
                _ => return Err(Malformed::Code(first)),
            };
            let part = bytes.get(at..at + width).ok_or(Malformed::Ended)?;
            units.push(match *part {
                [a] => u16::from(a),
                [a, b] => (u16::from(a & 0x1f) << 6) | u16::from(b & 0x3f),
                [a, b, c] => {
                    (u16::from(a & 0x0f) << 12) | (u16::from(b & 0x3f) << 6) | u16::from(c & 0x3f)
                }
                _ => return Err(Malformed::Ended),
            });
            at += width;
        }
        Ok(char::decode_utf16(units).map(|unit| unit.unwrap_or('\u{fffd}')).collect())
    }

    fn short_utf(&mut self) -> Result<String, Malformed> {
        let length = u16::from_be_bytes(self.take()?);
        self.utf(usize::from(length))
    }

    fn content(&mut self) -> Result<Element, Malformed> {
        if self.depth >= DEPTH {
            return Err(Malformed::Nested);
        }
        self.depth += 1;
        let content = self.nested();
        self.depth -= 1;
        content
    }

    fn nested(&mut self) -> Result<Element, Malformed> {
        let code = self.byte()?;
        Ok(match code {
            NULL => Element::Null,
            REFERENCE => {
                let handle = u32::from_be_bytes(self.take()?).wrapping_sub(BASE);
                let at = usize::try_from(handle).map_err(|_| Malformed::Handle(handle))?;
                if at >= self.items.len() {
                    return Err(Malformed::Handle(handle));
                }
                Element::Handle(at)
            }
            STRING => {
                let text = self.short_utf()?;
                Element::Handle(self.push(Item::Text(text)))
            }
            LONG_STRING => {
                let length = u64::from_be_bytes(self.take()?);
                let text = self.utf(usize::try_from(length).map_err(|_| Malformed::Ended)?)?;
                Element::Handle(self.push(Item::Text(text)))
            }
            CLASS => Element::Handle(self.description()?),
            ARRAY => self.array()?,
            OBJECT => self.object()?,
            ENUM => {
                let class = self.class()?.ok_or(Malformed::Code(NULL))?;
                let at = self.push(Item::Enum { class, name: String::new() });
                let name = match self.content()? {
                    Element::Handle(name) => match &self.items[name] {
                        Item::Text(text) => text.as_str().into(),
                        _ => return Err(Malformed::Code(ENUM)),
                    },
                    _ => return Err(Malformed::Code(ENUM)),
                };
                if let Item::Enum { name: slot, .. } = &mut self.items[at] {
                    *slot = name;
                }
                Element::Handle(at)
            }
            PROXY => return Err(Malformed::Unsupported("a proxy class".into())),
            code => return Err(Malformed::Code(code)),
        })
    }

    fn class(&mut self) -> Result<Option<usize>, Malformed> {
        match self.content()? {
            Element::Null => Ok(None),
            Element::Handle(at) if matches!(self.items[at], Item::Class(_)) => Ok(Some(at)),
            _ => Err(Malformed::Code(CLASS)),
        }
    }

    fn description(&mut self) -> Result<usize, Malformed> {
        let empty = Desc { name: String::new(), flags: 0, fields: Vec::new(), parent: None };
        let at = self.push(Item::Class(empty));
        let name = self.short_utf()?;
        let _uid = self.take::<8>()?;
        let flags = self.byte()?;
        let count = u16::from_be_bytes(self.take()?);
        let mut fields = Vec::with_capacity(usize::from(count).min(self.bytes.len()));
        for _ in 0..count {
            let code = self.byte()?;
            let field = self.short_utf()?;
            if matches!(code, b'L' | b'[') {
                self.content()?;
            }
            fields.push((code, field));
        }
        self.annotations(&mut Vec::new())?;
        let parent = self.class()?;
        self.items[at] = Item::Class(Desc { name, flags, fields, parent });
        Ok(at)
    }

    fn annotations(&mut self, block: &mut Vec<u8>) -> Result<(), Malformed> {
        loop {
            match self.bytes.first() {
                Some(&END) => {
                    self.byte()?;
                    return Ok(());
                }
                Some(&BLOCK) => {
                    self.byte()?;
                    let length = usize::from(self.byte()?);
                    block.extend_from_slice(self.slice(length)?);
                }
                Some(&LONG_BLOCK) => {
                    self.byte()?;
                    let length = self.length()?;
                    block.extend_from_slice(self.slice(length)?);
                }
                Some(_) => {
                    self.content()?;
                }
                None => return Err(Malformed::Ended),
            }
        }
    }

    fn array(&mut self) -> Result<Element, Malformed> {
        let class = self.class()?.ok_or(Malformed::Code(NULL))?;
        let at = self.push(Item::Array(Vec::new()));
        let length = self.length()?;
        let name = self.class_name(class);
        let element = name.as_bytes().get(1).copied().ok_or(Malformed::Code(ARRAY))?;
        let item = match element {
            b'B' => Item::Bytes(self.slice(length)?.to_vec()),
            b'L' | b'[' => {
                let mut elements = Vec::with_capacity(length.min(self.bytes.len()));
                for _ in 0..length {
                    elements.push(self.content()?);
                }
                Item::Array(elements)
            }
            code => {
                let width = width(code).ok_or(Malformed::Code(code))?;
                self.slice(length.checked_mul(width).ok_or(Malformed::Ended)?)?;
                Item::Array(Vec::new())
            }
        };
        self.items[at] = item;
        Ok(Element::Handle(at))
    }

    fn object(&mut self) -> Result<Element, Malformed> {
        let class = self.class()?.ok_or(Malformed::Code(NULL))?;
        let at = self.push(Item::Object { class, fields: Vec::new(), block: Vec::new() });
        let mut chain = Vec::new();
        let mut next = Some(class);
        while let Some(current) = next {
            if chain.contains(&current) {
                return Err(Malformed::Nested);
            }
            chain.push(current);
            next = match &self.items[current] {
                Item::Class(desc) => desc.parent,
                _ => None,
            };
        }
        let (mut fields, mut block) = (Vec::new(), Vec::new());
        for &current in chain.iter().rev() {
            let Item::Class(desc) = &self.items[current] else { continue };
            let flags = desc.flags;
            let declared = desc.fields.iter().map(|(code, name)| (*code, name.as_str().into()));
            let declared = declared.collect::<Vec<(u8, String)>>();
            if flags & EXTERNALIZABLE != 0 {
                if flags & BLOCK_DATA == 0 {
                    return Err(Malformed::Unsupported("old externalizable data".into()));
                }
                self.annotations(&mut block)?;
                continue;
            }
            for (code, name) in declared {
                let value = self.value(code)?;
                fields.push((name, value));
            }
            if flags & WRITE_METHOD != 0 {
                self.annotations(&mut block)?;
            }
        }
        if let Item::Object { fields: slot, block: data, .. } = &mut self.items[at] {
            (*slot, *data) = (fields, block);
        }
        Ok(Element::Handle(at))
    }

    fn value(&mut self, code: u8) -> Result<Element, Malformed> {
        Ok(match code {
            b'B' => Element::Integer(i64::from(self.take::<1>()?[0].cast_signed())),
            b'Z' => Element::Integer(i64::from(self.byte()?)),
            b'C' => Element::Integer(i64::from(u16::from_be_bytes(self.take()?))),
            b'S' => Element::Integer(i64::from(i16::from_be_bytes(self.take()?))),
            b'I' => Element::Integer(i64::from(i32::from_be_bytes(self.take()?))),
            b'J' => Element::Integer(i64::from_be_bytes(self.take()?)),
            b'F' => Element::Real(f64::from(f32::from_be_bytes(self.take()?))),
            b'D' => Element::Real(f64::from_be_bytes(self.take()?)),
            b'L' | b'[' => self.content()?,
            code => return Err(Malformed::Code(code)),
        })
    }
}

const fn width(code: u8) -> Option<usize> {
    match code {
        b'B' | b'Z' => Some(1),
        b'C' | b'S' => Some(2),
        b'I' | b'F' => Some(4),
        b'J' | b'D' => Some(8),
        _ => None,
    }
}
