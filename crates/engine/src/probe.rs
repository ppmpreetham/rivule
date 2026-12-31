use std::fmt::Error;

use arrayvec::ArrayVec;
use rivule_format::write_java;
use serde::ser::{SerializeMap, SerializeStruct};
use serde::{Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;

const NUMBER: usize = 32;
const TEXT: usize = 512;

type Found = Result<bool, Error>;

#[derive(Clone, Copy)]
pub struct Probe<'p, F> {
    pub path: &'p [Box<str>],
    pub test: &'p F,
}

pub struct Members<'p, F> {
    name: &'p str,
    inner: Probe<'p, F>,
    here: bool,
    found: Option<bool>,
}

impl<F: Fn(&str) -> bool> Probe<'_, F> {
    fn scalar(self, value: impl Serialize) -> Found {
        let mut text = ArrayVec::<u8, NUMBER>::new();
        write_java(&value, &mut text).map_err(|_| Error)?;
        self.serialize_str(str::from_utf8(&text).map_err(|_| Error)?)
    }
}

macro_rules! scalars {
    ($($method:ident: $type:ty),+) => {
        $(fn $method(self, value: $type) -> Found {
            self.scalar(value)
        })+
    };
}

impl<'p, F: Fn(&str) -> bool> Serializer for Probe<'p, F> {
    type Ok = bool;
    type Error = Error;
    type SerializeMap = Members<'p, F>;
    type SerializeStruct = Members<'p, F>;

    scalars!(
        serialize_bool: bool, serialize_i8: i8, serialize_i16: i16, serialize_i32: i32,
        serialize_i64: i64, serialize_u8: u8, serialize_u16: u16, serialize_u32: u32,
        serialize_u64: u64, serialize_f32: f32, serialize_f64: f64
    );

    serializer_unsupported! {
        err = (Error);
        char bytes none unit unit_struct newtype_variant seq tuple tuple_struct
        tuple_variant struct_variant i128 u128
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Found {
        let mut text = ArrayVec::<u8, TEXT>::new();
        if std::io::Write::write_fmt(&mut text, format_args!("{value}")).is_ok() {
            return self.serialize_str(str::from_utf8(&text).map_err(|_| Error)?);
        }
        let mut long = String::new();
        std::fmt::Write::write_fmt(&mut long, format_args!("{value}"))?;
        self.serialize_str(&long)
    }

    fn serialize_str(self, text: &str) -> Found {
        if self.path.is_empty() { Ok((self.test)(text)) } else { Err(Error) }
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Found {
        value.serialize(self)
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Found {
        self.serialize_str(variant)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Members<'p, F>, Error> {
        let (name, path) = self.path.split_first().ok_or(Error)?;
        let inner = Probe { path, ..self };
        Ok(Members { name, inner, here: false, found: None })
    }

    fn serialize_struct(self, _: &'static str, size: usize) -> Result<Members<'p, F>, Error> {
        self.serialize_map(Some(size))
    }
}

impl<F: Fn(&str) -> bool> SerializeMap for Members<'_, F> {
    type Ok = bool;
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        let test = &|name: &str| name == self.name;
        self.here = key.serialize(Probe { path: &[], test })?;
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        if self.here {
            self.found = Some(value.serialize(Probe { ..self.inner })?);
        }
        Ok(())
    }

    fn end(self) -> Found {
        self.found.ok_or(Error)
    }
}

impl<F: Fn(&str) -> bool> SerializeStruct for Members<'_, F> {
    type Ok = bool;
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        name: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.serialize_entry(name, value)
    }

    fn end(self) -> Found {
        SerializeMap::end(self)
    }
}
