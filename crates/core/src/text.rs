use std::fmt::{Display, Write};

use arrayvec::ArrayString;
use serde::Serializer;

const CAPACITY: usize = 96;

pub fn serialize_text<S: Serializer>(
    text: &impl Display,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serialize_buffered::<CAPACITY, S>(text, serializer)
}

pub fn serialize_buffered<const N: usize, S: Serializer>(
    text: &impl Display,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut buffer = ArrayString::<N>::new();
    match write!(buffer, "{text}") {
        Ok(()) => serializer.serialize_str(&buffer),
        Err(_) => serializer.collect_str(text),
    }
}
