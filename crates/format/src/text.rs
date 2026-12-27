use std::io::{Result, Write};

use rivule_core::{JavaBytes, JavaReal};
use serde::Serialize;
use serde_json::Serializer;
use serde_json::ser::{CharEscape, CompactFormatter, Formatter};
use smallvec::SmallVec;

use super::Error;

#[derive(Default)]
struct JavaText {
    name: SmallVec<[u8; 64]>,
    naming: bool,
    begun: u128,
    bare: bool,
    depth: usize,
}

pub const NULL_HEADER: &[u8] = b"\xFF";

pub fn encode(value: &impl Serialize, out: &mut impl Write) -> std::result::Result<(), Error> {
    Ok(value.serialize(&mut Serializer::with_formatter(out, JavaText::default()))?)
}

pub fn encode_header(
    value: &impl Serialize,
    out: &mut impl Write,
) -> std::result::Result<(), Error> {
    let text = JavaText { bare: true, ..JavaText::default() };
    Ok(value.serialize(&mut Serializer::with_formatter(out, text))?)
}

impl JavaText {
    fn start<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        if self.name.is_empty() {
            return Ok(());
        }
        if self.begun & 1 == 1 {
            writer.write_all(b",")?;
        }
        self.begun |= 1;
        writer.write_all(&self.name)?;
        self.name.clear();
        writer.write_all(b"=")
    }

    fn real<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        value: impl Copy + std::fmt::Debug + std::fmt::UpperExp + Into<f64>,
    ) -> Result<()> {
        self.start(writer)?;
        write!(writer, "{}", JavaReal(value))
    }
}

struct JavaNumbers;

impl Formatter for JavaNumbers {
    fn write_char_escape<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        escape: CharEscape,
    ) -> Result<()> {
        match escape {
            CharEscape::AsciiControl(byte) => write!(writer, "\\u{byte:04X}"),
            other => CompactFormatter.write_char_escape(writer, other),
        }
    }

    fn write_f32<W: Write + ?Sized>(&mut self, writer: &mut W, value: f32) -> Result<()> {
        write!(writer, "{}", JavaReal(value))
    }

    fn write_f64<W: Write + ?Sized>(&mut self, writer: &mut W, value: f64) -> Result<()> {
        write!(writer, "{}", JavaReal(value))
    }
}

pub fn write_json(value: &impl Serialize, out: &mut impl Write) -> std::result::Result<(), Error> {
    Ok(value.serialize(&mut Serializer::with_formatter(out, JavaNumbers))?)
}

pub fn json_text(value: &impl Serialize) -> std::result::Result<String, Error> {
    let mut out = Vec::new();
    write_json(value, &mut out)?;
    String::from_utf8(out).map_err(|error| Error::Json(serde::ser::Error::custom(error)))
}

macro_rules! integers {
    ($($method:ident: $type:ty),+) => {
        $(fn $method<W: Write + ?Sized>(&mut self, writer: &mut W, value: $type) -> Result<()> {
            self.start(writer)?;
            write!(writer, "{value}")
        })+
    };
}

impl Formatter for JavaText {
    integers!(
        write_bool: bool, write_i8: i8, write_i16: i16, write_i32: i32, write_i64: i64,
        write_u8: u8, write_u16: u16, write_u32: u32, write_u64: u64
    );

    fn write_null<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        if self.name.is_empty() {
            return writer.write_all(if self.bare && self.depth == 0 {
                NULL_HEADER
            } else {
                b"null"
            });
        }
        self.name.clear();
        Ok(())
    }

    fn write_f32<W: Write + ?Sized>(&mut self, writer: &mut W, value: f32) -> Result<()> {
        self.real(writer, value)
    }

    fn write_f64<W: Write + ?Sized>(&mut self, writer: &mut W, value: f64) -> Result<()> {
        self.real(writer, value)
    }

    fn write_byte_array<W: Write + ?Sized>(&mut self, writer: &mut W, value: &[u8]) -> Result<()> {
        self.start(writer)?;
        if !self.bare || self.depth > 0 {
            return write!(writer, "{}", JavaBytes::new(value.iter().copied()));
        }
        value.utf8_chunks().try_for_each(|chunk| {
            writer.write_all(chunk.valid().as_bytes())?;
            if chunk.invalid().is_empty() {
                return Ok(());
            }
            writer.write_all(char::REPLACEMENT_CHARACTER.encode_utf8(&mut [0; 4]).as_bytes())
        })
    }

    fn begin_string<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        if self.naming { Ok(()) } else { self.start(writer) }
    }

    fn end_string<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        Ok(())
    }

    fn write_string_fragment<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        text: &str,
    ) -> Result<()> {
        if self.naming {
            self.name.extend_from_slice(text.as_bytes());
            return Ok(());
        }
        writer.write_all(text.as_bytes())
    }

    fn write_char_escape<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        escape: CharEscape,
    ) -> Result<()> {
        let byte = match escape {
            CharEscape::Quote => b'"',
            CharEscape::ReverseSolidus => b'\\',
            CharEscape::Solidus => b'/',
            CharEscape::Backspace => 8,
            CharEscape::FormFeed => 12,
            CharEscape::LineFeed => b'\n',
            CharEscape::CarriageReturn => b'\r',
            CharEscape::Tab => b'\t',
            CharEscape::AsciiControl(byte) => byte,
        };
        if self.naming {
            self.name.push(byte);
            return Ok(());
        }
        writer.write_all(&[byte])
    }

    fn begin_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.start(writer)?;
        self.depth += 1;
        writer.write_all(b"[")
    }

    fn end_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.depth -= 1;
        writer.write_all(b"]")
    }

    fn begin_array_value<W: Write + ?Sized>(&mut self, writer: &mut W, first: bool) -> Result<()> {
        if first { Ok(()) } else { writer.write_all(b", ") }
    }

    fn begin_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.start(writer)?;
        self.begun <<= 1;
        self.depth += 1;
        writer.write_all(b"Struct{")
    }

    fn end_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.begun >>= 1;
        self.depth -= 1;
        writer.write_all(b"}")
    }

    fn begin_object_key<W: Write + ?Sized>(&mut self, _: &mut W, _: bool) -> Result<()> {
        self.naming = true;
        Ok(())
    }

    fn end_object_key<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.naming = false;
        Ok(())
    }

    fn begin_object_value<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use rivule_core::{Form, RawBytes};
    use serde::Serialize;

    use super::{NULL_HEADER, encode, encode_header};

    #[derive(Serialize)]
    struct Event<'a> {
        none: Option<i32>,
        id: i64,
        text: &'a str,
        list: [Option<f64>; 4],
        inner: Inner,
        last: f32,
    }

    #[derive(Serialize)]
    struct Holder<'a> {
        bits: RawBytes<'a>,
    }

    #[derive(Serialize)]
    struct Inner {
        none: Option<bool>,
        ok: bool,
    }

    #[test]
    fn structs_print_like_java_without_heap() -> Result<(), Box<dyn StdError>> {
        let event = Event {
            none: None,
            id: 7,
            text: "a\"\n\u{1}b",
            list: [Some(1.0), None, Some(1e19), Some(1.5e-5)],
            inner: Inner { none: None, ok: true },
            last: 0.1,
        };
        let expected = "Struct{id=7,text=a\"\n\u{1}b,list=[1.0, null, 1.0E19, 1.5E-5],\
            inner=Struct{ok=true},last=0.1}";
        let mut out = Vec::with_capacity(256);
        let mut result = Ok(());
        let heap = measure(|| result = encode(&event, &mut out));
        result?;
        assert_eq!((str::from_utf8(&out)?, heap.count_total), (expected, 0));
        Ok(())
    }

    #[test]
    fn headers_mark_a_null_value_apart_from_the_text_null() -> Result<(), Box<dyn StdError>> {
        let mut out = Vec::new();
        encode_header(&None::<&str>, &mut out)?;
        assert_eq!(out, NULL_HEADER);
        assert!(String::from_utf8(NULL_HEADER.to_vec()).is_err());
        out.clear();
        encode_header(&Some("null"), &mut out)?;
        assert_eq!(out, b"null");
        out.clear();
        encode_header(&Inner { none: None, ok: false }, &mut out)?;
        assert_eq!(out, b"Struct{ok=false}");
        out.clear();
        encode_header(&[Some(1), None], &mut out)?;
        assert_eq!(out, b"[1, null]");
        out.clear();
        encode(&None::<&str>, &mut out)?;
        assert_eq!(out, b"null");
        Ok(())
    }

    #[test]
    fn raw_headers_read_a_top_level_byte_array_as_utf8() -> Result<(), Box<dyn StdError>> {
        let bytes = RawBytes(b"a\xF0\x90\x80b\xFF\xC3\xA9", Form::String);
        let mut out = Vec::new();
        encode_header(&bytes, &mut out)?;
        assert_eq!(str::from_utf8(&out)?, "a\u{FFFD}b\u{FFFD}\u{e9}");
        out.clear();
        encode_header(&[bytes], &mut out)?;
        assert_eq!(str::from_utf8(&out)?, "[[B@dc34b643]");
        out.clear();
        encode(&bytes, &mut out)?;
        assert_eq!(str::from_utf8(&out)?, "[B@dc34b643");
        out.clear();
        encode_header(&Holder { bits: bytes }, &mut out)?;
        assert_eq!(str::from_utf8(&out)?, "Struct{bits=[B@dc34b643}");
        Ok(())
    }
}
