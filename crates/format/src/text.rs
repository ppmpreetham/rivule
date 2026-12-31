use std::fmt::Display;
use std::io::{self, Result, Write};

use arrayvec::ArrayVec;
use rivule_core::{JavaBytes, JavaReal, java_utf8};
use serde::Serialize;
use serde_json::Serializer;
use serde_json::ser::{CharEscape, CompactFormatter, Formatter};
use smallvec::SmallVec;

use super::Error;

pub trait JavaSink: Write {
    fn mark(&self) -> Option<usize> {
        None
    }

    fn rewind(&mut self, _: usize) {}
}

impl JavaSink for Vec<u8> {
    fn mark(&self) -> Option<usize> {
        Some(self.len())
    }

    fn rewind(&mut self, mark: usize) {
        self.truncate(mark);
    }
}

impl<const N: usize> JavaSink for ArrayVec<u8, N> {}

#[derive(Clone, Copy)]
enum Pending {
    Written(usize),
    Held,
}

const LEVELS: usize = 2048;

pub(crate) const NESTING: usize = 1000;

#[derive(Default)]
struct Begun {
    bits: [u64; LEVELS / 64],
    level: usize,
}

impl Begun {
    fn enter(&mut self) {
        self.level += 1;
        self.set(false);
    }

    const fn leave(&mut self) {
        self.level = self.level.saturating_sub(1);
    }

    fn get(&self) -> bool {
        self.bits.get(self.level / 64).is_some_and(|word| word >> (self.level % 64) & 1 == 1)
    }

    fn set(&mut self, on: bool) {
        let bit = 1 << (self.level % 64);
        if let Some(word) = self.bits.get_mut(self.level / 64) {
            if on { *word |= bit } else { *word &= !bit }
        }
    }
}

struct JavaText<'o, O: ?Sized> {
    out: &'o mut O,
    held: SmallVec<[u8; 64]>,
    named: Option<Pending>,
    naming: bool,
    begun: Begun,
    bare: bool,
    depth: usize,
}

pub const NULL_HEADER: &[u8] = b"\xFF";

pub fn encode<O: JavaSink + ?Sized>(
    value: &impl Serialize,
    out: &mut O,
) -> std::result::Result<(), Error> {
    let text = JavaText::new(out, false);
    Ok(value.serialize(&mut Serializer::with_formatter(io::sink(), text))?)
}

pub fn encode_header<O: JavaSink + ?Sized>(
    value: &impl Serialize,
    out: &mut O,
) -> std::result::Result<(), Error> {
    let text = JavaText::new(out, true);
    Ok(value.serialize(&mut Serializer::with_formatter(io::sink(), text))?)
}

impl<'o, O: JavaSink + ?Sized> JavaText<'o, O> {
    fn new(out: &'o mut O, bare: bool) -> Self {
        let held = SmallVec::new();
        Self { out, held, named: None, naming: false, begun: Begun::default(), bare, depth: 0 }
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        match self.named {
            Some(Pending::Held) => {
                self.held.extend_from_slice(bytes);
                Ok(())
            }
            _ => self.out.write_all(bytes),
        }
    }

    fn show(&mut self, value: impl Display) -> Result<()> {
        let mut text = ArrayVec::<u8, 64>::new();
        write!(text, "{value}")?;
        self.put(&text)
    }

    fn start(&mut self) -> Result<()> {
        if self.naming || self.named.take().is_none() {
            return Ok(());
        }
        self.begun.set(true);
        let written = self.out.write_all(&self.held);
        self.held.clear();
        written
    }
}

struct JavaNumbers {
    room: usize,
}

impl JavaNumbers {
    fn nest(&mut self) -> Result<()> {
        self.room = self.room.checked_sub(1).ok_or_else(|| {
            io::Error::other("Document nesting depth (1001) exceeds the maximum allowed (1000)")
        })?;
        Ok(())
    }
}

impl Formatter for JavaNumbers {
    fn begin_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.nest()?;
        writer.write_all(b"[")
    }

    fn end_array<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.room += 1;
        writer.write_all(b"]")
    }

    fn begin_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.nest()?;
        writer.write_all(b"{")
    }

    fn end_object<W: Write + ?Sized>(&mut self, writer: &mut W) -> Result<()> {
        self.room += 1;
        writer.write_all(b"}")
    }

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
    json_within(value, out, NESTING)
}

pub(crate) fn json_within(
    value: &impl Serialize,
    out: &mut impl Write,
    room: usize,
) -> std::result::Result<(), Error> {
    Ok(value.serialize(&mut Serializer::with_formatter(out, JavaNumbers { room }))?)
}

pub fn json_text(value: &impl Serialize, room: usize) -> std::result::Result<String, Error> {
    let mut out = Vec::new();
    json_within(value, &mut out, room)?;
    String::from_utf8(out).map_err(|error| Error::Json(serde::ser::Error::custom(error)))
}

macro_rules! integers {
    ($($method:ident: $type:ty),+) => {
        $(fn $method<W: Write + ?Sized>(&mut self, _: &mut W, value: $type) -> Result<()> {
            self.start()?;
            self.show(value)
        })+
    };
}

impl<O: JavaSink + ?Sized> Formatter for JavaText<'_, O> {
    integers!(
        write_bool: bool, write_i8: i8, write_i16: i16, write_i32: i32, write_i64: i64,
        write_i128: i128, write_u8: u8, write_u16: u16, write_u32: u32, write_u64: u64,
        write_u128: u128
    );

    fn write_null<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        match self.named.take() {
            Some(pending) => {
                self.held.clear();
                if let Pending::Written(mark) = pending {
                    self.out.rewind(mark);
                }
                Ok(())
            }
            None if self.bare && self.depth == 0 => self.out.write_all(NULL_HEADER),
            None => self.out.write_all(b"null"),
        }
    }

    fn write_f32<W: Write + ?Sized>(&mut self, _: &mut W, value: f32) -> Result<()> {
        self.start()?;
        self.show(JavaReal(value))
    }

    fn write_f64<W: Write + ?Sized>(&mut self, _: &mut W, value: f64) -> Result<()> {
        self.start()?;
        self.show(JavaReal(value))
    }

    fn write_number_str<W: Write + ?Sized>(&mut self, _: &mut W, value: &str) -> Result<()> {
        self.start()?;
        self.put(value.as_bytes())
    }

    fn write_raw_fragment<W: Write + ?Sized>(&mut self, _: &mut W, fragment: &str) -> Result<()> {
        self.start()?;
        self.put(fragment.as_bytes())
    }

    fn write_byte_array<W: Write + ?Sized>(&mut self, _: &mut W, value: &[u8]) -> Result<()> {
        self.start()?;
        if !self.bare || self.depth > 0 {
            return self.show(JavaBytes::new(value.iter().copied()));
        }
        let mut written = Ok(());
        java_utf8(value, |part| {
            if written.is_ok() {
                written = self.put(part);
            }
        });
        written
    }

    fn begin_string<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.start()
    }

    fn end_string<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        Ok(())
    }

    fn write_string_fragment<W: Write + ?Sized>(&mut self, _: &mut W, text: &str) -> Result<()> {
        self.put(text.as_bytes())
    }

    fn write_char_escape<W: Write + ?Sized>(
        &mut self,
        _: &mut W,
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
        self.put(&[byte])
    }

    fn begin_array<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.start()?;
        self.depth += 1;
        self.put(b"[")
    }

    fn end_array<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.depth -= 1;
        self.put(b"]")
    }

    fn begin_array_value<W: Write + ?Sized>(&mut self, _: &mut W, first: bool) -> Result<()> {
        if first { Ok(()) } else { self.put(b", ") }
    }

    fn begin_object<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.start()?;
        self.begun.enter();
        self.depth += 1;
        self.put(b"Struct{")
    }

    fn end_object<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.begun.leave();
        self.depth -= 1;
        self.put(b"}")
    }

    fn begin_object_key<W: Write + ?Sized>(&mut self, _: &mut W, _: bool) -> Result<()> {
        self.named = Some(self.out.mark().map_or(Pending::Held, Pending::Written));
        self.naming = true;
        if self.begun.get() { self.put(b",") } else { Ok(()) }
    }

    fn end_object_key<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.naming = false;
        Ok(())
    }

    fn begin_object_value<W: Write + ?Sized>(&mut self, _: &mut W) -> Result<()> {
        self.put(b"=")
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use rivule_core::{Form, RawBytes};
    use serde::Serialize;

    use std::io::Write;

    use super::{JavaSink, NULL_HEADER, encode, encode_header};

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
    struct Long {
        #[serde(rename = "field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x1")]
        none: Option<i32>,
        #[serde(rename = "field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x2")]
        some: Option<i32>,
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
    fn long_field_names_use_no_heap() -> Result<(), Box<dyn StdError>> {
        let long = Long { none: None, some: Some(3) };
        let mut out = Vec::with_capacity(256);
        let mut result = Ok(());
        let heap = measure(|| result = encode(&[long], &mut out));
        result?;
        let expected =
            "[Struct{field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x2=3}]";
        assert_eq!((str::from_utf8(&out)?, heap.count_total), (expected, 0));
        let mut streamed = Streamed(Vec::new());
        let both = (Long { none: Some(1), some: None }, Long { none: None, some: Some(3) });
        encode(&both, &mut streamed)?;
        let name = "field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x";
        let expected = format!("[Struct{{{name}1=1}}, Struct{{{name}2=3}}]");
        assert_eq!(str::from_utf8(&streamed.0)?, expected);
        Ok(())
    }

    struct Streamed(Vec<u8>);

    impl Write for Streamed {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl JavaSink for Streamed {}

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
        let mut out = Vec::new();
        encode_header(&RawBytes(b"\xED\xA0\x80!", Form::String), &mut out)?;
        assert_eq!(str::from_utf8(&out)?, "\u{FFFD}!");
        out.clear();
        let bytes = RawBytes(b"a\xF0\x90\x80b\xFF\xC3\xA9", Form::String);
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
