use std::convert::Infallible;
use std::fmt::{self, Display, Formatter};
use std::mem::replace;

use arrayvec::ArrayVec;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use serde::ser::{Error as _, SerializeSeq};
use serde::{Serialize, Serializer};
use thiserror::Error;

use super::{Form, JavaBytes};

pub const SRID_FLAG: u32 = 0x2000_0000;
const Z_FLAG: u32 = 0x8000_0000;
const M_FLAG: u32 = 0x4000_0000;
const CHUNK: usize = 48;
const DEPTH: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spatial<'a> {
    Swap(&'a [i32]),
    Wkb,
    Ewkb,
}

#[derive(Debug, Error)]
pub enum Fault {
    #[error("Failed to swap EWKB/WKB coordinates: the geometry ends early")]
    Short,
    #[error("Failed to swap EWKB/WKB coordinates: Invalid geometry type: {0}")]
    Kind(u32),
    #[error("Failed to swap EWKB/WKB coordinates: the geometry nests deeper than {DEPTH} levels")]
    Deep,
}

enum Halt<E> {
    Fault(Fault),
    Sink(E),
}

impl<E> From<Fault> for Halt<E> {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    Big,
    Little,
}

impl Order {
    const fn of(byte: u8) -> Self {
        if byte == 1 { Self::Little } else { Self::Big }
    }

    const fn postgis(byte: u8) -> Self {
        if byte == 0 { Self::Big } else { Self::Little }
    }

    const fn int(self, bytes: [u8; 4]) -> u32 {
        match self {
            Self::Big => u32::from_be_bytes(bytes),
            Self::Little => u32::from_le_bytes(bytes),
        }
    }

    const fn bytes(self, value: u32) -> [u8; 4] {
        match self {
            Self::Big => value.to_be_bytes(),
            Self::Little => value.to_le_bytes(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Octets<'a>(&'a str);

impl Octets<'_> {
    fn read<const N: usize>(self, at: usize) -> Option<[u8; N]> {
        let mut bytes = [0; N];
        hex::decode_to_slice(self.0.get(at * 2..(at + N) * 2)?, &mut bytes).ok()?;
        Some(bytes)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Layout<'a> {
    octets: Octets<'a>,
    head: u8,
    kind: u32,
    stored: Option<[u8; 4]>,
    srid: Option<[u8; 4]>,
    walk: Option<bool>,
}

impl<'a> Layout<'a> {
    pub fn new(text: &'a str, srid: Option<i32>, steps: &[Spatial<'_>]) -> Result<Self, Fault> {
        let octets = Octets(text);
        let [head] = octets.read(0).ok_or(Fault::Short)?;
        let kind = Order::of(head).int(octets.read(1).ok_or(Fault::Short)?);
        let stored = (kind & SRID_FLAG != 0).then(|| octets.read(5).ok_or(Fault::Short));
        let stored = stored.transpose()?;
        let start = Self { octets, head, kind, stored, srid: stored, walk: None };
        Ok(steps.iter().fold(start, |layout, step| layout.step(*step, srid)))
    }

    fn step(self, step: Spatial<'_>, srid: Option<i32>) -> Self {
        match (step, srid, self.srid) {
            (Spatial::Swap(srids), Some(srid), _) if srids.contains(&srid) => {
                Self { walk: Some(!self.walk.unwrap_or_default()), ..self }
            }
            (Spatial::Wkb, ..) => Self { srid: None, ..self },
            (Spatial::Ewkb, None, None) => {
                skipped_ewkb(&[step]);
                self
            }
            (Spatial::Ewkb, Some(srid), None) => {
                Self { srid: Some(Order::of(self.head).bytes(srid.cast_unsigned())), ..self }
            }
            (Spatial::Swap(_) | Spatial::Ewkb, ..) => self,
        }
    }

    pub fn unchanged(&self) -> bool {
        self.walk.is_none() && self.srid == self.stored
    }

    fn emit<E>(self, sink: &mut impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), Halt<E>> {
        let order = Order::of(self.head);
        let kind = if self.srid.is_some() { self.kind | SRID_FLAG } else { self.kind & !SRID_FLAG };
        let mut put = |bytes: &[u8]| sink(bytes).map_err(Halt::Sink);
        put(&[self.head])?;
        put(&order.bytes(kind))?;
        if let Some(srid) = self.srid {
            put(&srid)?;
        }
        let start = if self.stored.is_some() { 9 } else { 5 };
        match self.walk {
            Some(flip) => {
                let mut walker = Walker {
                    octets: self.octets,
                    at: start,
                    order,
                    top: order,
                    flip,
                    depth: 0,
                    sink: put,
                };
                walker.shape(self.kind)
            }
            None => self
                .octets
                .0
                .get(start * 2..)
                .unwrap_or_default()
                .as_bytes()
                .chunks(CHUNK * 2)
                .try_for_each(|digits| {
                    let mut bytes = [0; CHUNK];
                    let bytes = &mut bytes[..digits.len() / 2];
                    hex::decode_to_slice(digits, bytes).map_err(|_| Fault::Short)?;
                    put(bytes)
                }),
        }
    }

    fn size(self) -> Result<usize, Fault> {
        let mut size = 0;
        self.emit(&mut |bytes: &[u8]| {
            size += bytes.len();
            Ok::<(), Infallible>(())
        })
        .map_err(|halt| match halt {
            Halt::Fault(fault) => fault,
            Halt::Sink(never) => match never {},
        })?;
        Ok(size)
    }
}

struct Walker<'a, F> {
    octets: Octets<'a>,
    at: usize,
    order: Order,
    top: Order,
    flip: bool,
    depth: usize,
    sink: F,
}

impl<E, F: FnMut(&[u8]) -> Result<(), Halt<E>>> Walker<'_, F> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], Halt<E>> {
        let bytes = self.octets.read(self.at).ok_or(Fault::Short)?;
        self.at += N;
        Ok(bytes)
    }

    fn int(&mut self) -> Result<u32, Halt<E>> {
        let value = self.order.int(self.take()?);
        (self.sink)(&self.top.bytes(value))?;
        Ok(value)
    }

    fn count(&mut self) -> Result<usize, Halt<E>> {
        Ok(usize::try_from(self.int()?.cast_signed()).unwrap_or_default())
    }

    fn point(&mut self, stride: usize) -> Result<(), Halt<E>> {
        let mut ordinates = ArrayVec::<[u8; 8], 4>::new();
        for _ in 0..stride {
            let mut ordinate: [u8; 8] = self.take()?;
            if self.order != self.top {
                ordinate.reverse();
            }
            ordinates.push(ordinate);
        }
        if self.flip {
            ordinates.swap(0, 1);
        }
        ordinates.iter().try_for_each(|ordinate| (self.sink)(ordinate))
    }

    fn line(&mut self, stride: usize) -> Result<(), Halt<E>> {
        (0..self.count()?).try_for_each(|_| self.point(stride))
    }

    fn polygon(&mut self, stride: usize) -> Result<(), Halt<E>> {
        (0..self.count()?).try_for_each(|_| self.line(stride))
    }

    fn simple(&mut self, base: u32, stride: usize) -> Result<(), Halt<E>> {
        match base {
            1 => self.point(stride),
            2 => self.line(stride),
            _ => self.polygon(stride),
        }
    }

    fn nested(
        &mut self,
        inner: impl FnOnce(&mut Self) -> Result<(), Halt<E>>,
    ) -> Result<(), Halt<E>> {
        let [head] = self.take()?;
        (self.sink)(&[head])?;
        if self.depth == DEPTH {
            return Err(Fault::Deep.into());
        }
        let outer = replace(&mut self.order, Order::of(head));
        self.depth += 1;
        let walked = inner(self);
        self.depth -= 1;
        self.order = outer;
        walked
    }

    fn geometry(&mut self) -> Result<(), Halt<E>> {
        let kind = self.int()?;
        if kind & SRID_FLAG != 0 {
            self.int()?;
        }
        self.shape(kind)
    }

    fn shape(&mut self, kind: u32) -> Result<(), Halt<E>> {
        let stride = 2 + usize::from(kind & Z_FLAG != 0) + usize::from(kind & M_FLAG != 0);
        match kind & 0xFF {
            base @ 1..=3 => self.simple(base, stride),
            base @ 4..=6 => (0..self.count()?).try_for_each(|_| {
                self.nested(|walker| {
                    walker.int()?;
                    walker.simple(base - 3, stride)
                })
            }),
            7 => (0..self.count()?).try_for_each(|_| self.nested(Self::geometry)),
            base => Err(Fault::Kind(base).into()),
        }
    }
}

pub fn skipped_ewkb(steps: &[Spatial<'_>]) {
    steps.iter().filter(|step| **step == Spatial::Ewkb).for_each(|_| {
        tracing::debug!("Skipping WKB->EWKB conversion because the geometry carries no SRID");
    });
}

pub fn postgis_srid(text: &str) -> Result<Option<i32>, Fault> {
    let octets = Octets(text);
    let [head] = octets.read(0).ok_or(Fault::Short)?;
    let order = Order::postgis(head);
    let kind = order.int(octets.read(1).ok_or(Fault::Short)?);
    let srid = octets.read(5).map(|srid| order.int(srid).cast_signed());
    Ok(srid.filter(|_| kind & SRID_FLAG != 0))
}

#[derive(Debug, Clone, Copy)]
pub struct Shaped<'a> {
    pub layout: Layout<'a>,
    pub form: Form,
}

struct Encoded<'a>(Layout<'a>);

impl Display for Encoded<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut chunk = ArrayVec::<u8, CHUNK>::new();
        self.0
            .emit(&mut |bytes: &[u8]| {
                bytes.iter().try_for_each(|&byte| {
                    if chunk.is_full() {
                        Base64Display::new(&chunk, &STANDARD).fmt(f)?;
                        chunk.clear();
                    }
                    chunk.push(byte);
                    Ok::<(), fmt::Error>(())
                })
            })
            .map_err(|_| fmt::Error)?;
        Base64Display::new(&chunk, &STANDARD).fmt(f)
    }
}

impl Serialize for Shaped<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let failed = |halt| match halt {
            Halt::Fault(fault) => S::Error::custom(fault),
            Halt::Sink(error) => error,
        };
        match self.form {
            Form::Text(_) => {
                self.layout.size().map_err(S::Error::custom)?;
                serializer.collect_str(&Encoded(self.layout))
            }
            Form::Binary | Form::Proto | Form::Java => {
                let size = self.layout.size().map_err(S::Error::custom)?;
                let mut seq = serializer.serialize_seq(Some(size))?;
                let mut sink =
                    |bytes: &[u8]| bytes.iter().try_for_each(|byte| seq.serialize_element(byte));
                self.layout.emit(&mut sink).map_err(failed)?;
                seq.end()
            }
            Form::String => {
                let mut hash = JavaBytes::default();
                let mut sink = |bytes: &[u8]| {
                    hash.extend(bytes.iter().copied());
                    Ok::<(), S::Error>(())
                };
                self.layout.emit(&mut sink).map_err(failed)?;
                serializer.collect_str(&hash)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::{Value, to_value};

    use super::{Fault, Form, JavaBytes, Layout, Shaped, Spatial};

    const DEFAULT: [i32; 3] = [4326, 3857, 4269];

    type Case = (&'static str, Option<i32>, Spatial<'static>, Result<&'static str, Fault>);

    const CASES: &[Case] = &[
        (
            "0101000020E6100000000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0101000020E61000000000000000000040000000000000F03F"),
        ),
        (
            "0101000020730C0000000000000000F03F0000000000000040",
            Some(3187),
            Spatial::Swap(&DEFAULT),
            Ok("0101000020730C0000000000000000F03F0000000000000040"),
        ),
        (
            "0101000020730C0000000000000000F03F0000000000000040",
            Some(3187),
            Spatial::Swap(&[3187, 4326]),
            Ok("0101000020730C00000000000000000040000000000000F03F"),
        ),
        (
            "0102000000020000000000000000000000000000000000F03F00000000000000400000000000000840",
            None,
            Spatial::Swap(&DEFAULT),
            Ok(
                "0102000000020000000000000000000000000000000000F03F00000000000000400000000000000840",
            ),
        ),
        (
            "00A0000003000010E600000001000000043FF000000000000040000000000000004008000000000000401000000000000040140000000000004018000000000000401C00000000000040200000000000004022000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Err(Fault::Short),
        ),
        (
            "00A0000003000010E600000001000000043FF000000000000040000000000000004008000000000000401000000000000040140000000000004018000000000000401C0000000000004020000000000000402200000000000040240000000000004026000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Err(Fault::Short),
        ),
        (
            "0104000020E61000000200000001010000000000000000000000000000000000F03F000000000101000000000000400000000000000840",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0104000020E6100000020000000101000000000000000000F03F0000000000000000000100000040080000000000004000000000000001",
            ),
        ),
        (
            "0107000020E6100000020000000101000000000000000000F03F00000000000000400102000000010000000000000000000840000000000000104000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0107000020E61000000200000001010000000000000000000040000000000000F03F01020000000100000000000000000010400000000000000840",
            ),
        ),
        (
            "0107000020E6100000020000000101000000000000000000F03F000000000000004001020000000100000000000000000008400000000000001040",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0107000020E61000000200000001010000000000000000000040000000000000F03F01020000000100000000000000000010400000000000000840",
            ),
        ),
        (
            "0101000020E6100000000000000000F03F0000000000000040DEADBEEF",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0101000020E61000000000000000000040000000000000F03F"),
        ),
        (
            "0109000020E6100000000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Err(Fault::Kind(9)),
        ),
        (
            "0101000020E6100000000000000000F03F00000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Err(Fault::Short),
        ),
        (
            "0101000020E6100000000000000000F87F000000000000F87F",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0101000020E6100000000000000000F87F000000000000F87F"),
        ),
        ("0101000020E61000", Some(4326), Spatial::Swap(&DEFAULT), Err(Fault::Short)),
        (
            "0101000020E6100000000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Wkb,
            Ok("0101000000000000000000F03F0000000000000040"),
        ),
        (
            "0101000020E6100000000000000000F03F0000000000000040DEAD",
            Some(4326),
            Spatial::Wkb,
            Ok("0101000000000000000000F03F0000000000000040DEAD"),
        ),
        (
            "0101000020E6100000000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Ewkb,
            Ok("0101000020E6100000000000000000F03F0000000000000040"),
        ),
        (
            "0101000000000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Ewkb,
            Ok("0101000020E6100000000000000000F03F0000000000000040"),
        ),
        (
            "0101000000000000000000F03F0000000000000040",
            None,
            Spatial::Ewkb,
            Ok("0101000000000000000000F03F0000000000000040"),
        ),
        (
            "0001000000000000000000F03F0000000000000040",
            Some(3857),
            Spatial::Ewkb,
            Ok("002100000000000F11000000000000F03F0000000000000040"),
        ),
        (
            "00200000010000384E000000000000F03F0000000000000040",
            None,
            Spatial::Wkb,
            Ok("0000000001000000000000F03F0000000000000040"),
        ),
        ("0101000020E610", Some(4326), Spatial::Wkb, Err(Fault::Short)),
        (
            "00A0000003000010E600000001000000043FF000000000000040000000000000004008000000000000401000000000000040140000000000004018000000000000401C000000000000402000000000000040220000000000003FF000000000000040000000000000004008000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "00A0000003000010E6000000010000000440000000000000003FF000000000000040080000000000004014000000000000401000000000000040180000000000004020000000000000401C000000000000402200000000000040000000000000003FF00000000000004008000000000000",
            ),
        ),
        (
            "0101000060E6100000000000000000F83F00000000000004400000000000000C40",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0101000060E61000000000000000000440000000000000F83F0000000000000C40"),
        ),
        (
            "01010000E0AD100000000000000000F83F00000000000004400000000000000C400000000000001240",
            Some(4269),
            Spatial::Swap(&DEFAULT),
            Ok(
                "01010000E0AD1000000000000000000440000000000000F83F0000000000000C400000000000001240",
            ),
        ),
        (
            "0104000020E6100000020000000101000000000000000000F03F0000000000000040000000000140080000000000004010000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0104000020E61000000200000001010000000000000000000040000000000000F03F000100000000000000000010400000000000000840",
            ),
        ),
        (
            "002000000500000F1100000001010200000002000000000000000000F03F000000000000004000000000000008400000000000001040",
            Some(3857),
            Spatial::Swap(&DEFAULT),
            Ok(
                "002000000500000F110000000101000000020000000240000000000000003FF000000000000040100000000000004008000000000000",
            ),
        ),
        (
            "0106000020E610000002000000010300000001000000030000000000000000000000000000000000F03F000000000000004000000000000008400000000000000000000000000000F03F010300000001000000030000000000000000000000000000000000F03F000000000000004000000000000008400000000000000000000000000000F03F",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0106000020E61000000200000001030000000100000003000000000000000000F03F000000000000000000000000000008400000000000000040000000000000F03F000000000000000001030000000100000003000000000000000000F03F000000000000000000000000000008400000000000000040000000000000F03F0000000000000000",
            ),
        ),
        (
            "0107000020E6100000020000000000000007000000010020000001000010E6401400000000000040180000000000000102000000010000000000000000001C400000000000002040",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0107000020E6100000020000000007000000010000000001000020E61000000000000000001840000000000000144001020000000100000000000000000020400000000000001C40",
            ),
        ),
        (
            "0102000020E6100000FFFFFFFFABCD",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0102000020E6100000FFFFFFFF"),
        ),
        (
            "0107000020E610000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0107000020E610000000000000"),
        ),
        (
            "0220000001000010E63FF00000000000004000000000000000",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0220000001000010E640000000000000003FF0000000000000"),
        ),
        (
            "0220000001000010E63FF00000000000004000000000000000",
            Some(4326),
            Spatial::Wkb,
            Ok("02000000013FF00000000000004000000000000000"),
        ),
        (
            "0104000020E6100000010000000101000080000000000000F03F0000000000000040",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok("0104000020E61000000100000001010000800000000000000040000000000000F03F"),
        ),
        (
            "0101000020FFFFFFFF000000000000F03F0000000000000040",
            Some(-1),
            Spatial::Swap(&[-1]),
            Ok("0101000020FFFFFFFF0000000000000040000000000000F03F"),
        ),
        (
            "0102000020E61000000A00000000000000000000000000000000000000000000000000F03F00000000000024400000000000000040000000000000344000000000000008400000000000003E40000000000000104000000000000044400000000000001440000000000000494000000000000018400000000000004E400000000000001C4000000000008051400000000000002040000000000000544000000000000022400000000000805640",
            Some(4326),
            Spatial::Swap(&DEFAULT),
            Ok(
                "0102000020E61000000A000000000000000000000000000000000000000000000000002440000000000000F03F000000000000344000000000000000400000000000003E40000000000000084000000000000044400000000000001040000000000000494000000000000014400000000000004E40000000000000184000000000008051400000000000001C400000000000005440000000000000204000000000008056400000000000002240",
            ),
        ),
        (
            "0102000020E61000000A00000000000000000000000000000000000000000000000000F03F00000000000024400000000000000040000000000000344000000000000008400000000000003E40000000000000104000000000000044400000000000001440000000000000494000000000000018400000000000004E400000000000001C4000000000008051400000000000002040000000000000544000000000000022400000000000805640",
            Some(4326),
            Spatial::Wkb,
            Ok(
                "01020000000A00000000000000000000000000000000000000000000000000F03F00000000000024400000000000000040000000000000344000000000000008400000000000003E40000000000000104000000000000044400000000000001440000000000000494000000000000018400000000000004E400000000000001C4000000000008051400000000000002040000000000000544000000000000022400000000000805640",
            ),
        ),
    ];

    fn shaped(text: &str, srid: Option<i32>, steps: &[Spatial<'_>]) -> Result<String, String> {
        let layout = Layout::new(text, srid, steps).map_err(|fault| fault.to_string())?;
        if layout.unchanged() {
            return Ok(text.into());
        }
        let bytes =
            to_value(Shaped { layout, form: Form::Binary }).map_err(|error| error.to_string())?;
        let bytes = bytes.as_array().into_iter().flatten().filter_map(Value::as_u64);
        Ok(hex::encode_upper(bytes.map(|byte| byte as u8).collect::<Vec<_>>()))
    }

    #[test]
    fn steps_rewrite_the_bytes_as_java() {
        for &(text, srid, step, ref expected) in CASES {
            let expected = expected.as_ref().map(|&text| text.to_owned()).map_err(Fault::to_string);
            assert_eq!(shaped(text, srid, &[step]), expected, "{text} {step:?}");
        }
    }

    #[test]
    fn steps_combine_in_order() {
        let point = "0101000020E6100000000000000000F03F0000000000000040";
        let swap = Spatial::Swap(&DEFAULT);
        let stripped = "01010000000000000000000040000000000000F03F";
        assert_eq!(shaped(point, Some(4326), &[swap, Spatial::Wkb]).as_deref(), Ok(stripped));
        assert_eq!(shaped(point, Some(4326), &[Spatial::Wkb, swap]).as_deref(), Ok(stripped));
        assert_eq!(shaped(point, Some(4326), &[Spatial::Wkb, Spatial::Ewkb]).as_deref(), Ok(point));
        let trailing = "0101000020E6100000000000000000F03F0000000000000040DEAD";
        assert_eq!(shaped(trailing, Some(4326), &[swap, swap]).as_deref(), Ok(point));
    }

    #[test]
    fn every_form_carries_the_same_bytes() {
        let text = "0102000020E61000000A00000000000000000000000000000000000000000000000000F03F00000000000024400000000000000040000000000000344000000000000008400000000000003E40000000000000104000000000000044400000000000001440000000000000494000000000000018400000000000004E400000000000001C4000000000008051400000000000002040000000000000544000000000000022400000000000805640";
        let steps = [Spatial::Swap(&DEFAULT)];
        let layout = Layout::new(text, Some(4326), &steps).expect("layout");
        let bytes = hex::decode(shaped(text, Some(4326), &steps).expect("swapped")).expect("hex");
        let form = |form| to_value(Shaped { layout, form }).expect("json");
        assert_eq!(form(Form::TEXT), Value::from(STANDARD.encode(&bytes)));
        assert_eq!(form(Form::String), Value::from(JavaBytes::new(bytes).to_string()));
    }

    #[test]
    fn deep_collections_fail_instead_of_overflowing() {
        let steps = [Spatial::Swap(&DEFAULT)];
        let nested = |levels| {
            let point = "0101000000000000000000F03F0000000000000040";
            format!("0107000020E610000001000000{}{point}", "010700000001000000".repeat(levels))
        };
        assert!(shaped(&nested(200), Some(4326), &steps).is_ok());
        let error = shaped(&nested(300), Some(4326), &steps);
        let message =
            "Failed to swap EWKB/WKB coordinates: the geometry nests deeper than 256 levels";
        assert_eq!(error.err().as_deref(), Some(message));
    }

    #[test]
    fn failures_name_the_cause() {
        let steps = [Spatial::Swap(&DEFAULT)];
        let short = shaped("0101000020E61000", Some(4326), &steps);
        let message = "Failed to swap EWKB/WKB coordinates: the geometry ends early";
        assert_eq!(short.err().as_deref(), Some(message));
        let layout = Layout::new("0109000020E6100000", Some(4326), &steps).expect("layout");
        let error =
            to_value(Shaped { layout, form: Form::TEXT }).map_err(|error| error.to_string());
        let message = "Failed to swap EWKB/WKB coordinates: Invalid geometry type: 9";
        assert_eq!(error.err().as_deref(), Some(message));
    }
}
