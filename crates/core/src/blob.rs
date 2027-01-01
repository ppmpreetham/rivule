use std::fmt::{Display, Error, Formatter, Result};
use std::iter::repeat_n;

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use num_bigint::BigInt;
use serde::ser::SerializeTupleStruct;
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

use super::java::{Scientific, shifted};
use super::{JavaBuffer, JavaBytes, JavaDecimal};

const I128_DIGITS: usize = 38;
const CHUNK: usize = 48;
pub const SCALED: &str = "confluent.type.Decimal";

pub type Bytes = SmallVec<[u8; 96]>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Decimals {
    #[default]
    Base64,
    Numeric,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JsonOptions {
    pub decimals: Decimals,
    pub replaces_null: bool,
}

impl JsonOptions {
    pub const KAFKA: Self = Self { decimals: Decimals::Base64, replaces_null: true };
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self::KAFKA
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Text(JsonOptions),
    Binary,
    Proto,
    Java,
    String,
}

impl Form {
    pub const TEXT: Self = Self::Text(JsonOptions::KAFKA);

    #[must_use]
    pub const fn is_java(self) -> bool {
        matches!(self, Self::Java | Self::String)
    }

    #[must_use]
    pub const fn is_binary(self) -> bool {
        matches!(self, Self::Binary | Self::Proto)
    }

    #[must_use]
    pub const fn is_numeric(self) -> bool {
        matches!(self, Self::Text(JsonOptions { decimals: Decimals::Numeric, .. }))
    }

    #[must_use]
    pub const fn keeps_null(self) -> bool {
        matches!(self, Self::Text(JsonOptions { replaces_null: false, .. }))
    }

    #[must_use]
    pub const fn replacing_null(self) -> Self {
        match self {
            Self::Text(options) => Self::Text(JsonOptions { replaces_null: true, ..options }),
            other => other,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Blob {
    pub bytes: Bytes,
    pub form: Form,
}

#[derive(Debug, Clone, Copy)]
pub struct RawBytes<'a>(pub &'a [u8], pub Form);

impl Serialize for RawBytes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.1 {
            Form::Text(_) => serializer.collect_str(&Base64Display::new(self.0, &STANDARD)),
            Form::Binary | Form::Proto | Form::Java | Form::String => {
                serializer.serialize_bytes(self.0)
            }
        }
    }
}

impl Serialize for Blob {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        RawBytes(&self.bytes, self.form).serialize(serializer)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Scaled {
    pub value: Blob,
    pub scale: i32,
}

impl Serialize for Scaled {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut decimal = serializer.serialize_tuple_struct(SCALED, 2)?;
        decimal.serialize_field(&self.value)?;
        decimal.serialize_field(&self.scale)?;
        decimal.end()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HexText<'a> {
    pub text: &'a str,
    pub form: Form,
}

impl Display for HexText<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let mut bytes = [0; CHUNK];
        self.text.as_bytes().chunks(CHUNK * 2).try_for_each(|digits| {
            let bytes = &mut bytes[..digits.len() / 2];
            hex::decode_to_slice(digits, bytes).map_err(|_| Error)?;
            Base64Display::new(bytes, &STANDARD).fmt(f)
        })
    }
}

impl HexText<'_> {
    fn octets(&self) -> impl Iterator<Item = u8> + '_ {
        let pairs = self.text.as_bytes().as_chunks::<2>().0;
        pairs.iter().map(|pair| {
            let mut byte = [0];
            hex::decode_to_slice(pair, &mut byte).map_or(0, |()| byte[0])
        })
    }
}

impl Serialize for HexText<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.form {
            Form::Text(_) => serializer.collect_str(self),
            Form::String => serializer.collect_str(&JavaBuffer(self.text.len() / 2)),
            Form::Binary | Form::Proto | Form::Java => serializer.collect_seq(self.octets()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HexBytes<'a>(pub HexText<'a>);

impl Serialize for HexBytes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0.form {
            Form::String => serializer.collect_str(&JavaBytes::new(self.0.octets())),
            _ => self.0.serialize(serializer),
        }
    }
}

#[must_use]
pub fn unscaled(text: &str, scale: i32) -> Option<Bytes> {
    let Ok(scale) = usize::try_from(scale) else {
        return unscaled(shifted(text, scale.unsigned_abs())?, 0);
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = whole
        .bytes()
        .chain(fraction.bytes())
        .chain(repeat_n(b'0', scale.checked_sub(fraction.len())?));
    if whole.len() + scale > I128_DIGITS {
        let number = BigInt::parse_bytes(&digits.collect::<Vec<_>>(), 10)?;
        return Some(SmallVec::from_vec(number.to_signed_bytes_be()));
    }
    let digits = digits.collect::<SmallVec<[u8; 64]>>();
    let bytes = str::from_utf8(&digits).ok()?.parse::<i128>().ok()?.to_be_bytes();
    let padding = bytes
        .windows(2)
        .take_while(|pair| matches!((pair[0], pair[1] >> 7), (0, 0) | (0xff, 1)))
        .count();
    Some(SmallVec::from_slice(&bytes[padding..]))
}

#[must_use]
pub fn decimal_text(bytes: &[u8], scale: i32) -> String {
    let digits = BigInt::from_signed_bytes_be(bytes).to_string();
    let Ok(places) = usize::try_from(scale) else {
        return Scientific { coefficient: &digits, shift: scale.unsigned_abs() }.to_string();
    };
    let (sign, digits) = digits.strip_prefix('-').map_or(("", &*digits), |rest| ("-", rest));
    let padded = format!("{digits:0>width$}", width = places + 1);
    let (whole, fraction) = padded.split_at(padded.len() - places);
    let point = if places == 0 { "" } else { "." };
    let text = format!("{sign}{whole}{point}{fraction}");
    JavaDecimal { text: &text, scale }.to_string()
}

#[must_use]
pub fn bits(text: &str) -> Bytes {
    let mut bytes = text
        .as_bytes()
        .rchunks(8)
        .map(|bits| bits.iter().fold(0, |byte, bit| byte << 1 | (bit & 1)))
        .collect::<Bytes>();
    bytes.truncate(bytes.iter().rposition(|&byte| byte != 0).map_or(0, |last| last + 1));
    bytes
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    use super::{Form, HexText, bits, decimal_text, unscaled};
    use crate::{JavaDecimal, JsonNumber};

    #[test]
    fn decimal_bytes_print_like_big_decimal() {
        for (text, scale, java) in [
            ("1.5000000", 7, "1.5000000"),
            ("0.0000001", 7, "1E-7"),
            ("-12.30", 2, "-12.30"),
            ("12345678901234567890123", 0, "12345678901234567890123"),
            ("0", 3, "0.000"),
            ("-0.5", 1, "-0.5"),
            ("12300", -2, "1.23E+4"),
            ("-12300", -2, "-1.23E+4"),
            ("0", -2, "0E+2"),
            ("0.00", -1, "0E+1"),
            ("1200.00", -2, "1.2E+3"),
            ("100", -2, "1E+2"),
            ("-1234560000000", -7, "-1.23456E+12"),
        ] {
            let bytes = unscaled(text, scale).unwrap_or_default();
            assert_eq!(decimal_text(&bytes, scale), java, "{text}");
            let exact = JavaDecimal::exact(text, scale).map(JsonNumber);
            assert_eq!(serde_json::to_string(&exact).ok().as_deref(), Some(java), "{text}");
        }
        let wide = format!("12300.{}", "0".repeat(2046));
        let bytes = unscaled(&wide, 2046).unwrap_or_default();
        assert_eq!(decimal_text(&bytes, 2046), wide);
        let exact = JavaDecimal::exact(&wide, 2046).map(JsonNumber);
        assert_eq!(serde_json::to_string(&exact).ok(), Some(wide));
        for (text, scale) in [
            ("NaN", 2),
            ("1.234", 2),
            ("-Infinity", 0),
            ("", 0),
            ("1e5", 0),
            ("12345", -2),
            ("-5", -1),
            ("100.5", -1),
            ("100", -3),
            ("NaN", -2),
        ] {
            assert!(JavaDecimal::exact(text, scale).is_none(), "{text}");
        }
    }

    #[test]
    fn unscaled_is_shortest_twos_complement() {
        for (text, scale, expected) in [
            ("0.00", 2, &[0][..]),
            ("1.28", 2, &[0, 128]),
            ("-1.28", 2, &[128]),
            ("-1", 0, &[255]),
            ("2.5", 3, &[9, 196]),
            ("12300", -2, &[123]),
            ("-12300", -2, &[133]),
            ("0.00", -1, &[0]),
            ("1200.00", -2, &[12]),
        ] {
            assert_eq!(unscaled(text, scale).expect(text).as_slice(), expected, "{text}");
        }
    }

    #[test]
    fn wide_numbers_match_narrow_ones() {
        let wide = format!("-{:0>50}", "12345678901234567890");
        assert_eq!(unscaled(&wide, 0), unscaled("-12345678901234567890", 0));
    }

    #[test]
    fn bad_decimals_are_rejected() {
        assert_eq!(unscaled("1.25", 1), None);
        assert_eq!(unscaled("NaN", 0), None);
        assert_eq!(unscaled("12345", -2), None);
        assert_eq!(unscaled("1.5", -1), None);
    }

    #[test]
    fn bits_are_little_endian() {
        assert_eq!(bits("1000000011").as_slice(), [3, 2]);
        assert!(bits("0000").is_empty());
    }

    #[test]
    fn hex_chunks_join_into_one_base64_text() {
        let bytes = (0..=255).collect::<Vec<u8>>();
        let expected = STANDARD.encode(&bytes);
        assert_eq!(HexText { text: &hex::encode(&bytes), form: Form::TEXT }.to_string(), expected);
    }
}
