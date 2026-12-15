use std::fmt::{Display, Error, Formatter, Result};
use std::iter::repeat_n;

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use num_bigint::BigInt;
use serde::{Serialize, Serializer};
use smallvec::SmallVec;

const I128_DIGITS: usize = 38;
const CHUNK: usize = 48;

#[derive(Debug, PartialEq, Eq)]
pub struct Blob(pub SmallVec<[u8; 96]>);

impl Serialize for Blob {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(&self.0, &STANDARD))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HexText<'a>(pub &'a str);

impl Display for HexText<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let mut bytes = [0; CHUNK];
        self.0.as_bytes().chunks(CHUNK * 2).try_for_each(|digits| {
            let bytes = &mut bytes[..digits.len() / 2];
            hex::decode_to_slice(digits, bytes).map_err(|_| Error)?;
            Base64Display::new(bytes, &STANDARD).fmt(f)
        })
    }
}

impl Serialize for HexText<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[must_use]
pub fn unscaled(text: &str, scale: usize) -> Option<Blob> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = whole
        .bytes()
        .chain(fraction.bytes())
        .chain(repeat_n(b'0', scale.checked_sub(fraction.len())?));
    if whole.len() + scale > I128_DIGITS {
        let number = BigInt::parse_bytes(&digits.collect::<Vec<_>>(), 10)?;
        return Some(Blob(SmallVec::from_vec(number.to_signed_bytes_be())));
    }
    let digits = digits.collect::<SmallVec<[u8; 64]>>();
    let bytes = str::from_utf8(&digits).ok()?.parse::<i128>().ok()?.to_be_bytes();
    let padding = bytes
        .windows(2)
        .take_while(|pair| matches!((pair[0], pair[1] >> 7), (0, 0) | (0xff, 1)))
        .count();
    Some(Blob(SmallVec::from_slice(&bytes[padding..])))
}

#[must_use]
pub fn bits(text: &str) -> Blob {
    let mut bytes = text
        .as_bytes()
        .rchunks(8)
        .map(|bits| bits.iter().fold(0, |byte, bit| byte << 1 | (bit & 1)))
        .collect::<SmallVec<_>>();
    bytes.truncate(bytes.iter().rposition(|&byte| byte != 0).map_or(0, |last| last + 1));
    Blob(bytes)
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    use super::{HexText, bits, unscaled};

    #[test]
    fn unscaled_is_shortest_twos_complement() {
        for (text, scale, expected) in [
            ("0.00", 2, &[0][..]),
            ("1.28", 2, &[0, 128]),
            ("-1.28", 2, &[128]),
            ("-1", 0, &[255]),
            ("2.5", 3, &[9, 196]),
        ] {
            assert_eq!(unscaled(text, scale).expect(text).0.as_slice(), expected, "{text}");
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
    }

    #[test]
    fn bits_are_little_endian() {
        assert_eq!(bits("1000000011").0.as_slice(), [3, 2]);
        assert!(bits("0000").0.is_empty());
    }

    #[test]
    fn hex_chunks_join_into_one_base64_text() {
        let bytes = (0..=255).collect::<Vec<u8>>();
        let expected = STANDARD.encode(&bytes);
        assert_eq!(HexText(&hex::encode(&bytes)).to_string(), expected);
    }
}
