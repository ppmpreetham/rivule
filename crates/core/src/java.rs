use std::cmp::Ordering;
use std::fmt::{Debug, Display, Error, Formatter, LowerExp, Result, Write};
use std::iter::repeat_n;
use std::ops::Range;
use std::str::FromStr;

use arrayvec::{ArrayString, ArrayVec};
use serde::ser::Error as _;
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use smallvec::SmallVec;

use super::bins::Table;
use super::zone::{DEFAULT_ZONE, JavaZone};
use super::{Form, serialize_text};

const PLAIN_REALS: Range<f64> = 1e-3..1e7;
const NUMBER: usize = 1024;
const DAY_MILLIS: i64 = 86_400_000;
const GREGORIAN_DAY: i64 = -141_427;
const UNIX_JULIAN_DAY: i64 = 2_440_588;
const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] =
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

#[derive(Debug, Clone, Copy)]
pub struct JavaBytes(i32);

impl JavaBytes {
    pub fn new(bytes: impl IntoIterator<Item = u8>) -> Self {
        let mut hash = Self::default();
        hash.extend(bytes);
        hash
    }
}

impl Default for JavaBytes {
    fn default() -> Self {
        Self(1)
    }
}

impl Extend<u8> for JavaBytes {
    fn extend<I: IntoIterator<Item = u8>>(&mut self, bytes: I) {
        self.0 = bytes.into_iter().fold(self.0, |hash, byte| {
            hash.wrapping_mul(31).wrapping_add(i32::from(byte.cast_signed()))
        });
    }
}

impl Display for JavaBytes {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "[B@{:x}", self.0)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JavaReal<T>(pub T);

impl<T: Copy + LowerExp + Into<f64> + FromStr> Display for JavaReal<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let (value, wide) = (self.0, self.0.into());
        if !wide.is_finite() {
            let text = match wide {
                f64::INFINITY => "Infinity",
                f64::NEG_INFINITY => "-Infinity",
                _ => "NaN",
            };
            return f.write_str(text);
        }
        if wide == 0.0 {
            return f.write_str(if wide.is_sign_negative() { "-0.0" } else { "0.0" });
        }
        let mut text = ArrayString::<32>::new();
        write!(text, "{value:e}")?;
        let (mantissa, power) = text.split_once('e').ok_or(Error)?;
        let mut power = power.parse::<i32>().map_err(|_| Error)?;
        let mut digits = mantissa.bytes().filter(u8::is_ascii_digit).collect::<Digits>();
        let exact = |digits: &[u8], power| {
            decimal::<T>(digits, power)
                .is_some_and(|parsed| parsed.into().to_bits() == wide.abs().to_bits())
        };
        if let Some(even) = even_tie(wide.abs(), &digits, power).filter(|even| exact(even, power)) {
            digits = even;
        }
        if digits.len() == 1
            && let Some((two, shifted)) =
                two_digits(wide.abs()).filter(|(two, shifted)| exact(two, *shifted))
        {
            (digits, power) = (two, shifted);
        }
        if wide.is_sign_negative() {
            f.write_char('-')?;
        }
        let digit = |at: usize| char::from(digits.get(at).copied().unwrap_or(b'0'));
        if !PLAIN_REALS.contains(&wide.abs()) {
            f.write_char(digit(0))?;
            f.write_char('.')?;
            (1..digits.len().max(2)).try_for_each(|at| f.write_char(digit(at)))?;
            return write!(f, "E{power}");
        }
        let Ok(whole) = usize::try_from(power).map(|power| power + 1) else {
            f.write_str("0.")?;
            (0..power.unsigned_abs() - 1).try_for_each(|_| f.write_char('0'))?;
            return digits.iter().try_for_each(|&at| f.write_char(char::from(at)));
        };
        (0..whole).try_for_each(|at| f.write_char(digit(at)))?;
        f.write_char('.')?;
        (whole..digits.len().max(whole + 1)).try_for_each(|at| f.write_char(digit(at)))
    }
}

type Digits = ArrayVec<u8, 24>;

fn decimal<T: FromStr>(digits: &[u8], power: i32) -> Option<T> {
    let mut text = ArrayString::<40>::new();
    text.try_push_str(str::from_utf8(digits).ok()?).ok()?;
    write!(text, "e{}", power + 1 - i32::try_from(digits.len()).ok()?).ok()?;
    text.parse().ok()
}

fn two_digits(magnitude: f64) -> Option<(Digits, i32)> {
    let mut text = ArrayString::<32>::new();
    write!(text, "{magnitude:.1e}").ok()?;
    let (mantissa, exponent) = text.split_once('e')?;
    let two = mantissa.bytes().filter(u8::is_ascii_digit).collect::<Digits>();
    (two.last() != Some(&b'0')).then_some((two, exponent.parse().ok()?))
}

fn even_tie(magnitude: f64, digits: &[u8], power: i32) -> Option<Digits> {
    let kept = digits.len();
    let mut exact = ArrayString::<96>::new();
    write!(exact, "{magnitude:.*e}", kept + 40).ok()?;
    let (mantissa, exponent) = exact.split_once('e')?;
    if exponent.parse() != Ok(power) {
        return None;
    }
    let mut all = mantissa.bytes().filter(u8::is_ascii_digit);
    let mut lower = all.by_ref().take(kept).collect::<Digits>();
    if all.next() != Some(b'5') || all.any(|digit| digit != b'0') {
        return None;
    }
    if lower.last().is_some_and(|last| last % 2 == 0) {
        return Some(lower);
    }
    for digit in lower.iter_mut().rev() {
        if *digit == b'9' {
            *digit = b'0';
        } else {
            *digit += 1;
            return Some(lower);
        }
    }
    None
}

#[derive(Debug, Clone, Copy)]
pub struct JavaFloat<T>(pub T, pub Form);

impl<T: Copy + LowerExp + Into<f64> + FromStr + Serialize> Serialize for JavaFloat<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let Self(value, form) = *self;
        if value.into().is_finite() || form.is_binary() {
            value.serialize(serializer)
        } else {
            serializer.collect_str(&JavaReal(value))
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JavaBuffer(pub usize);

impl Display for JavaBuffer {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "java.nio.HeapByteBuffer[pos=0 lim={0} cap={0}]", self.0)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JavaDecimal<'a> {
    pub text: &'a str,
    pub scale: i32,
}

#[derive(Debug, Clone, Copy)]
pub struct Scientific<'a> {
    pub coefficient: &'a str,
    pub shift: u32,
}

impl Display for Scientific<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let (sign, digits) =
            self.coefficient.strip_prefix('-').map_or(("", self.coefficient), |rest| ("-", rest));
        let digits = digits.trim_start_matches('0');
        let (sign, digits) = if digits.is_empty() { ("", "0") } else { (sign, digits) };
        let (first, rest) = digits.split_at(1);
        f.write_str(sign)?;
        f.write_str(first)?;
        if !rest.is_empty() {
            f.write_char('.')?;
            f.write_str(rest)?;
        }
        write!(f, "E+{}", rest.len() as u64 + u64::from(self.shift))
    }
}

#[must_use]
pub fn shifted(text: &str, shift: u32) -> Option<&str> {
    let number = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = !whole.is_empty() && whole.bytes().all(|byte| byte.is_ascii_digit());
    if !digits || fraction.bytes().any(|byte| byte != b'0') {
        return None;
    }
    if whole.bytes().all(|byte| byte == b'0') {
        return Some("0");
    }
    let cut = whole.len().checked_sub(usize::try_from(shift).ok()?)?;
    let signed = text.len() - number.len() + cut;
    whole[cut..].bytes().all(|byte| byte == b'0').then(|| &text[..signed])
}

impl Display for JavaDecimal<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let text = self.text;
        let Ok(scale) = usize::try_from(self.scale) else {
            let shift = self.scale.unsigned_abs();
            return match shifted(text, shift) {
                Some(coefficient) => Display::fmt(&Scientific { coefficient, shift }, f),
                None => f.write_str(text),
            };
        };
        let (sign, number) = text.strip_prefix('-').map_or(("", text), |rest| ("-", rest));
        if !number.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.') {
            return f.write_str(text);
        }
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let pad = scale.saturating_sub(fraction.len());
        let digits = || whole.bytes().chain(fraction.bytes()).chain(repeat_n(b'0', pad));
        let total = whole.len() + fraction.len() + pad;
        let places = fraction.len() + pad;
        let leading = digits().take_while(|&digit| digit == b'0').count();
        let adjusted = total.saturating_sub(leading).max(1) as i64 - 1 - places as i64;
        if places == 0 || adjusted >= -6 {
            f.write_str(text)?;
            if pad > 0 && fraction.is_empty() {
                f.write_str(".")?;
            }
            return repeat_n('0', pad).try_for_each(|zero| f.write_char(zero));
        }
        let mut significant = digits().skip(leading.min(total - 1)).map(char::from);
        f.write_str(sign)?;
        if let Some(first) = significant.next() {
            f.write_char(first)?;
        }
        let mut rest = significant.peekable();
        if rest.peek().is_some() {
            f.write_str(".")?;
            rest.try_for_each(|digit| f.write_char(digit))?;
        }
        write!(f, "E{adjusted}")
    }
}

impl Serialize for JavaDecimal<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'a> JavaDecimal<'a> {
    #[must_use]
    pub fn exact(text: &'a str, scale: i32) -> Option<Self> {
        let Ok(places) = usize::try_from(scale) else {
            return shifted(text, scale.unsigned_abs()).map(|_| Self { text, scale });
        };
        let number = text.strip_prefix('-').unwrap_or(text);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
        let exact = !whole.is_empty() && digits(whole) && digits(fraction);
        (exact && fraction.len() <= places).then_some(Self { text, scale })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JsonNumber<T>(pub T);

impl<T: Display> Serialize for JsonNumber<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut short = ArrayString::<NUMBER>::new();
        let mut long = String::new();
        let text = if write!(short, "{}", self.0).is_ok() {
            short.as_str()
        } else {
            write!(long, "{}", self.0).map_err(S::Error::custom)?;
            long.as_str()
        };
        let raw = serde_json::from_str::<&RawValue>(text).map_err(S::Error::custom)?;
        raw.serialize(serializer)
    }
}

struct JavaHash(i32);

impl Write for JavaHash {
    fn write_str(&mut self, text: &str) -> Result {
        for unit in text.encode_utf16() {
            self.0 = self.0.wrapping_mul(31).wrapping_add(i32::from(unit));
        }
        Ok(())
    }
}

pub fn java_hash(text: impl Display) -> std::result::Result<i32, std::fmt::Error> {
    let mut hash = JavaHash(0);
    write!(hash, "{text}").map(|()| hash.0)
}

#[must_use]
pub fn java_compare(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

const REPLACEMENT: &[u8] = "\u{fffd}".as_bytes();

fn java_char(bytes: &[u8]) -> (usize, bool) {
    let continues = |at: usize| bytes.get(at).is_some_and(|byte| byte & 0xc0 == 0x80);
    let second = bytes.get(1).copied().unwrap_or_default();
    match bytes.first().copied().unwrap_or_default() {
        0..=0x7f => (1, true),
        0xc2..=0xdf if continues(1) => (2, true),
        lead @ 0xe0..=0xef => {
            let overlong = lead == 0xe0 && second & 0xe0 == 0x80;
            match bytes.len() {
                1 => (1, false),
                _ if overlong || !continues(1) => (1, false),
                2 => (2, false),
                _ if !continues(2) => (2, false),
                _ => (3, lead != 0xed || second < 0xa0),
            }
        }
        lead @ 0xf0..=0xf7 => {
            let first = lead > 0xf4
                || lead == 0xf0 && !(0x90..=0xbf).contains(&second)
                || lead == 0xf4 && second & 0xf0 != 0x80
                || !continues(1);
            match bytes.len() {
                1 => (1, false),
                _ if first => (1, false),
                2 => (2, false),
                _ if !continues(2) => (2, false),
                3 => (3, false),
                _ if !continues(3) => (3, false),
                _ => (4, true),
            }
        }
        _ => (1, false),
    }
}

pub fn java_utf8(bytes: &[u8], mut put: impl FnMut(&[u8])) {
    let mut at = 0;
    while at < bytes.len() {
        let (length, valid) = java_char(&bytes[at..]);
        put(if valid { &bytes[at..at + length] } else { REPLACEMENT });
        at += length;
    }
}

pub fn java_utf8_in_place(out: &mut Vec<u8>, start: usize) {
    if str::from_utf8(&out[start..]).is_ok() {
        return;
    }
    let end = out.len();
    let mut length = 0;
    java_utf8(&out[start..], |part| length += part.len());
    let grown = length - (end - start);
    out.resize(end + grown, 0);
    out.copy_within(start..end, start + grown);
    let (mut read, mut write) = (start + grown, start);
    while read < out.len() {
        let (length, valid) = java_char(&out[read..]);
        if valid {
            out.copy_within(read..read + length, write);
            write += length;
        } else {
            out[write..write + REPLACEMENT.len()].copy_from_slice(REPLACEMENT);
            write += REPLACEMENT.len();
        }
        read += length;
    }
}

#[derive(Debug)]
pub struct JavaText<T>(pub T);

impl<T: AsRef<str>> Ord for JavaText<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        java_compare(self.0.as_ref(), other.0.as_ref())
    }
}

impl<T: AsRef<str>> PartialOrd for JavaText<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: AsRef<str>> PartialEq for JavaText<T> {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref() == other.0.as_ref()
    }
}

impl<T: AsRef<str>> Eq for JavaText<T> {}

pub(crate) const fn spread(hash: i32) -> u32 {
    let hash = hash.cast_unsigned();
    hash ^ hash >> 16
}

#[derive(Debug, Default)]
pub struct JavaOrder {
    spreads: SmallVec<[u32; 32]>,
    bins: SmallVec<[u32; 64]>,
    order: SmallVec<[u32; 32]>,
}

impl JavaOrder {
    fn count(&mut self, buckets: u32, upto: usize) {
        self.bins.clear();
        self.bins.resize(buckets as usize, 0);
        let mask = buckets - 1;
        self.spreads.iter().take(upto).for_each(|spread| self.bins[(spread & mask) as usize] += 1);
    }

    pub fn sort(&mut self, start: u32, hashes: impl Iterator<Item = i32>) -> u32 {
        self.sort_by(start, hashes, |_, _| Ordering::Equal)
    }

    pub fn sort_by(
        &mut self,
        start: u32,
        hashes: impl Iterator<Item = i32>,
        compare: impl Fn(usize, usize) -> Ordering,
    ) -> u32 {
        self.spreads.clear();
        self.spreads.extend(hashes.map(spread));
        let mut buckets = start;
        let mut treed = false;
        self.count(buckets, 0);
        for at in 0..self.spreads.len() {
            let own = (self.spreads[at] & (buckets - 1)) as usize;
            let bin = self.bins[own];
            self.bins[own] += 1;
            treed |= bin >= 8 && buckets >= 64;
            let wide = bin >= 8 && buckets < 64;
            buckets <<= u32::from(wide);
            let full = (at + 1) * 4 > buckets as usize * 3;
            buckets <<= u32::from(full);
            if wide || full {
                self.count(buckets, at + 1);
            }
        }
        self.order.clear();
        if treed {
            let order = Table::order(start as usize, &self.spreads, compare);
            self.order.extend(order.into_iter().map(|at| at as u32));
            return buckets;
        }
        let mut next = 0;
        self.bins.iter_mut().for_each(|bin| (*bin, next) = (next, next + *bin));
        self.order.resize(self.spreads.len(), 0);
        let mask = buckets - 1;
        for (at, spread) in self.spreads.iter().enumerate() {
            let bin = &mut self.bins[(spread & mask) as usize];
            self.order[*bin as usize] = at as u32;
            *bin += 1;
        }
        buckets
    }

    pub fn order(&self) -> impl Iterator<Item = usize> + '_ {
        self.order.iter().map(|&at| at as usize)
    }

    pub fn into_order(self) -> impl Iterator<Item = usize> {
        self.order.into_iter().map(|at| at as usize)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct JavaDate {
    pub value: i64,
    pub unit: i64,
    pub form: Form,
}

impl JavaDate {
    #[must_use]
    pub const fn days(value: i64, form: Form) -> Self {
        Self { value, unit: DAY_MILLIS, form }
    }

    #[must_use]
    pub const fn millis(value: i64, form: Form) -> Self {
        Self { value, unit: 1, form }
    }
}

#[must_use]
pub const fn java_calendar(day: i64) -> (i64, i64, i64) {
    let julian = day + UNIX_JULIAN_DAY;
    let (century, rest) = if day >= GREGORIAN_DAY {
        let shifted = julian + 32_044;
        let centuries = (4 * shifted + 3).div_euclid(146_097);
        (100 * centuries, shifted - (146_097 * centuries).div_euclid(4))
    } else {
        (0, julian + 32_082)
    };
    let years = (4 * rest + 3).div_euclid(1461);
    let days = rest - (1461 * years).div_euclid(4);
    let month = (5 * days + 2).div_euclid(153);
    let date = days - (153 * month + 2).div_euclid(5) + 1;
    let year = century + years - 4800 + month / 10;
    let year = if year > 0 { year } else { 1 - year };
    (year, month + 3 - 12 * (month / 10), date)
}

struct ZonedDate<'z>(JavaDate, &'z JavaZone);

impl Display for JavaDate {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        Display::fmt(&ZonedDate(*self, &DEFAULT_ZONE), f)
    }
}

impl Display for ZonedDate<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let Self(date, zone) = self;
        let millis = date.value.saturating_mul(date.unit);
        let (shift, daylight) = zone.offset(millis);
        let name = zone.name(daylight);
        let millis = millis.saturating_add(shift * 1000);
        let (day, seconds) = (millis.div_euclid(DAY_MILLIS), millis.rem_euclid(DAY_MILLIS) / 1000);
        let (year, month, date) = java_calendar(day);
        let weekday = WEEKDAYS[(day + 4).rem_euclid(7) as usize];
        let (hours, minutes, seconds) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
        write!(
            f,
            "{weekday} {} {date:02} {hours:02}:{minutes:02}:{seconds:02} {name} {year}",
            MONTHS[(month - 1) as usize]
        )
    }
}

impl Serialize for JavaDate {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.form {
            Form::String => serialize_text(self, serializer),
            _ => serializer.serialize_i64(self.value),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{
        Form, JavaBytes, JavaDate, JavaDecimal, JavaFloat, JavaOrder, JavaReal, JavaZone,
        ZonedDate, java_compare, java_hash, java_utf8, java_utf8_in_place,
    };

    #[test]
    fn bytes_decode_like_new_string_utf_8() {
        let cases: [(&[u8], &str); 26] = [
            (&[0xED, 0xA0, 0x80], "R"),
            (&[0xE2, 0x82], "R"),
            (&[0xF0, 0x90, 0x80], "R"),
            (&[0xC0, 0xAF], "RR"),
            (&[0xF4, 0x90, 0x80, 0x80], "RRRR"),
            (&[0xE2, 0x82, 0x41], "RA"),
            (&[0xF0, 0x90, 0x41], "RA"),
            (&[0x80, 0x41], "RA"),
            (&[0xFF], "R"),
            (&[0xF8, 0x88, 0x80, 0x80, 0x80], "RRRRR"),
            (&[0xE0, 0x80, 0x80], "RRR"),
            (&[0xF0, 0x80, 0x80, 0x80], "RRRR"),
            (&[0xC2], "R"),
            (&[0xED, 0xA0, 0x41], "RA"),
            (&[0xED, 0xA0], "R"),
            (&[0xED, 0xBF, 0xBF, 0x41], "RA"),
            (&[0xE0, 0x9F, 0x80], "RRR"),
            (&[0xE0, 0xA0], "R"),
            (&[0xED], "R"),
            (&[0xF0, 0x8F, 0x80, 0x80], "RRRR"),
            (&[0xF4, 0x90], "RR"),
            (&[0xED, 0x9F, 0xBF], "\u{d7ff}"),
            (&[0xED, 0xA0, 0x80, 0xED, 0xB0, 0x80], "RR"),
            (&[0xF0, 0x90, 0x80, 0x41], "RA"),
            (&[0xE1, 0x80, 0xC0], "RR"),
            (&[0xF5, 0x80], "RR"),
        ];
        for (bytes, java) in cases {
            let java = java.replace('R', "\u{fffd}");
            let mut out = Vec::new();
            java_utf8(bytes, |part| out.extend_from_slice(part));
            assert_eq!(str::from_utf8(&out), Ok(java.as_str()), "{bytes:x?}");
            let mut out = b"ab".to_vec();
            out.extend_from_slice(bytes);
            out.extend_from_slice(b"\xC3\xA9z");
            java_utf8_in_place(&mut out, 1);
            assert_eq!(str::from_utf8(&out), Ok(format!("ab{java}\u{e9}z").as_str()), "{bytes:x?}");
        }
    }

    #[test]
    fn reals_print_like_java_to_string() {
        for (value, java) in [
            (f32::from_bits(1_242_795_585), "2417552.2"),
            (f32::from_bits(1_218_896_100), "341767.12"),
            (f32::from_bits(3_370_839_860), "-481145.62"),
            (f32::from_bits(3_341_989_392), "-45750.062"),
            (f32::from_bits(1), "1.4E-45"),
            (f32::from_bits(2), "2.8E-45"),
            (f32::from_bits(3), "4.2E-45"),
            (f32::from_bits(7), "9.8E-45"),
            (f32::from_bits(11), "1.5E-44"),
            (f32::from_bits(1_000), "1.401E-42"),
            (f32::from_bits(8_388_608), "1.1754944E-38"),
            (f32::from_bits(2_139_095_039), "3.4028235E38"),
            (f32::from_bits(1_050_253_722), "0.3"),
            (f32::from_bits(1_343_554_297), "1.0E10"),
            (f32::from_bits(2_137_108_966), "3.0E38"),
            (f32::from_bits(990_057_071), "0.002"),
            (f32::from_bits(981_668_463), "0.001"),
            (f32::from_bits(981_668_462), "9.999999E-4"),
            (f32::from_bits(1_259_902_591), "9999999.0"),
            (f32::from_bits(1_259_902_592), "1.0E7"),
            (f32::from_bits(1_206_984_794), "123456.7"),
            (f32::from_bits(1_036_831_949), "0.1"),
            (f32::from_bits(1_120_403_456), "100.0"),
            (f32::from_bits(1_065_353_216), "1.0"),
            (f32::from_bits(3_223_322_624), "-2.5"),
        ] {
            assert_eq!(JavaReal(value).to_string(), java, "{value:e}");
        }
        for (value, java) in [
            (f64::from_bits(13_722_468_064_597_901_312), "-5.960464477539063E-8"),
            (f64::from_bits(14_055_057_970_426_710_554), "-1.0413415822666912E15"),
            (f64::from_bits(14_007_506_890_548_760_832), "-7.099180973985312E11"),
            (f64::from_bits(1), "4.9E-324"),
            (f64::from_bits(2), "9.9E-324"),
            (f64::from_bits(3), "1.5E-323"),
            (f64::from_bits(5), "2.5E-323"),
            (f64::from_bits(9_218_868_437_227_405_311), "1.7976931348623157E308"),
            (f64::from_bits(4_950_912_855_330_343_670), "1.0E23"),
            (f64::from_bits(4_566_758_108_544_739_836), "0.002"),
            (f64::from_bits(4_599_075_939_470_750_516), "0.30000000000000004"),
            (f64::from_bits(4_711_630_319_722_168_320), "1.0E7"),
            (f64::from_bits(4_711_630_319_722_168_319), "9999999.999999998"),
            (f64::from_bits(4_616_583_683_022_153_318), "4.35"),
            (f64::from_bits(4_562_254_508_917_369_340), "0.001"),
            (f64::from_bits(4_638_355_772_470_722_560), "123.0"),
            (f64::from_bits(4_503_599_627_370_496), "2.2250738585072014E-308"),
        ] {
            assert_eq!(JavaReal(value).to_string(), java, "{value:e}");
        }
    }

    #[test]
    fn not_finite_reals_print_like_double_to_string() {
        assert_eq!(JavaReal(f64::NAN).to_string(), "NaN");
        assert_eq!(JavaReal(f32::INFINITY).to_string(), "Infinity");
        assert_eq!(JavaReal(f64::NEG_INFINITY).to_string(), "-Infinity");
        let json = |value, form| serde_json::to_string(&JavaFloat(value, form)).ok();
        assert_eq!(json(f64::NAN, Form::TEXT).as_deref(), Some(r#""NaN""#));
        assert_eq!(json(f64::NEG_INFINITY, Form::String).as_deref(), Some(r#""-Infinity""#));
        assert_eq!(json(f64::INFINITY, Form::Binary).as_deref(), Some("null"));
        assert_eq!(json(2.5, Form::TEXT).as_deref(), Some("2.5"));
    }

    #[test]
    fn strings_compare_by_utf_16_units_like_java() {
        assert_eq!("\u{ffff}".cmp("\u{10000}"), Ordering::Less);
        assert_eq!(java_compare("\u{ffff}", "\u{10000}"), Ordering::Greater);
        assert_eq!(java_compare("s.a", "s.b"), Ordering::Less);
    }

    fn utc(date: JavaDate) -> String {
        let zone = JavaZone::named("Etc/UTC").expect("zone");
        ZonedDate(date, &zone).to_string()
    }

    #[test]
    fn dates_print_in_the_zone_like_java() {
        let millis = [
            0,
            1_720_000_000_000,
            1_700_000_000_000,
            -2_208_988_800_000,
            -12_219_379_200_000,
            9_223_372_036_825_200_000,
            4_102_444_800_000,
        ];
        for (zone, java) in [
            (
                "Asia/Kolkata",
                "Thu Jan 01 05:30:00 IST 1970|Wed Jul 03 15:16:40 IST 2024|\
                Wed Nov 15 03:43:20 IST 2023|Mon Jan 01 05:21:10 IST 1900|\
                Thu Oct 04 05:30:00 IST 1582|Sun Aug 17 04:30:00 IST 292278994|\
                Fri Jan 01 05:30:00 IST 2100",
            ),
            (
                "America/New_York",
                "Wed Dec 31 19:00:00 EST 1969|Wed Jul 03 05:46:40 EDT 2024|\
                Tue Nov 14 17:13:20 EST 2023|Sun Dec 31 19:00:00 EST 1899|\
                Wed Oct 03 19:00:00 EST 1582|Sat Aug 16 18:00:00 EST 292278994|\
                Thu Dec 31 19:00:00 EST 2099",
            ),
            (
                "Europe/Berlin",
                "Thu Jan 01 01:00:00 CET 1970|Wed Jul 03 11:46:40 CEST 2024|\
                Tue Nov 14 23:13:20 CET 2023|Mon Jan 01 01:00:00 CET 1900|\
                Thu Oct 04 01:00:00 CET 1582|Sun Aug 17 00:00:00 CET 292278994|\
                Fri Jan 01 01:00:00 CET 2100",
            ),
        ] {
            let zone = JavaZone::named(zone).expect("zone");
            let dates = millis.map(|at| ZonedDate(JavaDate::millis(at, Form::String), &zone));
            assert!(dates.iter().map(ToString::to_string).eq(java.split('|')), "{zone:?}");
        }
        let zone = JavaZone::named("Etc/GMT+5").expect("zone");
        let date = ZonedDate(JavaDate::millis(0, Form::String), &zone).to_string();
        assert_eq!(date, "Wed Dec 31 19:00:00 GMT-05:00 1969");
    }

    #[test]
    fn zones_take_the_short_names_of_java() {
        let millis = [1_200_000_000_000, 1_720_000_000_000, -850_000_000_000];
        for (zone, java) in [
            (
                "America/Sao_Paulo",
                "Thu Jan 10 19:20:00 BRST 2008|Wed Jul 03 06:46:40 BRT 2024|\
                Sun Jan 24 21:53:20 BRT 1943",
            ),
            (
                "America/Argentina/Buenos_Aires",
                "Thu Jan 10 19:20:00 ARST 2008|Wed Jul 03 06:46:40 ART 2024|\
                Sun Jan 24 21:53:20 ARST 1943",
            ),
            (
                "Asia/Dubai",
                "Fri Jan 11 01:20:00 GST 2008|Wed Jul 03 13:46:40 GST 2024|\
                Mon Jan 25 04:53:20 GST 1943",
            ),
            (
                "Australia/Lord_Howe",
                "Fri Jan 11 08:20:00 LHDT 2008|Wed Jul 03 20:16:40 LHST 2024|\
                Mon Jan 25 10:53:20 LHST 1943",
            ),
            (
                "Asia/Kolkata",
                "Fri Jan 11 02:50:00 IST 2008|Wed Jul 03 15:16:40 IST 2024|\
                Mon Jan 25 07:23:20 IDT 1943",
            ),
        ] {
            assert_printed(zone, &millis, java);
        }
    }

    #[test]
    fn negative_saving_zones_name_their_hours_like_java() {
        let millis = [1_200_000_000_000, 1_720_000_000_000, -727_000_000_000];
        for (zone, java) in [
            (
                "Europe/Dublin",
                "Thu Jan 10 21:20:00 GMT 2008|Wed Jul 03 10:46:40 IST 2024|\
                Wed Dec 18 15:33:20 GMT 1946",
            ),
            (
                "Africa/Casablanca",
                "Thu Jan 10 21:20:00 WET 2008|Wed Jul 03 10:46:40 WEST 2024|\
                Wed Dec 18 15:33:20 WET 1946",
            ),
            (
                "Europe/Prague",
                "Thu Jan 10 22:20:00 CET 2008|Wed Jul 03 11:46:40 CEST 2024|\
                Wed Dec 18 15:33:20 CET 1946",
            ),
        ] {
            assert_printed(zone, &millis, java);
        }
    }

    #[test]
    fn java_only_and_custom_zones_print_like_java() {
        let millis = [1_720_000_000_000, 1_700_000_000_000];
        for (zone, java) in [
            ("IST", "Wed Jul 03 15:16:40 IST 2024|Wed Nov 15 03:43:20 IST 2023"),
            ("PST", "Wed Jul 03 02:46:40 PDT 2024|Tue Nov 14 14:13:20 PST 2023"),
            ("BST", "Wed Jul 03 15:46:40 BDT 2024|Wed Nov 15 04:13:20 BDT 2023"),
            ("SystemV/EST5", "Wed Jul 03 04:46:40 EST 2024|Tue Nov 14 17:13:20 EST 2023"),
            ("SystemV/YST9YDT", "Wed Jul 03 01:46:40 AKDT 2024|Tue Nov 14 13:13:20 AKST 2023"),
            ("GMT+5", "Wed Jul 03 14:46:40 GMT+05:00 2024|Wed Nov 15 03:13:20 GMT+05:00 2023"),
            ("GMT-0", "Wed Jul 03 09:46:40 GMT-00:00 2024|Tue Nov 14 22:13:20 GMT-00:00 2023"),
        ] {
            assert_printed(zone, &millis, java);
        }
        assert_printed(
            "SystemV/EST5EDT",
            &[127_051_200_000, 162_129_600_000, 162_907_200_000, 1_710_504_000_000],
            "Thu Jan 10 08:00:00 EDT 1974|Thu Feb 20 07:00:00 EST 1975|\
            Sat Mar 01 08:00:00 EDT 1975|Fri Mar 15 07:00:00 EST 2024",
        );
    }

    fn assert_printed(zone: &str, millis: &[i64], java: &str) {
        let zone = JavaZone::named(zone).expect("zone");
        let dates = millis.iter().map(|&at| ZonedDate(JavaDate::millis(at, Form::String), &zone));
        assert!(dates.map(|date| date.to_string()).eq(java.split('|')), "{zone:?}");
    }

    #[test]
    fn dates_print_like_java_util_date_in_utc() {
        for (millis, java) in [
            (0, "Thu Jan 01 00:00:00 UTC 1970"),
            (45_296_789, "Thu Jan 01 12:34:56 UTC 1970"),
            (9_223_372_036_825_200_000, "Sat Aug 16 23:00:00 UTC 292278994"),
            (-9_223_372_036_832_400_000, "Sun Dec 02 23:00:00 UTC 292269055"),
            (185_417_335_785_600_000, "Tue Jun 21 00:00:00 UTC 5877611"),
            (-185_541_640_502_400_000, "Thu Mar 03 00:00:00 UTC 5877491"),
            (-63_517_824_000_000, "Fri Mar 17 00:00:00 UTC 44"),
            (-12_219_379_200_000, "Thu Oct 04 00:00:00 UTC 1582"),
            (-12_219_292_800_000, "Fri Oct 15 00:00:00 UTC 1582"),
            (-62_135_596_800_000, "Mon Jan 03 00:00:00 UTC 1"),
            (-62_135_683_200_000, "Sun Jan 02 00:00:00 UTC 1"),
            (327_403_382_400_000, "Mon Jan 01 00:00:00 UTC 12345"),
        ] {
            assert_eq!(utc(JavaDate::millis(millis, Form::String)), java, "{millis}");
        }
        assert_eq!(utc(JavaDate::days(1, Form::String)), "Fri Jan 02 00:00:00 UTC 1970");
        assert_eq!(
            serde_json::to_string(&JavaDate::days(1, Form::TEXT)).ok().as_deref(),
            Some("1")
        );
    }

    #[test]
    fn decimals_print_like_big_decimal() {
        for (text, scale, java) in [
            ("12.50", 0, "12.50"),
            ("0.000001", 0, "0.000001"),
            ("0.0000001", 0, "1E-7"),
            ("-0.00000012", 0, "-1.2E-7"),
            ("0.00000010", 0, "1.0E-7"),
            ("0.000000000", 0, "0E-9"),
            ("1000", 0, "1000"),
            ("NaN", 2, "NaN"),
            ("1.5", 2, "1.50"),
            ("-7", 3, "-7.000"),
            ("0", 9, "0E-9"),
        ] {
            assert_eq!(JavaDecimal { text, scale }.to_string(), java, "{text}");
        }
    }

    #[test]
    fn bytes_print_a_java_style_name() {
        assert_eq!(JavaBytes::new([0, 255]).to_string(), "[B@3c0");
        assert_eq!(JavaBytes::new([]).to_string(), "[B@1");
    }

    #[test]
    fn hashes_match_java_strings() {
        assert_eq!(java_hash("s1.a"), Ok(3_474_577));
        assert_eq!(java_hash(format_args!("{}{}", "s1", ".a")), Ok(3_474_577));
        assert_eq!(java_hash("\u{1F600}"), Ok(1_772_899));
    }

    #[test]
    fn keys_follow_java_hash_map_order() {
        let ordered = |start, keys: &[&'static str]| {
            let mut order = JavaOrder::default();
            order.sort(start, keys.iter().map(|key| java_hash(key).unwrap_or_default()));
            order.order().map(|at| keys[at]).collect::<Vec<_>>()
        };
        let keys = ["s2.a", "s1.a", "public.orders", "public.items"];
        assert_eq!(ordered(16, &keys), ["public.items", "s1.a", "public.orders", "s2.a"]);
        assert_eq!(ordered(16, &["public.t3", "public.u"]), ["public.t3", "public.u"]);
        assert_eq!(ordered(32, &["public.t3", "public.u"]), ["public.u", "public.t3"]);
        let many =
            ["t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11", "t12"];
        let java =
            ["t4", "t5", "t6", "t7", "t8", "t9", "t10", "t12", "t11", "t0", "t1", "t2", "t3"];
        assert_eq!(ordered(16, &many), java);
        let java = ["t4", "t5", "t6", "t10", "t7", "t8", "t9", "t11", "t0", "t1", "t2", "t3"];
        assert_eq!(ordered(16, &many[..12]), java);
    }

    #[test]
    fn crowded_buckets_follow_java_tree_bins() {
        let halves = ["Aa", "BB"];
        let mut keys = Vec::new();
        for at in 0..60 {
            keys.push(format!("k{at}"));
            if at % 3 == 0 && at < 48 {
                let pairs = (0..4).map(|bit| halves[((at / 3) >> bit) & 1]).collect::<String>();
                keys.push(format!("p{pairs}"));
                keys.push(format!("q{pairs}"));
            }
        }
        let mut order = JavaOrder::default();
        let hashes = keys.iter().map(|key| java_hash(key).unwrap_or_default());
        order.sort_by(16, hashes, |left, right| java_compare(&keys[left], &keys[right]));
        let java = "53,50,55,54,59,58,63,47,12,2,60,7,72,17,22,62,42,27,67,32,52,37,77,57,65,64,0,3,68,4,5,70,8,69,9,74,10,73,13,78,14,75,15,80,79,81,83,82,85,84,6,11,1,16,19,87,76,21,61,41,26,66,46,31,71,51,36,56,18,86,23,89,20,88,25,91,24,90,29,28,33,30,34,38,35,40,39,44,43,48,45,49";
        assert_eq!(order.order().map(|at| at.to_string()).collect::<Vec<_>>().join(","), java);
        let shorts = (0..70)
            .map(|at| if at % 5 == 0 { at / 5 * 64 + 3 } else { at * 7 + 2 })
            .collect::<Vec<i32>>();
        order.sort_by(16, shorts.iter().copied(), |left, right| shorts[left].cmp(&shorts[right]));
        let java = "18,0,10,20,30,40,50,60,37,19,1,56,38,2,57,39,21,3,58,22,4,59,41,23,42,24,6,61,43,7,62,44,26,8,63,27,9,64,15,5,25,35,45,55,65,46,28,47,29,11,66,48,12,67,49,31,13,68,32,14,69,51,33,52,34,16,53,17,54,36";
        assert_eq!(order.order().map(|at| at.to_string()).collect::<Vec<_>>().join(","), java);
    }

    #[test]
    fn a_full_table_grows() {
        let names = || (0..13).map(|at| java_hash(format_args!("t{at}")).unwrap_or_default());
        let mut order = JavaOrder::default();
        assert_eq!(order.sort(16, names().take(12)), 16);
        assert_eq!(order.sort(16, names()), 32);
    }
}
