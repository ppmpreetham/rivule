use std::fmt::{Display, Formatter, Result, Write};
use std::iter::repeat_n;

use serde::{Serialize, Serializer};

#[derive(Debug, Clone, Copy)]
pub struct JavaBytes<'a>(pub &'a [u8]);

impl Display for JavaBytes<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let hash = self.0.iter().fold(1_i32, |hash, &byte| {
            hash.wrapping_mul(31).wrapping_add(i32::from(byte.cast_signed()))
        });
        write!(f, "[B@{hash:x}")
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
    pub scale: usize,
}

impl Display for JavaDecimal<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let text = self.text;
        let (sign, number) = text.strip_prefix('-').map_or(("", text), |rest| ("-", rest));
        if !number.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.') {
            return f.write_str(text);
        }
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let pad = self.scale.saturating_sub(fraction.len());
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

#[cfg(test)]
mod tests {
    use super::{JavaBytes, JavaDecimal};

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
        assert_eq!(JavaBytes(&[0, 255]).to_string(), "[B@3c0");
        assert_eq!(JavaBytes(&[]).to_string(), "[B@1");
    }
}
