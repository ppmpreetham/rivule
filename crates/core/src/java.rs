use std::fmt::{Display, Formatter, Result};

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
pub struct JavaDecimal<'a>(pub &'a str);

impl Display for JavaDecimal<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let (sign, number) = self.0.strip_prefix('-').map_or(("", self.0), |rest| ("-", rest));
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let digits = || whole.bytes().chain(fraction.bytes());
        let leading = digits().take_while(|&digit| digit == b'0').count();
        let count = (whole.len() + fraction.len()).saturating_sub(leading).max(1);
        let adjusted = count as i64 - 1 - fraction.len() as i64;
        if fraction.is_empty()
            || adjusted >= -6
            || !number.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.')
        {
            return f.write_str(self.0);
        }
        let mut significant =
            digits().skip(leading.min(whole.len() + fraction.len() - 1)).map(char::from);
        f.write_str(sign)?;
        if let Some(first) = significant.next() {
            write!(f, "{first}")?;
        }
        let mut rest = significant.peekable();
        if rest.peek().is_some() {
            f.write_str(".")?;
            rest.try_for_each(|digit| write!(f, "{digit}"))?;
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
        for (text, java) in [
            ("12.50", "12.50"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1E-7"),
            ("-0.00000012", "-1.2E-7"),
            ("0.00000010", "1.0E-7"),
            ("0.000000000", "0E-9"),
            ("1000", "1000"),
            ("NaN", "NaN"),
        ] {
            assert_eq!(JavaDecimal(text).to_string(), java, "{text}");
        }
    }

    #[test]
    fn bytes_print_a_java_style_name() {
        assert_eq!(JavaBytes(&[0, 255]).to_string(), "[B@3c0");
        assert_eq!(JavaBytes(&[]).to_string(), "[B@1");
    }
}
