use std::fmt::{Display, Formatter, Result, Write};
use std::iter::repeat_n;

use serde::{Serialize, Serializer};
use smallvec::SmallVec;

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

const fn spread(hash: i32) -> u32 {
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
        self.spreads.clear();
        self.spreads.extend(hashes.map(spread));
        let mut buckets = start;
        self.count(buckets, 0);
        for at in 0..self.spreads.len() {
            let own = (self.spreads[at] & (buckets - 1)) as usize;
            let bin = self.bins[own];
            self.bins[own] += 1;
            let wide = bin >= 8 && buckets < 64;
            buckets <<= u32::from(wide);
            let full = (at + 1) * 4 > buckets as usize * 3;
            buckets <<= u32::from(full);
            if wide || full {
                self.count(buckets, at + 1);
            }
        }
        let mut next = 0;
        self.bins.iter_mut().for_each(|bin| (*bin, next) = (next, next + *bin));
        self.order.clear();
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
}

#[cfg(test)]
mod tests {
    use super::{JavaBytes, JavaDecimal, JavaOrder, java_hash};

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
    fn a_full_table_grows() {
        let names = || (0..13).map(|at| java_hash(format_args!("t{at}")).unwrap_or_default());
        let mut order = JavaOrder::default();
        assert_eq!(order.sort(16, names().take(12)), 16);
        assert_eq!(order.sort(16, names()), 32);
    }
}
