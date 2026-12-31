use std::fmt::{self, Display, Formatter, Write};

use arrayvec::{ArrayString, ArrayVec};
use md2::Md2;
use md5::Md5;
use rivule_core::{HexText, Reshape, serialize_text};
use serde::ser::Error as _;
use serde::{Serialize, Serializer};
use sha1::Sha1;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512, Sha512_224, Sha512_256};
use sha3::{Sha3_224, Sha3_256, Sha3_384, Sha3_512};

use super::config::{Action, BinaryMode, Config, DecimalMode, Hashing};
use super::error::Error;
use super::value::{JsonPair, Marker, Value};

const STREAM_HEADER: [u8; 4] = [0xac, 0xed, 0x00, 0x05];
const SHORT_STRING: u8 = 0x74;
const LONG_STRING: u8 = 0x7c;

#[derive(Debug)]
pub enum Mapping {
    Truncate(usize),
    Mask(Box<str>),
    Hash(Hash),
}

#[derive(Debug)]
pub struct Hash {
    algorithm: Algorithm,
    salt: Box<[u8]>,
    v2: bool,
    length: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
enum Algorithm {
    Md2,
    Md5,
    Sha1,
    Sha224,
    Sha256,
    Sha384,
    Sha512,
    Sha512By224,
    Sha512By256,
    Sha3By224,
    Sha3By256,
    Sha3By384,
    Sha3By512,
}

impl Algorithm {
    fn named(name: &str) -> Option<Self> {
        let names = [
            (Self::Md2, &["MD2"][..], "1.2.840.113549.2.2"),
            (Self::Md5, &["MD5"], "1.2.840.113549.2.5"),
            (Self::Sha1, &["SHA-1", "SHA", "SHA1"], "1.3.14.3.2.26"),
            (Self::Sha224, &["SHA-224", "SHA224"], "2.16.840.1.101.3.4.2.4"),
            (Self::Sha256, &["SHA-256", "SHA256"], "2.16.840.1.101.3.4.2.1"),
            (Self::Sha384, &["SHA-384", "SHA384"], "2.16.840.1.101.3.4.2.2"),
            (Self::Sha512, &["SHA-512", "SHA512"], "2.16.840.1.101.3.4.2.3"),
            (Self::Sha512By224, &["SHA-512/224", "SHA512/224"], "2.16.840.1.101.3.4.2.5"),
            (Self::Sha512By256, &["SHA-512/256", "SHA512/256"], "2.16.840.1.101.3.4.2.6"),
            (Self::Sha3By224, &["SHA3-224"], "2.16.840.1.101.3.4.2.7"),
            (Self::Sha3By256, &["SHA3-256"], "2.16.840.1.101.3.4.2.8"),
            (Self::Sha3By384, &["SHA3-384"], "2.16.840.1.101.3.4.2.9"),
            (Self::Sha3By512, &["SHA3-512"], "2.16.840.1.101.3.4.2.10"),
        ];
        let known = |(_, aliases, oid): &&(Self, &[&str], &str)| {
            let prefixed = name.get(..4).is_some_and(|prefix| prefix.eq_ignore_ascii_case("OID."));
            *oid == if prefixed { name.get(4..).unwrap_or(name) } else { name }
                || aliases.iter().any(|alias| alias.eq_ignore_ascii_case(name))
        };
        names.iter().find(known).map(|(algorithm, ..)| *algorithm)
    }
}

impl Mapping {
    pub fn new(action: Action<'_>, string: bool, length: i32) -> Result<Option<Self>, Error> {
        Ok(match action {
            Action::Truncate(limit) if truncates(limit, length) => Some(Self::Truncate(limit)),
            Action::Mask(count) if string => Some(Self::Mask("*".repeat(count).into())),
            Action::Hash(hashing) if string => Some(Self::Hash(Hash::new(hashing, length)?)),
            Action::Truncate(_) | Action::Mask(_) | Action::Hash(_) | Action::Propagate => None,
        })
    }

    pub fn apply<'a>(&'a self, value: Value<'a>, config: &Config) -> Mapped<'a> {
        match (self, value) {
            (_, Value::Failed(failed)) => Mapped::Plain(Value::Failed(failed)),
            (Self::Mask(mask), _) => Mapped::Plain(Value::Text(mask)),
            (Self::Hash(hash), Value::Text(text)) => Mapped::Hashed(text, hash),
            (Self::Hash(_), value) => Mapped::Plain(value),
            (Self::Truncate(limit), value) => truncated(value, *limit, config),
        }
    }
}

pub fn truncates(limit: usize, length: i32) -> bool {
    usize::try_from(length).ok().is_none_or(|length| length > limit)
}

fn truncated<'a>(value: Value<'a>, limit: usize, config: &Config) -> Mapped<'a> {
    match value {
        Value::Text(text) => Mapped::Plain(Value::Text(cut(text, limit))),
        Value::Hex(hex) if config.binary == BinaryMode::Bytes => {
            let end = hex.text.len().min(limit.saturating_mul(2));
            Mapped::Plain(Value::Hex(HexText { text: &hex.text[..end], ..hex }))
        }
        Value::Unknown(unknown) if let Some(cut) = unknown.truncated(limit) => {
            Mapped::Plain(Value::Unknown(cut))
        }
        Value::Money(_) if config.decimal != DecimalMode::String => Mapped::Plain(value),
        Value::Iso(_)
        | Value::IsoDate(_)
        | Value::Span(_)
        | Value::Money(_)
        | Value::Padded(_)
        | Value::HstoreText(_)
        | Value::Hex(_)
        | Value::Unknown(_)
        | Value::Single(Marker::Json(_)) => Mapped::Cut(value, limit),
        value => Mapped::Plain(value),
    }
}

pub fn cut(text: &str, limit: usize) -> &str {
    let mut units = 0;
    let mut over = text.char_indices().skip_while(|(_, char)| {
        units += char.len_utf16();
        units <= limit
    });
    over.next().map_or(text, |(end, _)| &text[..end])
}

#[derive(Debug)]
pub enum Mapped<'a> {
    Plain(Value<'a>),
    Cut(Value<'a>, usize),
    Hashed(&'a str, &'a Hash),
}

pub struct Shaping<'a, 's> {
    pub mapped: Mapped<'a>,
    pub reshape: Reshape<'s>,
}

impl Serialize for Shaping<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.mapped {
            Mapped::Plain(value) => value.reshaped(self.reshape).serialize(serializer),
            mapped => mapped.serialize(serializer),
        }
    }
}

impl Serialize for Mapped<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (value, limit) = match self {
            Self::Plain(value) => return value.serialize(serializer),
            Self::Hashed(text, hash) => {
                return serializer.serialize_str(&hash.hex(text).map_err(S::Error::custom)?);
            }
            Self::Cut(value, limit) => (value, *limit),
        };
        let pair;
        let text: &dyn Display = match value {
            Value::Iso(iso) => iso,
            Value::IsoDate(date) => date,
            Value::Span(span) => span,
            Value::Money(money) => money,
            Value::Padded(padded) => padded,
            Value::HstoreText(hstore) => hstore,
            Value::Hex(hex) => hex,
            Value::Unknown(unknown) => unknown,
            Value::Single(Marker::Json(text)) => {
                pair = JsonPair(text);
                &pair
            }
            value => return value.serialize(serializer),
        };
        serialize_text(&Limited { text, limit }, serializer)
    }
}

struct Limited<'a> {
    text: &'a dyn Display,
    limit: usize,
}

impl Display for Limited<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(Budget { out: f, left: self.limit }, "{}", self.text)
    }
}

struct Budget<'f, 'o> {
    out: &'f mut Formatter<'o>,
    left: usize,
}

impl Write for Budget<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let kept = cut(text, self.left);
        self.left = if kept.len() < text.len() {
            0
        } else {
            self.left - kept.chars().map(char::len_utf16).sum::<usize>()
        };
        self.out.write_str(kept)
    }
}

impl Hash {
    fn new(hashing: &Hashing, length: i32) -> Result<Self, Error> {
        let algorithm = Algorithm::named(&hashing.algorithm)
            .ok_or_else(|| Error::Algorithm(hashing.algorithm.as_str().into()))?;
        Ok(Self {
            algorithm,
            salt: hashing.salt.as_bytes().into(),
            v2: hashing.v2,
            length: usize::try_from(length).ok().filter(|&length| length > 0),
        })
    }

    pub fn hex(&self, text: &str) -> Result<ArrayString<128>, fmt::Error> {
        let mut hex = ArrayString::new();
        self.write(text, &mut hex)?;
        hex.truncate(cut(&hex, self.length.unwrap_or(usize::MAX)).len());
        Ok(hex)
    }

    fn write(&self, text: &str, hex: &mut ArrayString<128>) -> fmt::Result {
        match self.algorithm {
            Algorithm::Md2 => self.digest::<Md2>(text, hex),
            Algorithm::Md5 => self.digest::<Md5>(text, hex),
            Algorithm::Sha1 => self.digest::<Sha1>(text, hex),
            Algorithm::Sha224 => self.digest::<Sha224>(text, hex),
            Algorithm::Sha256 => self.digest::<Sha256>(text, hex),
            Algorithm::Sha384 => self.digest::<Sha384>(text, hex),
            Algorithm::Sha512 => self.digest::<Sha512>(text, hex),
            Algorithm::Sha512By224 => self.digest::<Sha512_224>(text, hex),
            Algorithm::Sha512By256 => self.digest::<Sha512_256>(text, hex),
            Algorithm::Sha3By224 => self.digest::<Sha3_224>(text, hex),
            Algorithm::Sha3By256 => self.digest::<Sha3_256>(text, hex),
            Algorithm::Sha3By384 => self.digest::<Sha3_384>(text, hex),
            Algorithm::Sha3By512 => self.digest::<Sha3_512>(text, hex),
        }
    }

    fn digest<D: Digest>(&self, text: &str, hex: &mut ArrayString<128>) -> fmt::Result {
        let mut digest = D::new_with_prefix(&self.salt);
        if self.v2 {
            digest.update(text.as_bytes());
        } else {
            serialized(text, |bytes| digest.update(bytes));
        }
        digest.finalize().iter().try_for_each(|byte| write!(hex, "{byte:02x}"))
    }
}

const fn modified_utf8(unit: u16) -> ([u8; 3], usize) {
    let [high, low] = unit.to_be_bytes();
    let middle = (unit >> 6 & 0x3f) as u8;
    match unit {
        0x0001..=0x007f => ([low, 0, 0], 1),
        0x0000 | 0x0080..=0x07ff => ([0xc0 | (unit >> 6) as u8, 0x80 | low & 0x3f, 0], 2),
        _ => ([0xe0 | high >> 4, 0x80 | middle, 0x80 | low & 0x3f], 3),
    }
}

fn serialized(text: &str, mut update: impl FnMut(&[u8])) {
    let length = text.encode_utf16().map(|unit| modified_utf8(unit).1 as u64).sum::<u64>();
    update(&STREAM_HEADER);
    if let Ok(short) = u16::try_from(length) {
        update(&[SHORT_STRING]);
        update(&short.to_be_bytes());
    } else {
        update(&[LONG_STRING]);
        update(&length.to_be_bytes());
    }
    let mut buffer = ArrayVec::<u8, 255>::new();
    for (bytes, size) in text.encode_utf16().map(modified_utf8) {
        if buffer.remaining_capacity() < size {
            update(&buffer);
            buffer.clear();
        }
        buffer.extend(bytes.into_iter().take(size));
    }
    update(&buffer);
}

#[cfg(test)]
mod tests {

    use rivule_core::Form;
    use serde_json::{Value as Json, json, to_value};

    use super::super::config::{Action, Config, sample};
    use super::super::kind::{Kind, Text, Width};
    use super::super::value::{Setup, Value};
    use super::{Algorithm, Hash, Hashing, Mapping, cut, truncates};

    fn mapped(config: &Config, action: Action<'_>, kind: Kind, text: Option<&str>) -> Json {
        let setup = Setup { config, form: Form::TEXT };
        let mapping = Mapping::new(action, true, -1).expect("mapping").expect("a mapping");
        let value =
            text.map_or(Value::Null, |text| Value::new(kind, false, text, setup).expect(text));
        to_value(mapping.apply(value, config)).expect("json")
    }

    fn hashed(algorithm: &str, salt: &str, v2: bool, length: i32, text: &str) -> String {
        let hashing = Hashing { algorithm: algorithm.into(), salt: salt.into(), v2 };
        let hash = Hash::new(&hashing, length).expect("a known algorithm");
        hash.hex(text).expect("room for the digest").to_string()
    }

    #[test]
    fn hashes_match_java_mask_strings() {
        let long = "x".repeat(70_000);
        for (algorithm, salt, v2, length, text, java) in [
            (
                "SHA-256",
                "salt",
                false,
                -1,
                "hello",
                "af5843a0f0e728ab0332c8888b6e1190bfb79e584f0d40538de8f10df6ef29c6",
            ),
            (
                "SHA-256",
                "salt",
                false,
                -1,
                "a\0b",
                "bdc7f913ce6aff17f08342a233b29e3baeb2bab699ae7dd8acdb7d2dddf810ff",
            ),
            (
                "SHA-256",
                "salt",
                false,
                -1,
                "smile \u{1F600}",
                "1d06fd91e8245ef3afd72925a330bf52605a05b4db63fc2ff16c63adc47693a9",
            ),
            (
                "SHA-256",
                "salt",
                false,
                -1,
                &long,
                "7fab0c0461220b8c55bbb93baf32883ff3a4680ded26e5063b3e5aa09c98a713",
            ),
            ("SHA-256", "salt", false, 10, "hello", "af5843a0f0"),
            (
                "SHA-256",
                "salt",
                true,
                -1,
                "hello",
                "cd31b3b98ece60cb739c0bf770b2de892ae0ad133f645513c3d83f08757a843a",
            ),
            (
                "SHA-256",
                "salt",
                true,
                -1,
                "smile \u{1F600}",
                "8c0ef337524211e6eaa94ab69c13df974cd81f5e0bbe0b71b54c4a053aec789a",
            ),
            ("md5", "s.a.l.t", false, -1, "a\0b", "f32e3a653c56838e28b01f58d887d0ab"),
            ("SHA1", "", true, -1, "hello", "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d"),
            (
                "SHA3-256",
                "k",
                false,
                -1,
                "smile \u{1F600}",
                "4942cca20c911e3493cf3c43dbeeb8fa86fa945950ef2d48b4c6f070675d44c3",
            ),
            ("MD2", "q", false, -1, "hello", "5320de97cd8a36fe9cf647a41e4f7ebb"),
        ] {
            assert_eq!(hashed(algorithm, salt, v2, length, text), java, "{algorithm} {v2}");
        }
    }

    #[test]
    fn values_are_masked_truncated_and_hashed() {
        let plain = sample("");
        let text = Kind::Text(Text::Plain);
        let zoned = Kind::TimestampTz { width: None };
        assert_eq!(mapped(&plain, Action::Mask(3), text, None), json!("***"));
        assert_eq!(
            mapped(&plain, Action::Truncate(3), text, Some("h\u{e9}llo")),
            json!("h\u{e9}l")
        );
        let moment = Some("2024-05-06 07:08:09+00");
        assert_eq!(mapped(&plain, Action::Truncate(4), zoned, moment), json!("2024"));
        assert_eq!(
            mapped(&plain, Action::Truncate(2), Kind::Bytes, Some("\\x010203")),
            json!("AQI=")
        );
        assert_eq!(
            mapped(&plain, Action::Truncate(3), Kind::Unknown, Some("(1,abc)")),
            json!("KDEs")
        );
        assert_eq!(
            mapped(&plain, Action::Truncate(1), Kind::Int(Width::Int), Some("12")),
            json!(12)
        );
        let base64 = sample("debezium.source.binary.handling.mode=base64");
        assert_eq!(
            mapped(&base64, Action::Truncate(2), Kind::Bytes, Some("\\x010203")),
            json!("AQ")
        );
        let hex = sample("debezium.source.binary.handling.mode=hex");
        assert_eq!(mapped(&hex, Action::Truncate(3), Kind::Unknown, Some("(1,abc)")), json!("283"));
        let hashing = Hashing { algorithm: "SHA-256".into(), salt: "salt".into(), v2: true };
        let hash = mapped(&plain, Action::Hash(&hashing), text, Some("hello"));
        assert_eq!(hash, json!("cd31b3b98ece60cb739c0bf770b2de892ae0ad133f645513c3d83f08757a843a"));
        assert_eq!(mapped(&plain, Action::Hash(&hashing), text, None), Json::Null);
    }

    #[test]
    fn algorithms_use_java_names() {
        assert!(Algorithm::named("sha-512/256").is_some() && Algorithm::named("SHA").is_some());
        assert!(Algorithm::named("SHA3256").is_none() && Algorithm::named("BLAKE2").is_none());
        let oid = |name: &str| Algorithm::named(name).map(|algorithm| format!("{algorithm:?}"));
        assert_eq!(oid("2.16.840.1.101.3.4.2.1").as_deref(), Some("Sha256"));
        assert_eq!(oid("oid.2.16.840.1.101.3.4.2.10").as_deref(), Some("Sha3By512"));
        assert_eq!(oid("OID.1.3.14.3.2.26").as_deref(), Some("Sha1"));
        assert_eq!(oid("OID.").as_deref(), None);
        let hashing = Hashing { algorithm: "BLAKE2".into(), salt: String::new(), v2: false };
        let error = Hash::new(&hashing, -1).map(|_| ()).map_err(|error| error.to_string());
        assert_eq!(
            error,
            Err("java.security.NoSuchAlgorithmException: BLAKE2 MessageDigest not available".into())
        );
    }

    #[test]
    fn cuts_count_java_chars() {
        assert_eq!(cut("abcdef", 3), "abc");
        assert_eq!(cut("ab", 3), "ab");
        assert_eq!(cut("a\u{1F600}b", 2), "a");
        assert_eq!(cut("a\u{1F600}b", 3), "a\u{1F600}");
        assert_eq!(cut("\u{e9}t\u{e9}", 2), "\u{e9}t");
    }

    #[test]
    fn short_columns_are_not_truncated() {
        assert!(truncates(5, -1) && truncates(5, 6) && truncates(5, i32::MAX));
        assert!(!truncates(5, 5) && !truncates(5, 0));
    }
}
