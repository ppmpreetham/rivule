use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Write};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use serde::Deserialize;
use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Adjustment {
    #[default]
    None,
    Avro,
    AvroUnicode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Schema,
    Field,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Namer {
    pub adjustment: Adjustment,
    pub kind: Kind,
}

#[derive(Debug, thiserror::Error)]
#[error(
    "The Kafka Connect schema name '{original}' is not a valid Avro schema name and its replacement '{replacement}' conflicts with another different schema '{conflict}'"
)]
pub struct Conflict {
    pub original: Box<str>,
    pub replacement: Box<str>,
    pub conflict: Box<str>,
}

#[derive(Debug, Default)]
pub struct Adjuster {
    namer: Option<Namer>,
    replaced: HashMap<Box<str>, Box<str>>,
    seen: HashSet<Box<str>>,
}

const fn letter(unit: u16) -> bool {
    matches!(unit, 0x61..=0x7A | 0x41..=0x5A)
}

const fn digit(unit: u16) -> bool {
    matches!(unit, 0x30..=0x39)
}

fn any_digit(unit: u16) -> Option<char> {
    char::from_u32(u32::from(unit))
        .filter(|char| char.general_category() == GeneralCategory::DecimalNumber)
}

impl Namer {
    const fn unicode(self) -> bool {
        matches!(self.adjustment, Adjustment::AvroUnicode)
    }

    const fn first(self, unit: u16) -> bool {
        letter(unit) || (unit == 0x5F && !self.unicode())
    }

    const fn rest(self, unit: u16) -> bool {
        self.first(unit) || digit(unit) || (unit == 0x2E && matches!(self.kind, Kind::Schema))
    }

    fn replace(self, unit: u16, first: bool, out: &mut impl Write) -> fmt::Result {
        if !self.unicode() {
            out.write_char('_')?;
            if let Some(digit) = any_digit(unit).filter(|_| first) {
                out.write_char(digit)?;
            }
            return Ok(());
        }
        if unit <= 0xFF { write!(out, "_u00{unit:x}") } else { write!(out, "_u{unit:x}") }
    }

    #[must_use]
    pub fn is_valid(self, name: &str) -> bool {
        self.is_valid_units(name.encode_utf16())
    }

    pub fn is_valid_units(self, mut units: impl Iterator<Item = u16>) -> bool {
        units.next().is_none_or(|unit| self.first(unit)) && units.all(|unit| self.rest(unit))
    }

    pub fn write(self, name: &str, out: &mut impl Write) -> fmt::Result {
        self.write_units(name.encode_utf16(), out)
    }

    pub fn write_units(
        self,
        units: impl Iterator<Item = u16>,
        out: &mut impl Write,
    ) -> fmt::Result {
        for (at, unit) in units.enumerate() {
            let valid = if at == 0 { self.first(unit) } else { self.rest(unit) };
            match char::from_u32(u32::from(unit)) {
                Some(char) if valid => out.write_char(char)?,
                _ => self.replace(unit, at == 0, out)?,
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn adjust(self, name: &str) -> Cow<'_, str> {
        if self.is_valid(name) {
            return Cow::Borrowed(name);
        }
        let mut out = String::with_capacity(name.len() + 8);
        let _ = self.write(name, &mut out);
        Cow::Owned(out)
    }
}

impl Adjuster {
    #[must_use]
    pub fn new(adjustment: Adjustment, kind: Kind) -> Self {
        let namer = (adjustment != Adjustment::None).then_some(Namer { adjustment, kind });
        Self { namer, replaced: HashMap::new(), seen: HashSet::new() }
    }

    #[must_use]
    pub const fn namer(&self) -> Option<Namer> {
        self.namer
    }

    pub fn adjust<'a>(&mut self, name: &'a str) -> Result<Cow<'a, str>, Conflict> {
        let Some(namer) = self.namer else { return Ok(Cow::Borrowed(name)) };
        let adjusted = namer.adjust(name);
        if let Cow::Owned(replacement) = &adjusted {
            self.remember(name, replacement)?;
        }
        Ok(adjusted)
    }

    pub fn remember(&mut self, original: &str, replacement: &str) -> Result<(), Conflict> {
        if self.seen.contains(original) {
            return Ok(());
        }
        self.seen.insert(original.into());
        match self.replaced.insert(replacement.into(), original.into()) {
            Some(conflict) if *conflict != *original => {
                tracing::error!(
                    "The Kafka Connect schema name '{original}' is not a valid Avro schema name and its replacement '{replacement}' conflicts with another different schema '{conflict}'"
                );
                Err(Conflict {
                    original: original.into(),
                    replacement: replacement.into(),
                    conflict,
                })
            }
            _ => {
                tracing::warn!(
                    "The Kafka Connect schema name '{original}' is not a valid Avro schema name, so replacing with '{replacement}'"
                );
                Ok(())
            }
        }
    }
}

#[derive(Debug)]
pub struct FieldNamers([Adjuster; 2]);

impl Default for FieldNamers {
    fn default() -> Self {
        Self(
            [Adjustment::Avro, Adjustment::AvroUnicode]
                .map(|mode| Adjuster::new(mode, Kind::Field)),
        )
    }
}

static SHARED: LazyLock<Mutex<FieldNamers>> = LazyLock::new(Mutex::default);

impl FieldNamers {
    pub fn shared() -> MutexGuard<'static, Self> {
        SHARED.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&mut self, adjustment: Adjustment) -> Option<&mut Adjuster> {
        self.0
            .iter_mut()
            .find(|adjuster| adjuster.namer.is_some_and(|namer| namer.adjustment == adjustment))
    }

    pub fn adjust<'a>(
        &mut self,
        adjustment: Adjustment,
        name: &'a str,
    ) -> Result<Cow<'a, str>, Conflict> {
        match self.get(adjustment) {
            Some(adjuster) => adjuster.adjust(name),
            None => Ok(Cow::Borrowed(name)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Adjuster, Adjustment, FieldNamers, Kind, Namer};

    fn adjust(adjustment: Adjustment, kind: Kind, name: &str) -> String {
        Namer { adjustment, kind }.adjust(name).into_owned()
    }

    #[test]
    fn schema_names_follow_the_avro_rules_of_debezium() {
        let avro = |name| adjust(Adjustment::Avro, Kind::Schema, name);
        assert_eq!(avro("my-db.public.t-1.Value"), "my_db.public.t_1.Value");
        assert_eq!(avro("1st.x"), "_1st.x");
        assert_eq!(avro("_ok.a_b"), "_ok.a_b");
        assert_eq!(avro("caf\u{e9}"), "caf_");
        assert_eq!(avro("a\u{1F600}"), "a__");
        let unicode = |name| adjust(Adjustment::AvroUnicode, Kind::Schema, name);
        assert_eq!(unicode("_a_b-c.d"), "_u005fa_u005fb_u002dc.d");
        assert_eq!(unicode("1x"), "_u0031x");
        assert_eq!(unicode("a\u{1ab}\u{2603}"), "a_u1ab_u2603");
    }

    #[test]
    fn field_names_also_replace_dots() {
        assert_eq!(adjust(Adjustment::Avro, Kind::Field, "a.b-c"), "a_b_c");
        assert_eq!(adjust(Adjustment::Avro, Kind::Field, "9lives"), "_9lives");
        assert_eq!(adjust(Adjustment::Avro, Kind::Field, "\u{663}x"), "_\u{663}x");
        assert_eq!(adjust(Adjustment::Avro, Kind::Field, "\u{2167}x"), "_x");
        assert_eq!(adjust(Adjustment::AvroUnicode, Kind::Field, "a.b_c"), "a_u002eb_u005fc");
    }

    #[test]
    fn two_names_with_one_replacement_conflict() {
        let mut adjuster = Adjuster::new(Adjustment::Avro, Kind::Field);
        assert_eq!(adjuster.adjust("a-b").expect("adjusted"), "a_b");
        assert_eq!(adjuster.adjust("a-b").expect("adjusted again"), "a_b");
        assert_eq!(adjuster.adjust("a_b").expect("already valid"), "a_b");
        let conflict = adjuster.adjust("a.b").expect_err("conflict");
        assert_eq!(&*conflict.conflict, "a-b");
        assert_eq!(adjuster.adjust("a.b").expect("reported once"), "a_b");
        assert_eq!(&*adjuster.adjust("a b").expect_err("conflict").conflict, "a.b");
        let mut none = Adjuster::new(Adjustment::None, Kind::Schema);
        assert_eq!(none.adjust("a-b").expect("unchanged"), "a-b");
    }

    #[test]
    fn field_namers_keep_one_memory_per_mode() {
        let mut namers = FieldNamers::default();
        assert_eq!(namers.adjust(Adjustment::Avro, "a-b").expect("adjusted"), "a_b");
        assert_eq!(namers.adjust(Adjustment::AvroUnicode, "a.b").expect("other mode"), "a_u002eb");
        let avro = namers.get(Adjustment::Avro).expect("avro");
        assert_eq!(&*avro.remember("a.b", "a_b").expect_err("conflict").conflict, "a-b");
        assert!(avro.remember("a.b", "a_b").is_ok());
        assert_eq!(namers.adjust(Adjustment::None, "a-b").expect("unchanged"), "a-b");
        assert!(namers.get(Adjustment::None).is_none());
    }

    #[test]
    fn shared_field_namers_remember_names_for_the_whole_process_like_java() {
        let first = FieldNamers::shared().adjust(Adjustment::Avro, "shared-namer").map(|_| ());
        assert!(first.is_ok());
        let other = std::thread::spawn(|| {
            FieldNamers::shared().adjust(Adjustment::Avro, "shared.namer").map(|_| ())
        });
        let conflict = other.join().expect("joined").expect_err("conflict");
        assert_eq!(&*conflict.conflict, "shared-namer");
    }
}
