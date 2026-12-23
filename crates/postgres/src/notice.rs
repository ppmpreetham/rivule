use std::fmt::{Display, Write};

use rivule_core::{JavaOrder, java_hash};

use super::error::Error;

const BUCKETS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Empty,
    NoPrimaryKey,
    SqlException,
    Succeeded,
    UnknownSchema,
}

impl Completion {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Empty => "EMPTY",
            Self::NoPrimaryKey => "NO_PRIMARY_KEY",
            Self::SqlException => "SQL_EXCEPTION",
            Self::Succeeded => "SUCCEEDED",
            Self::UnknownSchema => "UNKNOWN_SCHEMA",
        }
    }

    pub const fn failed(error: &Error) -> Self {
        match error {
            Error::NoTable => Self::UnknownSchema,
            Error::NoKey => Self::NoPrimaryKey,
            _ => Self::SqlException,
        }
    }
}

pub fn listed<T: Display>(names: impl IntoIterator<Item = T>) -> String {
    let mut list = String::new();
    let written = names.into_iter().enumerate().try_for_each(|(at, name)| {
        let comma = if at == 0 { "" } else { "," };
        write!(list, "{comma}{name}")
    });
    written.map(|()| list).unwrap_or_default()
}

pub fn java_order(names: &[String], buckets: u32) -> impl Iterator<Item = &String> {
    let mut order = JavaOrder::default();
    let hashes = names.iter().map(|name| java_hash(name).unwrap_or_default());
    order.sort(buckets, hashes);
    order.into_order().map(|at| &names[at])
}

pub fn java_set(names: &[String]) -> String {
    let buckets = (names.len() * 4 / 3 + 1).max(BUCKETS).next_power_of_two();
    listed(java_order(names, u32::try_from(buckets).unwrap_or(u32::MAX)))
}

#[cfg(test)]
mod tests {
    use super::{java_set, listed};

    #[test]
    fn a_hash_set_lists_tables_by_bucket() {
        let names = ["s1.a", "s1.b", "s1.c", "s1.nokey"].map(String::from);
        assert_eq!(java_set(&names), "s1.a,s1.c,s1.b,s1.nokey");
        assert_eq!(listed(["a", "b"]), "a,b");
        assert_eq!(listed::<&str>([]), "");
    }
}
