use std::cmp::Ordering;
use std::fmt::{Display, Write};

use rivule_core::{JavaOrder, java_compare, java_hash};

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
    order.sort_by(buckets, hashes, |left, right| java_compare(&names[left], &names[right]));
    order.into_order().map(|at| &names[at])
}

pub fn java_set(names: &[String]) -> String {
    let buckets = (names.len() * 4 / 3 + 1).max(BUCKETS).next_power_of_two();
    listed(java_order(names, u32::try_from(buckets).unwrap_or(u32::MAX)))
}

pub fn table_ids<F: Fn(usize, usize) -> Ordering>(
    hashes: &[i32],
    compare: F,
) -> impl Iterator<Item = usize> + use<F> {
    let mut order = JavaOrder::default();
    order.sort_by(16, hashes.iter().copied(), compare);
    let spread =
        |at: usize| (hashes[at].cast_unsigned() ^ hashes[at].cast_unsigned() >> 16) as usize;
    let mut bins = (0..BUCKETS).map(|_| Vec::new()).collect::<Vec<_>>();
    for (count, at) in order.into_order().enumerate() {
        let mask = bins.len() - 1;
        bins[spread(at) & mask].push(at);
        if (count + 1) * 4 >= bins.len() * 3 {
            bins = grown(bins, spread);
        }
    }
    bins.into_iter().flatten()
}

fn grown(bins: Vec<Vec<usize>>, spread: impl Fn(usize) -> usize) -> Vec<Vec<usize>> {
    let size = bins.len();
    let mut grown = (0..size * 2).map(|_| Vec::new()).collect::<Vec<_>>();
    for (at, bin) in bins.into_iter().enumerate() {
        let high = |&node: &usize| spread(node) & size != 0;
        let Some(last) = bin.last().map(high) else { continue };
        let run = bin.iter().rposition(|node| high(node) != last).map_or(0, |at| at + 1);
        for node in bin[..run].iter().rev() {
            grown[at + size * usize::from(high(node))].push(*node);
        }
        grown[at + size * usize::from(last)].extend_from_slice(&bin[run..]);
    }
    grown
}

#[cfg(test)]
mod tests {
    use rivule_core::{java_compare, java_hash};

    use super::{java_order, java_set, listed, table_ids};

    #[test]
    fn crowded_buckets_order_names_like_java_tree_bins() {
        let halves = ["Aa", "BB"];
        let mut names = Vec::new();
        for at in 0..60 {
            names.push(format!("k{at}"));
            if at % 3 == 0 && at < 48 {
                let pairs = (0..4).map(|bit| halves[((at / 3) >> bit) & 1]).collect::<String>();
                names.push(format!("p{pairs}"));
                names.push(format!("q{pairs}"));
            }
        }
        let java = "53,50,55,54,59,58,63,47,12,2,60,7,72,17,22,62,42,27,67,32,52,37,77,57,65,64,0,3,68,4,5,70,8,69,9,74,10,73,13,78,14,75,15,80,79,81,83,82,85,84,6,11,1,16,19,87,76,21,61,41,26,66,46,31,71,51,36,56,18,86,23,89,20,88,25,91,24,90,29,28,33,30,34,38,35,40,39,44,43,48,45,49";
        let java = java.split(',').filter_map(|at| names.get(at.parse::<usize>().ok()?));
        assert!(java_order(&names, 16).eq(java));
    }

    #[test]
    fn a_hash_set_lists_tables_by_bucket() {
        let names = ["s1.a", "s1.b", "s1.c", "s1.nokey"].map(String::from);
        assert_eq!(java_set(&names), "s1.a,s1.c,s1.b,s1.nokey");
        assert_eq!(listed(["a", "b"]), "a,b");
        assert_eq!(listed::<&str>([]), "");
    }

    #[test]
    fn table_ids_follow_the_concurrent_map_of_java_schemas() {
        let expected = [
            (4, "s2.t2,s0.t0,s1.t1,s0.t3"),
            (12, "s2.t2,s1.t10,s0.t0,s1.t1,s2.t11,s0.t6,s1.t7,s0.t3,s1.t4,s2.t5,s0.t9,s2.t8"),
            (
                13,
                "s2.t2,s1.t10,s0.t0,s1.t1,s2.t11,s0.t6,s1.t7,s0.t3,s1.t4,s0.t12,s2.t5,s0.t9,s2.t8",
            ),
            (
                30,
                "s1.t13,s2.t2,s1.t10,s0.t0,s1.t19,s1.t16,s0.t27,s2.t11,s0.t6,s0.t21,s0.t3,s2.t14,s2.t5,s0.t24,s0.t9,s2.t17,s2.t8,s1.t25,s1.t22,s1.t1,s1.t28,s0.t18,s2.t23,s2.t20,s1.t7,s2.t29,s1.t4,s0.t12,s2.t26,s0.t15",
            ),
            (
                50,
                "s2.t2,s1.t34,s1.t31,s1.t37,s0.t27,s2.t32,s2.t35,s0.t21,s2.t5,s0.t24,s2.t38,s2.t8,s1.t46,s1.t43,s1.t40,s1.t49,s2.t44,s0.t18,s2.t41,s0.t12,s2.t47,s0.t15,s1.t13,s1.t10,s0.t0,s1.t19,s1.t16,s2.t11,s0.t6,s0.t42,s0.t3,s0.t45,s2.t14,s0.t9,s0.t48,s2.t17,s1.t25,s1.t22,s1.t1,s1.t28,s0.t39,s2.t23,s2.t20,s0.t30,s1.t7,s2.t29,s0.t33,s1.t4,s2.t26,s0.t36",
            ),
        ];
        for (count, expected) in expected {
            let mut names = (0..count).map(|at| format!("s{}.t{at}", at % 3)).collect::<Vec<_>>();
            names.sort_unstable();
            let hashes = names.iter().map(|name| java_hash(name).unwrap_or_default());
            let compare = |left: usize, right: usize| java_compare(&names[left], &names[right]);
            let ordered = table_ids(&hashes.collect::<Vec<_>>(), compare).map(|at| &names[at]);
            assert_eq!(listed(ordered.collect::<Vec<_>>()), expected);
        }
    }

    #[test]
    fn table_ids_order_tree_bins_by_table_id_compare_to() {
        let spread = |name: &str| {
            let hash = java_hash(name).unwrap_or_default().cast_unsigned();
            hash ^ hash >> 16
        };
        let mut names = (0..).map(|at| format!("s.t{at}"));
        let mut names =
            names.by_ref().filter(|name| spread(name) & 63 == 5).take(11).collect::<Vec<_>>();
        names.reverse();
        let fillers = (0..).map(|at| format!("s.f{at}")).filter(|name| spread(name) & 31 != 5);
        names.extend(fillers.take(89));
        let hashes =
            names.iter().map(|name| java_hash(name).unwrap_or_default()).collect::<Vec<_>>();
        let compare = |left: usize, right: usize| java_compare(&names[left], &names[right]);
        let ordered = listed(table_ids(&hashes, compare).map(|at| &names[at]));
        assert_eq!(
            ordered,
            "s.f43,s.f44,s.f41,s.f42,s.f47,s.t414,s.t139,s.f45,s.f46,s.f40,s.f49,s.f32,s.f33,s.f30,s.f31,s.f36,s.f34,s.f35,s.f38,s.f39,s.f21,s.f22,s.f20,s.f25,s.t117,s.t238,s.t359,s.t513,s.f23,s.f24,s.f29,s.f27,s.f28,s.f10,s.f11,s.f14,s.f12,s.f13,s.f90,s.f91,s.f92,s.f93,s.f18,s.f19,s.f16,s.f17,s.f87,s.f88,s.f85,s.f86,s.t458,s.t337,s.t216,s.f89,s.f80,s.f83,s.f84,s.f81,s.f82,s.f76,s.f77,s.f74,s.f75,s.f78,s.f79,s.f72,s.f73,s.f70,s.f71,s.f65,s.f66,s.f63,s.f64,s.f69,s.t436,s.t315,s.f67,s.f68,s.f61,s.f62,s.f60,s.f0,s.f1,s.f2,s.f7,s.f8,s.f9,s.f3,s.f4,s.f5,s.f6,s.f54,s.f55,s.f52,s.f53,s.f58,s.f56,s.f57,s.f50,s.f51"
        );
    }
}
