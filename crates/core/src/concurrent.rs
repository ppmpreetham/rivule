use super::java::spread;

const START: usize = 16;
const TREEIFY: usize = 8;
const UNTREEIFY: usize = 6;
const TREE_TABLE: usize = 64;

#[derive(Default)]
struct Bin {
    nodes: Vec<usize>,
    treed: bool,
}

struct Table<'h> {
    spreads: &'h [u32],
    bins: Vec<Bin>,
}

const fn control(buckets: usize) -> usize {
    buckets - (buckets >> 2)
}

impl Table<'_> {
    const fn high(&self, node: usize, buckets: usize) -> bool {
        self.spreads[node] as usize & buckets != 0
    }

    fn transfer(&mut self) {
        let buckets = self.bins.len();
        let mut grown: Vec<Bin> = (0..buckets * 2).map(|_| Bin::default()).collect();
        for (at, bin) in self.bins.iter().enumerate() {
            let (mut low, mut high) = (Vec::new(), Vec::new());
            if bin.treed {
                for &node in &bin.nodes {
                    if self.high(node, buckets) { &mut high } else { &mut low }.push(node);
                }
            } else if let Some(&last) = bin.nodes.last() {
                let bit = self.high(last, buckets);
                let run = bin.nodes.iter().rposition(|&node| self.high(node, buckets) != bit);
                let run = run.map_or(0, |at| at + 1);
                for &node in bin.nodes[..run].iter().rev() {
                    if self.high(node, buckets) { &mut high } else { &mut low }.push(node);
                }
                if bit { &mut high } else { &mut low }.extend_from_slice(&bin.nodes[run..]);
            }
            for (nodes, place) in [(low, at), (high, at + buckets)] {
                let treed = bin.treed && nodes.len() > UNTREEIFY;
                grown[place] = Bin { nodes, treed };
            }
        }
        self.bins = grown;
    }
}

#[must_use]
pub fn java_concurrent_order(hashes: &[i32]) -> Vec<usize> {
    ordered(START, hashes)
}

#[must_use]
pub fn java_concurrent_put_all_order(copied: usize, hashes: &[i32]) -> Vec<usize> {
    let wanted = (copied + (copied >> 1) + 1).next_power_of_two();
    let start = START.max(wanted);
    ordered(if wanted > control(start) { start << 1 } else { start }, hashes)
}

fn ordered(start: usize, hashes: &[i32]) -> Vec<usize> {
    let spreads: Vec<u32> = hashes.iter().copied().map(spread).collect();
    let mut table = Table { spreads: &spreads, bins: (0..start).map(|_| Bin::default()).collect() };
    for (node, &hash) in spreads.iter().enumerate() {
        let buckets = table.bins.len();
        let bin = &mut table.bins[hash as usize & (buckets - 1)];
        let seen = bin.nodes.len();
        if bin.treed {
            bin.nodes.insert(0, node);
        } else {
            bin.nodes.push(node);
            if seen >= TREEIFY && buckets >= TREE_TABLE {
                bin.treed = true;
            } else if seen >= TREEIFY {
                let size = buckets << 1;
                let wanted = (size + (size >> 1) + 1).next_power_of_two();
                while wanted > control(table.bins.len()) {
                    table.transfer();
                }
            }
        }
        while node + 1 >= control(table.bins.len()) {
            table.transfer();
        }
    }
    table.bins.iter().flat_map(|bin| bin.nodes.iter().copied()).collect()
}

#[cfg(test)]
mod tests {
    use super::{java_concurrent_order, java_concurrent_put_all_order};

    #[test]
    fn keys_come_in_bucket_order_like_a_concurrent_hash_map() {
        assert_eq!(java_concurrent_order(&[2, 1, 17, 0]), [3, 1, 2, 0]);
    }

    #[test]
    fn a_resize_reverses_the_nodes_before_the_last_run_like_java() {
        let hashes = [0, 16, 32, 48, 1, 2, 3, 4, 5, 6, 7];
        assert_eq!(java_concurrent_order(&hashes), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let mut grown: Vec<i32> = hashes.to_vec();
        grown.push(8);
        assert_eq!(java_concurrent_order(&grown), [2, 0, 4, 5, 6, 7, 8, 9, 10, 11, 1, 3]);
    }

    #[test]
    fn put_all_presizes_the_table_like_java() {
        let hashes = [0, 16];
        assert_eq!(java_concurrent_put_all_order(5, &hashes), [0, 1]);
        assert_eq!(java_concurrent_put_all_order(6, &hashes), [0, 1]);
        assert_eq!(java_concurrent_put_all_order(6, &[16, 0]), [1, 0]);
        assert_eq!(java_concurrent_order(&[16, 0]), [0, 1]);
        assert_eq!(java_concurrent_put_all_order(11, &[32, 0]), [1, 0]);
        assert_eq!(java_concurrent_put_all_order(10, &[32, 0]), [0, 1]);
    }

    #[test]
    fn a_long_bin_in_a_small_table_grows_it_like_java() {
        let hashes: Vec<i32> = (0..9).map(|at| at * 16).collect();
        assert_eq!(java_concurrent_order(&hashes), [0, 8, 1, 2, 3, 4, 5, 6, 7]);
    }
}
