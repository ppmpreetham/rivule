use std::cmp::Ordering;
use std::mem::take;

const TREEIFY: usize = 8;
const UNTREEIFY: usize = 6;
const TREE_TABLE: usize = 64;

#[derive(Debug, Clone, Copy, Default)]
struct Link {
    hash: i32,
    next: Option<usize>,
    prev: Option<usize>,
    parent: Option<usize>,
    left: Option<usize>,
    right: Option<usize>,
    red: bool,
    treed: bool,
}

pub struct Table<C> {
    links: Vec<Link>,
    heads: Vec<Option<usize>>,
    compare: C,
}

impl<C: Fn(usize, usize) -> Ordering> Table<C> {
    pub fn order(start: usize, spreads: &[u32], compare: C) -> Vec<usize> {
        let links = spreads
            .iter()
            .map(|&spread| Link { hash: spread.cast_signed(), ..Link::default() })
            .collect();
        let mut table = Self { links, heads: vec![None; start], compare };
        (0..spreads.len()).for_each(|at| table.put(at));
        let mut order = Vec::with_capacity(spreads.len());
        for &head in &table.heads {
            let mut node = head;
            while let Some(at) = node {
                order.push(at);
                node = table.links[at].next;
            }
        }
        order
    }

    const fn index(&self, hash: i32) -> usize {
        hash.cast_unsigned() as usize & (self.heads.len() - 1)
    }

    fn put(&mut self, at: usize) {
        let index = self.index(self.links[at].hash);
        match self.heads[index] {
            None => self.heads[index] = Some(at),
            Some(first) if self.links[first].treed => self.put_tree(first, at),
            Some(first) => {
                let (mut tail, mut count) = (first, 1);
                while let Some(next) = self.links[tail].next {
                    (tail, count) = (next, count + 1);
                }
                self.links[tail].next = Some(at);
                if count >= TREEIFY {
                    self.treeify_bin(index);
                }
            }
        }
        if (at + 1) * 4 > self.heads.len() * 3 {
            self.resize();
        }
    }

    fn goes_left(&self, x: usize, p: usize) -> bool {
        match self.links[p].hash.cmp(&self.links[x].hash) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => (self.compare)(x, p) != Ordering::Greater,
        }
    }

    fn treeify_bin(&mut self, index: usize) {
        if self.heads.len() < TREE_TABLE {
            return self.resize();
        }
        let Some(head) = self.heads[index] else { return };
        let mut node = Some(head);
        let mut prev = None;
        while let Some(at) = node {
            self.links[at].treed = true;
            self.links[at].prev = prev;
            (prev, node) = (Some(at), self.links[at].next);
        }
        self.treeify(head);
    }

    fn treeify(&mut self, head: usize) {
        let mut root: Option<usize> = None;
        let mut node = Some(head);
        while let Some(x) = node {
            node = self.links[x].next;
            self.links[x].left = None;
            self.links[x].right = None;
            let Some(top) = root else {
                self.links[x].parent = None;
                self.links[x].red = false;
                root = Some(x);
                continue;
            };
            let mut p = top;
            loop {
                let left = self.goes_left(x, p);
                let child = if left { self.links[p].left } else { self.links[p].right };
                if let Some(child) = child {
                    p = child;
                    continue;
                }
                self.links[x].parent = Some(p);
                if left {
                    self.links[p].left = Some(x);
                } else {
                    self.links[p].right = Some(x);
                }
                root = Some(self.balance(top, x));
                break;
            }
        }
        if let Some(root) = root {
            self.front(root);
        }
    }

    fn put_tree(&mut self, first: usize, x: usize) {
        let mut root = first;
        while let Some(parent) = self.links[root].parent {
            root = parent;
        }
        let mut p = root;
        loop {
            let left = self.goes_left(x, p);
            let child = if left { self.links[p].left } else { self.links[p].right };
            if let Some(child) = child {
                p = child;
                continue;
            }
            let after = self.links[p].next;
            self.links[x].next = after;
            self.links[x].treed = true;
            if left {
                self.links[p].left = Some(x);
            } else {
                self.links[p].right = Some(x);
            }
            self.links[p].next = Some(x);
            self.links[x].parent = Some(p);
            self.links[x].prev = Some(p);
            if let Some(after) = after {
                self.links[after].prev = Some(x);
            }
            let root = self.balance(root, x);
            return self.front(root);
        }
    }

    fn front(&mut self, root: usize) {
        let index = self.index(self.links[root].hash);
        let first = self.heads[index];
        if first == Some(root) {
            return;
        }
        self.heads[index] = Some(root);
        let (before, after) = (self.links[root].prev, self.links[root].next);
        if let Some(after) = after {
            self.links[after].prev = before;
        }
        if let Some(before) = before {
            self.links[before].next = after;
        }
        if let Some(first) = first {
            self.links[first].prev = Some(root);
        }
        self.links[root].next = first;
        self.links[root].prev = None;
    }

    fn balance(&mut self, mut root: usize, mut x: usize) -> usize {
        self.links[x].red = true;
        loop {
            let Some(xp) = self.links[x].parent else {
                self.links[x].red = false;
                return x;
            };
            if !self.links[xp].red {
                return root;
            }
            let Some(xpp) = self.links[xp].parent else { return root };
            let on_left = self.links[xpp].left == Some(xp);
            let uncle = if on_left { self.links[xpp].right } else { self.links[xpp].left };
            if let Some(uncle) = uncle.filter(|&uncle| self.links[uncle].red) {
                self.links[uncle].red = false;
                self.links[xp].red = false;
                self.links[xpp].red = true;
                x = xpp;
                continue;
            }
            let inner = if on_left { self.links[xp].right } else { self.links[xp].left };
            let (mut xp, mut xpp) = (Some(xp), Some(xpp));
            if let Some(parent) = xp.filter(|_| inner == Some(x)) {
                x = parent;
                root = self.rotate(root, x, on_left);
                xp = self.links[x].parent;
                xpp = xp.and_then(|xp| self.links[xp].parent);
            }
            if let Some(xp) = xp {
                self.links[xp].red = false;
                if let Some(xpp) = xpp {
                    self.links[xpp].red = true;
                    root = self.rotate(root, xpp, !on_left);
                }
            }
        }
    }

    fn rotate(&mut self, mut root: usize, p: usize, to_left: bool) -> usize {
        let Some(r) = (if to_left { self.links[p].right } else { self.links[p].left }) else {
            return root;
        };
        let inner = if to_left { self.links[r].left } else { self.links[r].right };
        if to_left {
            self.links[p].right = inner;
        } else {
            self.links[p].left = inner;
        }
        if let Some(inner) = inner {
            self.links[inner].parent = Some(p);
        }
        let pp = self.links[p].parent;
        self.links[r].parent = pp;
        match pp {
            None => {
                root = r;
                self.links[r].red = false;
            }
            Some(pp) if self.links[pp].left == Some(p) => self.links[pp].left = Some(r),
            Some(pp) => self.links[pp].right = Some(r),
        }
        if to_left {
            self.links[r].left = Some(p);
        } else {
            self.links[r].right = Some(p);
        }
        self.links[p].parent = Some(r);
        root
    }

    fn resize(&mut self) {
        let bit = self.heads.len();
        let old = take(&mut self.heads);
        self.heads = vec![None; bit * 2];
        for (index, &head) in old.iter().enumerate() {
            let Some(head) = head else { continue };
            let treed = self.links[head].treed;
            let mut halves = [(None, None, 0); 2];
            let mut node = Some(head);
            while let Some(at) = node {
                node = self.links[at].next;
                self.links[at].next = None;
                let high = (self.links[at].hash.cast_unsigned() as usize & bit) != 0;
                let half = &mut halves[usize::from(high)];
                self.links[at].prev = half.1;
                match half.1 {
                    Some(tail) => self.links[tail].next = Some(at),
                    None => half.0 = Some(at),
                }
                half.1 = Some(at);
                half.2 += 1;
            }
            let [(low, _, lows), (high, _, highs)] = halves;
            for (start, count, other, place) in
                [(low, lows, high, index), (high, highs, low, index + bit)]
            {
                let Some(start) = start else { continue };
                self.heads[place] = Some(start);
                if !treed {
                    continue;
                }
                if count <= UNTREEIFY {
                    let mut node = Some(start);
                    while let Some(at) = node {
                        self.links[at].treed = false;
                        node = self.links[at].next;
                    }
                } else if other.is_some() {
                    self.treeify(start);
                }
            }
        }
    }
}
