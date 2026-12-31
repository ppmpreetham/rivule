use smallvec::SmallVec;

const DEPTH: usize = 16;

#[derive(Debug)]
pub struct Tree<P, T, const ROOTS: usize, F = ()> {
    roots: [Next; ROOTS],
    forks: Vec<(Question, F, [Next; 2])>,
    leaves: Vec<(P, T)>,
}

#[derive(Debug, Clone, Copy)]
enum Next {
    Unknown,
    Fork(usize),
    Leaf(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Question {
    Moved,
    Field { step: usize, unwrap: Option<usize>, drops: Option<bool> },
    Traced(&'static str),
    Span { step: usize, header: &'static str },
    Rechunked,
    Keyless,
}

#[derive(Debug)]
pub enum Walk<P> {
    Ask(Question),
    Probe(Question, P),
    Done(P),
}

impl<P, T, const ROOTS: usize, F> Default for Tree<P, T, ROOTS, F> {
    fn default() -> Self {
        Self { roots: [Next::Unknown; ROOTS], forks: Vec::new(), leaves: Vec::new() }
    }
}

impl<P: PartialEq, T, const ROOTS: usize, F> Tree<P, T, ROOTS, F> {
    pub async fn find<E>(
        &mut self,
        root: usize,
        mut ask: impl FnMut(Question, &F) -> Result<bool, E>,
        walk: impl Fn(&[bool]) -> Result<Walk<P>, E>,
        (prepare, build): (impl Fn(Option<&P>) -> Result<F, E>, impl AsyncFn(&P) -> Result<T, E>),
    ) -> Result<&mut T, E> {
        let (mut fork, mut side) = (None, root);
        let mut answers = SmallVec::<[bool; DEPTH]>::new();
        loop {
            let next = self.next(fork, side);
            match *next {
                Next::Leaf(at) => return Ok(&mut self.leaves[at].1),
                Next::Fork(at) => {
                    let (question, prepared, _) = &self.forks[at];
                    let answer = ask(*question, prepared)?;
                    answers.push(answer);
                    (fork, side) = (Some(at), answer.into());
                }
                Next::Unknown => {
                    let grown = match walk(&answers)? {
                        Walk::Ask(question) => {
                            self.forks.push((question, prepare(None)?, [Next::Unknown; 2]));
                            Next::Fork(self.forks.len() - 1)
                        }
                        Walk::Probe(question, partial) => {
                            let prepared = prepare(Some(&partial))?;
                            self.forks.push((question, prepared, [Next::Unknown; 2]));
                            Next::Fork(self.forks.len() - 1)
                        }
                        Walk::Done(plan) => {
                            let known = self.leaves.iter().position(|(known, _)| *known == plan);
                            let at = known.unwrap_or(self.leaves.len());
                            if known.is_none() {
                                let leaf = Box::pin(build(&plan)).await?;
                                self.leaves.push((plan, leaf));
                            }
                            Next::Leaf(at)
                        }
                    };
                    *self.next(fork, side) = grown;
                }
            }
        }
    }

    fn next(&mut self, fork: Option<usize>, side: usize) -> &mut Next {
        match fork {
            Some(at) => &mut self.forks[at].2[side],
            None => &mut self.roots[side],
        }
    }
}
