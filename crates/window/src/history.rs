use std::collections::{BTreeSet, HashMap, VecDeque};

use crate::{MAX_WINDOW_BYTES, PAGE_BYTES};

pub const FRAGMENT_BYTES: usize = 8 * 1024;
pub const MAX_FRAGMENTS: usize = 512;
const FRAGMENTS_PER_PAGE: usize = PAGE_BYTES / FRAGMENT_BYTES;
const CACHE_FRAGMENTS: usize = 16 * 1024 * 1024 / FRAGMENT_BYTES;

pub(crate) enum Operation {
    Literals {
        offset: usize,
        start: usize,
        len: usize,
    },
    Fill {
        offset: usize,
        len: usize,
        value: u8,
    },
    Copy {
        source: usize,
        dest: usize,
        len: usize,
    },
}

pub(crate) struct History {
    pub(crate) operations: Vec<Operation>,
    pub(crate) literals: Vec<u8>,
    pub(crate) reads: BTreeSet<usize>,
    pub(crate) pending_bytes: usize,
    fragments: HashMap<usize, (u64, Vec<u8>)>,
    order: VecDeque<usize>,
    generations: Vec<u64>,
}

impl Default for History {
    fn default() -> Self {
        Self {
            operations: Vec::new(),
            literals: Vec::new(),
            reads: BTreeSet::new(),
            pending_bytes: 0,
            fragments: HashMap::new(),
            order: VecDeque::new(),
            generations: vec![0; MAX_WINDOW_BYTES / PAGE_BYTES],
        }
    }
}

impl History {
    pub(crate) fn write(&mut self, offset: usize, bytes: &[u8]) {
        let start = self.literals.len();
        self.literals.extend_from_slice(bytes);
        self.pending_bytes += bytes.len();
        if let Some(Operation::Literals {
            offset: previous,
            len,
            ..
        }) = self.operations.last_mut()
        {
            if *previous + *len == offset {
                *len += bytes.len();
                return;
            }
        }
        self.operations.push(Operation::Literals {
            offset,
            start,
            len: bytes.len(),
        });
    }

    pub(crate) fn fill(&mut self, offset: usize, len: usize, value: u8) {
        self.pending_bytes += len;
        self.operations.push(Operation::Fill { offset, len, value });
    }

    pub(crate) fn invalidate_page(&mut self, page: usize) {
        self.generations[page] += 1;
    }

    pub(crate) fn fragment(&self, index: usize) -> Option<&[u8]> {
        let (generation, bytes) = self.fragments.get(&index)?;
        (*generation == self.generations[index / FRAGMENTS_PER_PAGE]).then_some(bytes)
    }

    pub(crate) fn remember(&mut self, index: usize, bytes: Vec<u8>) {
        let generation = self.generations[index / FRAGMENTS_PER_PAGE];
        if self.fragments.insert(index, (generation, bytes)).is_none() {
            self.order.push_back(index);
            if self.order.len() > CACHE_FRAGMENTS {
                self.fragments
                    .remove(&self.order.pop_front().expect("fragment cache is full"));
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.operations.clear();
        self.literals.clear();
        self.reads.clear();
        self.pending_bytes = 0;
        self.fragments.clear();
        self.order.clear();
        self.generations.fill(0);
    }
}
