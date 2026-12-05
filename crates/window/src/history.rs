use std::borrow::Cow;

use crate::PAGE_BYTES;

pub const FRAGMENT_BYTES: usize = 4 * 1024;
pub const MAX_FRAGMENTS: usize = 1024;
const FRAGMENTS_PER_PAGE: usize = PAGE_BYTES / FRAGMENT_BYTES;
const CACHE_FRAGMENTS: usize = 16 * 1024 * 1024 / FRAGMENT_BYTES;
const NO_SLOT: u16 = u16::MAX;
const FREED: usize = usize::MAX;
const READ: u8 = 1;
const PINNED: u8 = 2;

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
    pub(crate) reads: Vec<usize>,
    // Cached fragments that queued operations read.
    pinned: Vec<usize>,
    marks: Vec<u8>,
    pub(crate) pending_bytes: usize,
    fragments: Vec<Fragment>,
    slots: Vec<u16>,
    next_slot: usize,
    generations: Vec<u64>,
}

struct Fragment {
    index: usize,
    generation: u64,
    bytes: Vec<u8>,
}

impl History {
    pub(crate) fn new(window_bytes: usize) -> Self {
        let pages = window_bytes.div_ceil(PAGE_BYTES);
        Self {
            operations: Vec::new(),
            literals: Vec::new(),
            reads: Vec::new(),
            pinned: Vec::new(),
            marks: vec![0; pages * FRAGMENTS_PER_PAGE],
            pending_bytes: 0,
            fragments: Vec::new(),
            slots: vec![NO_SLOT; pages * FRAGMENTS_PER_PAGE],
            next_slot: 0,
            generations: vec![0; pages],
        }
    }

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
        let slot = self.slots[index];
        if slot == NO_SLOT {
            return None;
        }
        let fragment = &self.fragments[slot as usize];
        (fragment.generation == self.generations[index / FRAGMENTS_PER_PAGE])
            .then_some(fragment.bytes.as_slice())
    }

    pub(crate) fn queued(&self, index: usize) -> bool {
        self.marks[index] != 0
    }

    pub(crate) fn queued_count(&self) -> usize {
        self.reads.len() + self.pinned.len()
    }

    pub(crate) fn queue_read(&mut self, index: usize) {
        self.marks[index] = READ;
        self.reads.push(index);
    }

    pub(crate) fn pin(&mut self, index: usize) {
        self.marks[index] = PINNED;
        self.pinned.push(index);
    }

    pub(crate) fn clear_queue(&mut self, mut reads: Vec<usize>) {
        for index in reads.drain(..).chain(self.pinned.drain(..)) {
            self.marks[index] = 0;
        }
        self.reads = reads;
    }

    pub(crate) fn remember(&mut self, index: usize, bytes: Cow<'_, [u8]>) {
        let generation = self.generations[index / FRAGMENTS_PER_PAGE];
        // A refreshed fragment moves to the newest slot, so the rest of a
        // batch cannot recycle it.
        let current = self.slots[index];
        if current != NO_SLOT {
            self.fragments[current as usize].index = FREED;
            self.slots[index] = NO_SLOT;
        }
        let mut slot = self.next_slot;
        // At most MAX_FRAGMENTS are pinned and CACHE_FRAGMENTS is larger.
        while slot < self.fragments.len()
            && self
                .marks
                .get(self.fragments[slot].index)
                .is_some_and(|&mark| mark == PINNED)
        {
            slot = (slot + 1) % CACHE_FRAGMENTS;
        }
        if slot == self.fragments.len() {
            self.fragments.push(Fragment {
                index,
                generation,
                bytes: bytes.into_owned(),
            });
        } else {
            let fragment = &mut self.fragments[slot];
            if fragment.index != FREED {
                self.slots[fragment.index] = NO_SLOT;
            }
            fragment.index = index;
            fragment.generation = generation;
            match bytes {
                Cow::Borrowed(bytes) => fragment.bytes.copy_from_slice(bytes),
                Cow::Owned(bytes) => fragment.bytes = bytes,
            }
        }
        self.slots[index] = slot as u16;
        self.next_slot = (slot + 1) % CACHE_FRAGMENTS;
    }

    pub(crate) fn clear(&mut self) {
        self.operations.clear();
        self.literals.clear();
        self.reads.clear();
        self.pinned.clear();
        self.marks.fill(0);
        self.pending_bytes = 0;
        self.fragments.clear();
        self.slots.fill(NO_SLOT);
        self.next_slot = 0;
        self.generations.fill(0);
    }
}
