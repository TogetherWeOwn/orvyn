use crc32fast::Hasher;
use std::ops::Range;

pub struct PartCrc {
    crc: Option<Hasher>,
    len: u64,
}

impl PartCrc {
    pub fn new(tracked: bool) -> Self {
        Self {
            crc: tracked.then(Hasher::new),
            len: 0,
        }
    }

    pub fn article(&mut self, body: &[u8], crc: Option<u32>, range: Range<usize>) -> usize {
        match crc {
            Some(crc) if range == (0..body.len()) => {
                if let Some(part) = &mut self.crc {
                    let len = body.len() as u64;
                    part.combine(&Hasher::new_with_initial_len(crc, len));
                    self.len += len;
                }
                0
            }
            _ => self.update(&body[range]),
        }
    }

    pub fn update(&mut self, bytes: &[u8]) -> usize {
        let Some(part) = &mut self.crc else {
            return 0;
        };
        part.update(bytes);
        self.len += bytes.len() as u64;
        bytes.len()
    }

    pub fn skip(&mut self) {
        self.crc = None;
    }

    pub fn receipt(self, complete: bool) -> Option<u32> {
        self.crc
            .filter(|_| complete && self.len != 0)
            .map(Hasher::finalize)
    }
}
