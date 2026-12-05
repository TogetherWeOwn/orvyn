//! CRC32 of an assembled multipart part. A whole article reuses the CRC its yEnc
//! decode already computed; only slices split by a part boundary, gap fill and
//! articles without a carried CRC are hashed again.

use crc32fast::Hasher;
use std::ops::Range;

pub struct PartCrc {
    /// `None` once the part can record no CRC, so no further bytes are hashed.
    crc: Option<Hasher>,
    len: u64,
}

impl PartCrc {
    /// A part whose receipt tracks CRCs. Legacy receipts never record one, so their
    /// parts hash nothing.
    pub fn new(tracked: bool) -> Self {
        Self {
            crc: tracked.then(Hasher::new),
            len: 0,
        }
    }

    /// Adds `body[range]` and returns the number of bytes hashed directly. `crc` is the
    /// CRC32 of the whole `body`, used only when the range covers all of it.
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

    /// Adds bytes that have no carried CRC and returns how many were hashed.
    pub fn update(&mut self, bytes: &[u8]) -> usize {
        let Some(part) = &mut self.crc else {
            return 0;
        };
        part.update(bytes);
        self.len += bytes.len() as u64;
        bytes.len()
    }

    /// Stops hashing a part that has missing or gap-filled bytes and can record no CRC.
    pub fn skip(&mut self) {
        self.crc = None;
    }

    /// The CRC a receipt records for this part. Legacy receipts, parts with missing or
    /// gap-filled bytes, and empty parts record none.
    pub fn receipt(self, complete: bool) -> Option<u32> {
        self.crc
            .filter(|_| complete && self.len != 0)
            .map(Hasher::finalize)
    }
}
