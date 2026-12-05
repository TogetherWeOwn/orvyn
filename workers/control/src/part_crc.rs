//! CRC32 of an assembled multipart part. A whole article reuses the CRC its yEnc
//! decode already computed; only slices split by a part boundary, gap fill and
//! articles without a carried CRC are hashed again.

use crc32fast::Hasher;
use std::ops::Range;

#[derive(Default)]
pub struct PartCrc {
    crc: Hasher,
    len: u64,
}

impl PartCrc {
    /// Adds `body[range]` and returns the number of bytes hashed directly. `crc` is the
    /// CRC32 of the whole `body`, used only when the range covers all of it.
    pub fn article(&mut self, body: &[u8], crc: Option<u32>, range: Range<usize>) -> usize {
        match crc {
            Some(crc) if range == (0..body.len()) => {
                let len = body.len() as u64;
                self.crc.combine(&Hasher::new_with_initial_len(crc, len));
                self.len += len;
                0
            }
            _ => self.update(&body[range]),
        }
    }

    /// Adds bytes that have no carried CRC and returns how many were hashed.
    pub fn update(&mut self, bytes: &[u8]) -> usize {
        self.crc.update(bytes);
        self.len += bytes.len() as u64;
        bytes.len()
    }

    /// The CRC a receipt records for this part. Legacy receipts that never tracked part
    /// CRCs, parts with missing or gap-filled bytes, and empty parts record none.
    pub fn receipt(self, tracked: bool, complete: bool) -> Option<u32> {
        (tracked && complete && self.len != 0).then(|| self.crc.finalize())
    }
}
