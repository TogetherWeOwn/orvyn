//! GF(2^16) multiply-accumulate over PAR2 little-endian words.
//!
//! Inputs and accumulators are split into a low-byte plane and a high-byte
//! plane. A product is then the XOR of four 16-entry nibble lookups per output
//! byte, which maps directly onto WebAssembly `i8x16.swizzle`.

pub(crate) const POLYNOMIAL: u32 = 0x1100b;
const LANE: usize = 16;

/// Words of a byte range, split by byte significance and zero-padded to a
/// whole number of SIMD lanes.
pub(crate) struct Planes {
    lo: Vec<u8>,
    hi: Vec<u8>,
}

/// The leading words of [`Planes`] that hold one input.
#[derive(Clone, Copy)]
pub(crate) struct Words<'a> {
    lo: &'a [u8],
    hi: &'a [u8],
}

impl Planes {
    pub(crate) fn zeroed(bytes: usize) -> Self {
        let words = bytes.div_ceil(2).next_multiple_of(LANE);
        Self {
            lo: vec![0; words],
            hi: vec![0; words],
        }
    }

    /// Split little-endian words. An odd final byte is a low byte.
    #[cfg(test)]
    pub(crate) fn split(bytes: &[u8]) -> Self {
        let mut planes = Self::zeroed(bytes.len());
        planes.load(bytes);
        planes
    }

    /// Overwrite the leading words with `bytes`, zero-padded to whole lanes,
    /// so one buffer serves every input up to its own width.
    pub(crate) fn load(&mut self, bytes: &[u8]) -> Words<'_> {
        let words = bytes.len().div_ceil(2).next_multiple_of(LANE);
        assert!(words <= self.lo.len(), "GF input is wider than its planes");
        let (pairs, tail) = bytes.as_chunks::<2>();
        let done = simd::split(bytes, &mut self.lo, &mut self.hi);
        for (index, pair) in pairs.iter().enumerate().skip(done) {
            self.lo[index] = pair[0];
            self.hi[index] = pair[1];
        }
        self.lo[pairs.len()..words].fill(0);
        self.hi[pairs.len()..words].fill(0);
        if let [last] = tail {
            self.lo[pairs.len()] = *last;
        }
        Words {
            lo: &self.lo[..words],
            hi: &self.hi[..words],
        }
    }

    #[cfg(test)]
    pub(crate) fn words(&self) -> Words<'_> {
        Words {
            lo: &self.lo,
            hi: &self.hi,
        }
    }

    /// Write the first `out.len()` bytes back as little-endian words.
    pub(crate) fn join(&self, out: &mut [u8]) {
        let done = simd::join(&self.lo, &self.hi, out);
        for (index, byte) in out.iter_mut().enumerate().skip(done) {
            *byte = if index % 2 == 0 {
                self.lo[index / 2]
            } else {
                self.hi[index / 2]
            };
        }
    }

    /// Add `factor * input` to these words. The input may be shorter.
    pub(crate) fn mul_add(&mut self, input: Words<'_>, factor: u16) {
        let words = input.lo.len();
        assert!(words <= self.lo.len(), "GF input is wider than its output");
        let (lo, hi) = (&mut self.lo[..words], &mut self.hi[..words]);
        match factor {
            0 => {}
            1 => {
                xor(lo, input.lo);
                xor(hi, input.hi);
            }
            _ => {
                #[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
                simd::mul_add(lo, hi, input.lo, input.hi, &nibble_tables(factor));
                #[cfg(not(all(target_arch = "wasm32", target_feature = "simd128")))]
                scalar_mul_add(lo, hi, input.lo, input.hi, factor);
            }
        }
    }
}

fn xor(out: &mut [u8], input: &[u8]) {
    for (out, input) in out
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(input.as_chunks::<8>().0)
    {
        *out = (u64::from_ne_bytes(*out) ^ u64::from_ne_bytes(*input)).to_ne_bytes();
    }
}

/// `factor * x^i` for each bit of a 16-bit word.
fn basis(factor: u16) -> [u16; 16] {
    let mut basis = [0; 16];
    let mut value = u32::from(factor);
    for slot in &mut basis {
        *slot = value as u16;
        value <<= 1;
        if value & 0x10000 != 0 {
            value ^= POLYNOMIAL;
        }
    }
    basis
}

/// For nibble `k` of a word, table `2k` holds the low product bytes and table
/// `2k + 1` the high product bytes. Nibbles 0 and 1 come from the low byte.
#[cfg_attr(
    not(all(target_arch = "wasm32", target_feature = "simd128")),
    allow(dead_code)
)]
pub(crate) fn nibble_tables(factor: u16) -> [[u8; 16]; 8] {
    let basis = basis(factor);
    let mut tables = [[0; 16]; 8];
    for nibble in 0..4 {
        let mut words = [0u16; 16];
        for index in 1..16 {
            words[index] =
                words[index & (index - 1)] ^ basis[nibble * 4 + index.trailing_zeros() as usize];
        }
        for (index, word) in words.iter().enumerate() {
            tables[nibble * 2][index] = *word as u8;
            tables[nibble * 2 + 1][index] = (*word >> 8) as u8;
        }
    }
    tables
}

#[cfg_attr(
    all(target_arch = "wasm32", target_feature = "simd128"),
    allow(dead_code)
)]
pub(crate) fn scalar_mul_add(
    lo: &mut [u8],
    hi: &mut [u8],
    in_lo: &[u8],
    in_hi: &[u8],
    factor: u16,
) {
    let basis = basis(factor);
    let mut low = [0u16; 256];
    let mut high = [0u16; 256];
    for index in 1usize..256 {
        let bit = index.trailing_zeros() as usize;
        let prior = index & (index - 1);
        low[index] = low[prior] ^ basis[bit];
        high[index] = high[prior] ^ basis[bit + 8];
    }
    for (((lo, hi), &a), &b) in lo.iter_mut().zip(hi.iter_mut()).zip(in_lo).zip(in_hi) {
        let [l, h] = (low[a as usize] ^ high[b as usize]).to_le_bytes();
        *lo ^= l;
        *hi ^= h;
    }
}

/// Builds without simd128 convert every word with the scalar loops.
#[cfg(not(all(target_arch = "wasm32", target_feature = "simd128")))]
mod simd {
    pub(super) fn split(_: &[u8], _: &mut [u8], _: &mut [u8]) -> usize {
        0
    }

    pub(super) fn join(_: &[u8], _: &[u8], _: &mut [u8]) -> usize {
        0
    }
}

#[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
mod simd {
    use core::arch::wasm32::*;

    // SAFETY for every load and store below: each pointer comes from a slice
    // with at least 16 (or 32) readable and writable bytes at that offset,
    // and v128 accesses have no alignment requirement.

    pub(super) fn split(bytes: &[u8], lo: &mut [u8], hi: &mut [u8]) -> usize {
        let chunks = bytes.as_chunks::<32>().0;
        for (index, chunk) in chunks.iter().enumerate() {
            let (a, b) = unsafe {
                (
                    v128_load(chunk.as_ptr().cast()),
                    v128_load(chunk.as_ptr().add(16).cast()),
                )
            };
            let low =
                i8x16_shuffle::<0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30>(a, b);
            let high =
                i8x16_shuffle::<1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31>(a, b);
            unsafe {
                v128_store(lo[index * 16..][..16].as_mut_ptr().cast(), low);
                v128_store(hi[index * 16..][..16].as_mut_ptr().cast(), high);
            }
        }
        chunks.len() * 16
    }

    pub(super) fn join(lo: &[u8], hi: &[u8], out: &mut [u8]) -> usize {
        let chunks = out.as_chunks_mut::<32>().0;
        let count = chunks.len();
        for (index, chunk) in chunks.iter_mut().enumerate() {
            let (low, high) = unsafe {
                (
                    v128_load(lo[index * 16..][..16].as_ptr().cast()),
                    v128_load(hi[index * 16..][..16].as_ptr().cast()),
                )
            };
            let a =
                i8x16_shuffle::<0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23>(low, high);
            let b = i8x16_shuffle::<8, 24, 9, 25, 10, 26, 11, 27, 12, 28, 13, 29, 14, 30, 15, 31>(
                low, high,
            );
            unsafe {
                v128_store(chunk.as_mut_ptr().cast(), a);
                v128_store(chunk.as_mut_ptr().add(16).cast(), b);
            }
        }
        count * 32
    }

    pub(super) fn mul_add(
        lo: &mut [u8],
        hi: &mut [u8],
        in_lo: &[u8],
        in_hi: &[u8],
        tables: &[[u8; 16]; 8],
    ) {
        let t = tables.map(|table| unsafe { v128_load(table.as_ptr().cast()) });
        let mask = u8x16_splat(0x0f);
        let lanes = lo
            .as_chunks_mut::<16>()
            .0
            .iter_mut()
            .zip(hi.as_chunks_mut::<16>().0)
            .zip(
                in_lo
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .zip(in_hi.as_chunks::<16>().0),
            );
        for ((lo, hi), (a, b)) in lanes {
            unsafe {
                let a = v128_load(a.as_ptr().cast());
                let b = v128_load(b.as_ptr().cast());
                let n0 = v128_and(a, mask);
                let n1 = u8x16_shr(a, 4);
                let n2 = v128_and(b, mask);
                let n3 = u8x16_shr(b, 4);
                let low = v128_xor(
                    v128_xor(i8x16_swizzle(t[0], n0), i8x16_swizzle(t[2], n1)),
                    v128_xor(i8x16_swizzle(t[4], n2), i8x16_swizzle(t[6], n3)),
                );
                let high = v128_xor(
                    v128_xor(i8x16_swizzle(t[1], n0), i8x16_swizzle(t[3], n1)),
                    v128_xor(i8x16_swizzle(t[5], n2), i8x16_swizzle(t[7], n3)),
                );
                let lo_ptr: *mut v128 = lo.as_mut_ptr().cast();
                let hi_ptr: *mut v128 = hi.as_mut_ptr().cast();
                v128_store(lo_ptr, v128_xor(v128_load(lo_ptr), low));
                v128_store(hi_ptr, v128_xor(v128_load(hi_ptr), high));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(a: u16, b: u16) -> u16 {
        let mut product = 0u32;
        let mut a = u32::from(a);
        for bit in 0..16 {
            if b >> bit & 1 != 0 {
                product ^= a;
            }
            a <<= 1;
            if a & 0x10000 != 0 {
                a ^= POLYNOMIAL;
            }
        }
        product as u16
    }

    fn bytes(count: usize, seed: u32) -> Vec<u8> {
        let mut state = seed;
        (0..count)
            .map(|_| {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                (state >> 16) as u8
            })
            .collect()
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn planar_multiply_accumulate_matches_the_field_definition() {
        for (length, factor) in [(1, 7), (2, 1), (31, 0x8000), (64, 0xffff), (999, 0x1234)] {
            let input = bytes(length, factor.into());
            let start = bytes(length + 37, 99);
            let mut planes = Planes::split(&start);
            planes.mul_add(Planes::split(&input).words(), factor);
            let mut output = vec![0; start.len()];
            planes.join(&mut output);
            let mut padded = input.clone();
            padded.resize(start.len().next_multiple_of(2), 0);
            let mut expected = start.clone();
            expected.resize(start.len().next_multiple_of(2), 0);
            let words = padded.as_chunks::<2>().0;
            for (out, word) in expected.as_chunks_mut::<2>().0.iter_mut().zip(words) {
                let sum = u16::from_le_bytes(*out) ^ reference(u16::from_le_bytes(*word), factor);
                *out = sum.to_le_bytes();
            }
            assert_eq!(
                output,
                expected[..start.len()],
                "length {length} factor {factor}"
            );
        }
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn nibble_tables_agree_with_byte_tables() {
        let input = bytes(4096, 3);
        let input = Planes::split(&input);
        for factor in [2u16, 3, 0x100b, 0xfffe] {
            let mut by_nibble = Planes::zeroed(4096);
            let tables = nibble_tables(factor);
            for (index, (lo, hi)) in by_nibble.lo.iter_mut().zip(&mut by_nibble.hi).enumerate() {
                let (a, b) = (input.lo[index] as usize, input.hi[index] as usize);
                *lo = tables[0][a & 15] ^ tables[2][a >> 4] ^ tables[4][b & 15] ^ tables[6][b >> 4];
                *hi = tables[1][a & 15] ^ tables[3][a >> 4] ^ tables[5][b & 15] ^ tables[7][b >> 4];
            }
            let mut by_byte = Planes::zeroed(4096);
            let (lo, hi) = (&mut by_byte.lo, &mut by_byte.hi);
            scalar_mul_add(lo, hi, &input.lo, &input.hi, factor);
            assert_eq!(by_nibble.lo, by_byte.lo);
            assert_eq!(by_nibble.hi, by_byte.hi);
        }
    }
}
