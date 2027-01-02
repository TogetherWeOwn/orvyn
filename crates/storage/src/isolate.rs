//! How much more the isolate can hold.

use crate::MAX_RANGE_BYTES;

/// Whether `bytes` more fit in the isolate. An archive that needed a large window decides this for everything
/// after it, because WebAssembly memory never shrinks.
pub fn fits_in_isolate(bytes: usize) -> bool {
    #[cfg(target_arch = "wasm32")]
    {
        /// What Cloudflare allows one isolate, JavaScript and WebAssembly together.
        const ISOLATE: usize = 128_000_000;
        /// Everything in it besides this module's memory and the buffers it transfers.
        const REST: usize = 10_000_000;
        core::arch::wasm32::memory_size::<0>() * 64 * 1024 + bytes <= ISOLATE - REST
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = bytes;
        true
    }
}

/// The most to read at once while another buffer of the same size may be on its way out.
pub fn range_limit() -> usize {
    if fits_in_isolate(2 * MAX_RANGE_BYTES) {
        MAX_RANGE_BYTES
    } else {
        MAX_RANGE_BYTES / 4
    }
}
