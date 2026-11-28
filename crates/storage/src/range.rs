#[cfg(not(target_arch = "wasm32"))]
use crate::Result;
#[cfg(target_arch = "wasm32")]
use crate::{Result, StorageError};

/// Maximum single staging read. Larger reads use successive ranges.
pub const MAX_RANGE_BYTES: usize = 1024 * 1024;

/// Random access to the immutable snapshot of a staged object.
#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait RangeStore {
    /// Read exactly the requested range or return an error.
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>>;
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn validate_range(offset: u64, length: usize) -> Result<()> {
    if length > MAX_RANGE_BYTES
        || offset
            .checked_add(length as u64)
            .is_none_or(|end| end > (1 << 53) - 1)
    {
        return Err(StorageError::Configuration("invalid staging read range"));
    }
    Ok(())
}
