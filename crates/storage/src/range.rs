use std::future::Future;

use crate::Result;
#[cfg(target_arch = "wasm32")]
use crate::StorageError;

pub const MAX_RANGE_BYTES: usize = crate::PART_SIZE;

/// Return the multipart-aligned range containing a position in an object.
pub fn part_range(position: u64, size: u64) -> (u64, usize) {
    let start = position / MAX_RANGE_BYTES as u64 * MAX_RANGE_BYTES as u64;
    let length = size.saturating_sub(start).min(MAX_RANGE_BYTES as u64) as usize;
    (start, length)
}

/// Random access to the immutable snapshot of a staged object.
#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait RangeStore {
    /// Read exactly the requested range or return an error.
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>>;

    /// As [Self::read_range], for content that nothing checks after this read. Stores
    /// whose objects can be replaced must pass the ETag they read to [crate::check_etag].
    async fn read_staged(
        &self,
        key: &str,
        _etag: Option<&str>,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>> {
        self.read_range(key, offset, length).await
    }

    /// Start opening an exact range without buffering its body. The returned
    /// future buffers the body when polled. Stores that cannot open a range
    /// separately defer the whole read to that future.
    async fn prepare_range<'a>(
        &'a self,
        key: &'a str,
        etag: Option<&'a str>,
        offset: u64,
        length: usize,
    ) -> Result<impl Future<Output = Result<Vec<u8>>> + 'a> {
        Ok(self.read_staged(key, etag, offset, length))
    }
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
