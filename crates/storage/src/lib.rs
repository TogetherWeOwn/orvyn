mod isolate;
mod multipart;
mod range;
pub mod s3;
mod staging;

#[cfg(target_arch = "wasm32")]
pub mod workers;

pub use isolate::{fits_in_isolate, range_limit};
pub use multipart::{
    ByteStream, MultipartStore, Part, PartChunks, StagingStore, MAX_PARTS, PART_SIZE,
};
pub use range::{part_range, RangeStore, MAX_RANGE_BYTES};
pub use staging::{
    begin_recorded, check_etag, cleanup_job, publish_parts, run_job, CleanupJournal, Destination,
    PublicationJournal, StagedArtifact, StagedScopes, StagingJob,
};
pub use tokio_util::sync::CancellationToken;

pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("invalid storage configuration: {0}")]
    Configuration(&'static str),
    #[error("invalid storage key")]
    InvalidKey,
    #[error("this job already owns the requested temporary key")]
    DuplicateKey,
    #[error("this job has unfinished staging cleanup")]
    PendingCleanup,
    #[error("the staged artifact belongs to a different job")]
    ForeignArtifact,
    #[error("job cancelled")]
    Cancelled,
    #[error("multipart upload exceeds {0} parts")]
    PartLimit(usize),
    #[error("byte count changed during transfer: expected {expected}, got {actual}")]
    SizeMismatch { expected: u64, actual: u64 },
    #[error("staged object is missing")]
    MissingObject,
    #[error("staged object changed after it was written")]
    ChangedObject,
    #[error("storage backend {operation} failed: {message}")]
    Backend {
        operation: &'static str,
        message: String,
    },
    #[error("S3 {operation} returned HTTP {status}")]
    S3Status {
        operation: &'static str,
        status: u16,
    },
    #[error("S3 {0} returned an invalid or unsuccessful response")]
    S3Response(&'static str),
    #[error("cleanup failed ({failures:?}) after operation error {operation:?}")]
    Cleanup {
        operation: Option<Box<StorageError>>,
        failures: Vec<StorageError>,
    },
}

fn with_cleanup<T>(result: Result<T>, failures: Vec<StorageError>) -> Result<T> {
    if failures.is_empty() {
        result
    } else {
        Err(StorageError::Cleanup {
            operation: result.err().map(Box::new),
            failures,
        })
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
