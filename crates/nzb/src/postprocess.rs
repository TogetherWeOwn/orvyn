//! Verify and unpack a downloaded NZB archive group before its staging job ends.

use std::collections::BTreeMap;

use nzb_par2::{RecoverySet, StripeExecutor, VerificationExecutor};
use nzb_storage::{
    CancellationToken, CleanupJournal, Destination, MultipartStore, RangeStore, StagedArtifact,
    StagingJob, StagingStore,
};
use nzb_unpack::Format;

use crate::archive_volume;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Repair(#[from] nzb_par2::Error),
    #[error(transparent)]
    Unpack(#[from] nzb_unpack::Error),
    #[error("archive volume {0} is missing or damaged and has no usable PAR2 recovery data")]
    MissingVolume(usize),
}

/// All names come from the download manifest. Archive and PAR2 volumes are
/// provided in their logical order when their filenames lack volume numbers.
/// Include the names of archive volumes missing in R2.
pub struct ArchiveGroup<'a> {
    /// Files indexed by their decoded filenames. Partial files retain their
    /// original byte positions so PAR2 can verify slices independently.
    pub downloaded: BTreeMap<&'a [u8], &'a StagedArtifact>,
    pub parity: &'a [&'a StagedArtifact],
    pub archive_names: &'a [&'a [u8]],
    pub output_prefix: &'a str,
}

/// Restore missing or damaged archive volumes and extract the ordered group.
/// The staging job cleans all downloaded, repaired and extracted artifacts.
pub async fn unpack_group<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    group: &ArchiveGroup<'_>,
    executor: &(impl StripeExecutor + VerificationExecutor),
    destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<usize, Error> {
    let mut repaired: BTreeMap<usize, StagedArtifact> = BTreeMap::new();
    let set = match RecoverySet::read(store, group.parity, cancel).await {
        Ok(set) => Some(set),
        // A job without a usable parity index can still pass the archive
        // decoder's own integrity checks.
        Err(nzb_par2::Error::MissingIndex(_)) => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(set) = set {
        let verification = set
            .verify(store, |name| group.downloaded.get(name).copied(), cancel)
            .await?;
        let mut to_repair = Vec::new();
        let mut volume_indices = Vec::new();
        for (volume, name) in group.archive_names.iter().enumerate() {
            let Some(index) = set.files().iter().position(|file| file.name == *name) else {
                continue;
            };
            if verification.files()[index].complete {
                continue;
            }
            if index >= set.recoverable_files() {
                return Err(Error::MissingVolume(volume));
            }
            to_repair.push((index, format!("repaired/{}/{volume}", group.output_prefix)));
            volume_indices.push(volume);
        }
        if !to_repair.is_empty() {
            let files = verification
                .repair_plan(store, cancel)
                .await?
                .stage_files(executor, store, job, &to_repair, cancel)
                .await?;
            repaired.extend(volume_indices.into_iter().zip(files));
        }
    }
    let mut volumes = group
        .archive_names
        .iter()
        .enumerate()
        .map(|(volume, name)| {
            let artifact = repaired
                .get(&volume)
                .or_else(|| group.downloaded.get(name).copied())
                .filter(|artifact| artifact.bytes() != 0)
                .ok_or(Error::MissingVolume(volume))?;
            let order = std::str::from_utf8(name).ok().and_then(archive_volume);
            Ok::<_, Error>((order, artifact))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if let Some((Some(first), _)) = volumes.first() {
        if volumes
            .iter()
            .all(|(order, _)| order.is_some_and(|order| order.format == first.format))
        {
            volumes.sort_by_key(|(order, _)| order.map(|order| order.index));
        }
    }
    let volumes = volumes
        .into_iter()
        .map(|(_, artifact)| artifact)
        .collect::<Vec<_>>();
    Ok(nzb_unpack::extract(
        store,
        job,
        &volumes,
        destination,
        group.output_prefix,
        password,
        cancel,
    )
    .await?)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "postprocess_tests.rs"]
mod tests;
