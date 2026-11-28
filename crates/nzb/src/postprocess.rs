//! Verify and unpack a downloaded NZB archive group before its staging job ends.

use std::collections::BTreeMap;

use nzb_par2::{RecoverySet, StripeExecutor};
use nzb_storage::{
    CancellationToken, CleanupJournal, Destination, MultipartStore, RangeStore, StagedArtifact,
    StagingJob, StagingStore,
};
use nzb_unpack::Format;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Repair(#[from] nzb_par2::Error),
    #[error(transparent)]
    Unpack(#[from] nzb_unpack::Error),
    #[error("archive volume {0} is missing or damaged and has no PAR2 recovery data")]
    MissingVolume(usize),
}

/// All names come from the download manifest. Archive and PAR2 volumes are
/// provided in their logical order, including archive volumes missing in R2.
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
    executor: &impl StripeExecutor,
    destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<usize, Error> {
    let mut repaired: BTreeMap<usize, StagedArtifact> = BTreeMap::new();
    if !group.parity.is_empty() {
        let set = RecoverySet::read(store, group.parity, cancel).await?;
        let verification = set
            .verify(store, |name| group.downloaded.get(name).copied(), cancel)
            .await?;
        let mut plan = None;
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
            let plan = match &plan {
                Some(plan) => plan,
                None => plan.insert(verification.repair_plan()?),
            };
            let artifact_name = format!("repaired/{}/{volume}", group.output_prefix);
            let artifact = plan
                .stage_file(executor, job, index, &artifact_name, cancel)
                .await?;
            repaired.insert(volume, artifact);
        }
    }
    let volumes = group
        .archive_names
        .iter()
        .enumerate()
        .map(|(volume, name)| {
            repaired
                .get(&volume)
                .or_else(|| group.downloaded.get(name).copied())
                .ok_or(Error::MissingVolume(volume))
        })
        .collect::<Result<Vec<_>, _>>()?;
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
