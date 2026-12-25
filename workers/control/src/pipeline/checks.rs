use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    rc::Rc,
};

use futures_util::{lock::Mutex, stream, StreamExt};
use md5::{digest::common::hazmat::SerializableState, Digest as _, Md5};
use nzb_par2::{workers::ServiceExecutor, DownloadDigest, RecoverySet};
use nzb_storage::{
    RangeStore, StagedArtifact, StagedScopes, StorageError, MAX_RANGE_BYTES, PART_SIZE,
};
use serde::{Deserialize, Serialize};
use worker::Result;

use super::{parity_name, safe_name, storage_error, Artifact, Phase, Pipeline, MAX_FILES};
use crate::{error, output};

const MAX_SFV_BYTES: u64 = 256 * 1024;
const SFV_READS_IN_FLIGHT: usize = 2;
pub(super) const MAX_RANGE_SCAN_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const PREFIX_BYTES: usize = 16 * 1024;
const MAX_EXTRACTED_PARITY_SETS: usize = 24;
const MAX_EXTRACTED_PARITY_FILES: usize = 512;

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct DigestCheckpoint {
    state: Vec<u8>,
    digest: DownloadDigest,
}

impl DigestCheckpoint {
    pub(super) fn finish(self) -> DownloadDigest {
        self.digest
    }
}

pub(crate) struct DownloadHash {
    full: Md5,
    prefix: std::result::Result<Md5, [u8; 16]>,
}

impl DownloadHash {
    pub(crate) fn resume(prior: Option<DigestCheckpoint>, offset: u64) -> Option<Self> {
        if offset == 0 {
            return Some(Self {
                full: Md5::new(),
                prefix: Ok(Md5::new()),
            });
        }
        let prior = prior?;
        Some(Self {
            full: Md5::deserialize(prior.state.as_slice().try_into().ok()?).ok()?,
            prefix: Err(prior.digest.prefix),
        })
    }

    pub(crate) fn append(&mut self, offset: u64, body: &[u8]) {
        self.full.update(body);
        if let Ok(prefix) = &mut self.prefix {
            let count = (PREFIX_BYTES as u64)
                .saturating_sub(offset)
                .min(body.len() as u64);
            prefix.update(&body[..count as usize]);
        }
    }

    pub(crate) fn checkpoint(&self) -> DigestCheckpoint {
        DigestCheckpoint {
            state: self.full.serialize().to_vec(),
            digest: DownloadDigest {
                full: self.full.clone().finalize().into(),
                prefix: self
                    .prefix
                    .clone()
                    .map(|hash| hash.finalize().into())
                    .unwrap_or_else(|digest| digest),
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum ExtractedVerification {
    Changed(bool),
    Unrepairable { repair_failure: String },
}

/// PAR2 volumes of one directory whose first packets name the same set. A volume
/// without a readable first packet is on its own, and an empty one adds no volume.
struct ExtractedParity {
    id: Option<[u8; 16]>,
    volumes: Vec<StagedArtifact>,
}

fn directory_of(name: &str) -> &str {
    name.rsplit_once('/').map_or("", |(directory, _)| directory)
}

impl Pipeline {
    pub(super) async fn verify_extracted(
        &self,
        source: &str,
        target: &str,
        keep_parity: bool,
        retain: bool,
    ) -> Result<Option<ExtractedVerification>> {
        self.phase("Verifying and repairing", async |context| {
            let mut files = BTreeMap::new();
            let mut parity = BTreeMap::<String, Vec<ExtractedParity>>::new();
            let mut parity_count = 0;
            let manifest = context.read_manifest(source).await?;
            let any_parity = manifest
                .iter()
                .any(|artifact| parity_name(&artifact.name).is_some());
            let scopes = StagedScopes::load(
                &context.journal(),
                manifest
                    .iter()
                    .filter(|artifact| any_parity && artifact.scope != target)
                    .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
            )
            .await
            .map_err(storage_error)?;
            for artifact in manifest {
                if parity_name(&artifact.name).is_some() {
                    parity_count += 1;
                    if parity_count > MAX_EXTRACTED_PARITY_FILES {
                        return Err(error("too many PAR2 volumes in extracted output"));
                    }
                    let mut id = None;
                    let mut volume = None;
                    if artifact.bytes != 0 {
                        let staged = context.open_from(&scopes, &artifact).await?;
                        let prefix = context
                            .store
                            .read_range(staged.key(), 0, artifact.bytes.min(64) as usize)
                            .await
                            .map_err(storage_error)?;
                        id = nzb_par2::probe_set_id(&prefix);
                        volume = Some(staged);
                    }
                    let groups = parity
                        .entry(directory_of(&artifact.name).to_owned())
                        .or_default();
                    match groups
                        .iter_mut()
                        .find(|group| id.is_some() && group.id == id)
                    {
                        Some(group) => group.volumes.extend(volume),
                        None => groups.push(ExtractedParity {
                            id,
                            volumes: volume.into_iter().collect(),
                        }),
                    }
                    if !keep_parity {
                        continue;
                    }
                }
                if files.insert(artifact.name.clone(), artifact).is_some() {
                    return Err(error("duplicate extracted filename"));
                }
            }
            if parity.is_empty() {
                return Ok(ExtractedVerification::Changed(false));
            }
            // A damaged first packet hides a volume's set ID or changes it, so file each
            // group under the set whose Main packet it holds. A group without one lends its
            // volumes to every set of its directory.
            let mut sets = BTreeMap::<_, Vec<_>>::new();
            let mut lent = Vec::new();
            for (directory, groups) in parity {
                for group in groups {
                    match RecoverySet::find_id(&context.store, &group.volumes, &context.cancel)
                        .await
                        .map_err(|err| error(err.to_string()))?
                    {
                        Some(id) => sets
                            .entry((directory.clone(), id))
                            .or_default()
                            .extend(group.volumes),
                        None => lent.push((directory.clone(), group)),
                    }
                }
            }
            if sets.len() > MAX_EXTRACTED_PARITY_SETS {
                return Err(error("too many PAR2 volumes in extracted output"));
            }
            let mut strays = lent.iter().collect::<Vec<_>>();
            let mut paths = BTreeMap::new();
            for name in files.keys() {
                paths
                    .entry(name.to_lowercase())
                    .and_modify(|path| *path = None)
                    .or_insert(Some(name.clone()));
            }
            let journal = context.journal();
            let mut output = context.fresh(&journal, target).await?;
            let executor =
                ServiceExecutor(context.env.service("PAR2")?, crate::meter::service_call);
            let mut covered = BTreeSet::new();
            let mut checked_bytes = 0u64;
            for (group, ((directory, _), volumes)) in sets.iter().enumerate() {
                let volumes = volumes
                    .iter()
                    .chain(
                        lent.iter()
                            .filter(|(lender, _)| lender == directory)
                            .flat_map(|(_, group)| &group.volumes),
                    )
                    .collect::<Vec<_>>();
                let set = RecoverySet::read(&context.store, &volumes, &context.cancel)
                    .await
                    .map_err(|err| error(err.to_string()))?;
                strays.retain(|(_, group)| !group.volumes.iter().any(|volume| set.holds(volume)));
                let mut inputs = BTreeMap::new();
                let mut names = Vec::with_capacity(set.files().len());
                for file in set.files() {
                    let leaf = std::str::from_utf8(&file.name)
                        .ok()
                        .filter(|name| safe_name(name) && parity_name(name).is_none())
                        .ok_or_else(|| error("invalid extracted PAR2 filename"))?;
                    let path = if directory.is_empty() {
                        leaf.to_owned()
                    } else {
                        format!("{directory}/{leaf}")
                    };
                    if !output::safe_path(&path) || !covered.insert(path.to_lowercase()) {
                        return Err(error("conflicting extracted PAR2 output paths"));
                    }
                    let path = match paths.get(&path.to_lowercase()) {
                        Some(Some(existing)) => existing.clone(),
                        Some(None) => return Err(error("ambiguous extracted PAR2 filename")),
                        None => path,
                    };
                    checked_bytes = checked_bytes.saturating_add(file.length);
                    if checked_bytes > MAX_RANGE_SCAN_BYTES {
                        return Err(error("extracted PAR2 exceeds the range-read budget"));
                    }
                    if let Some(artifact) = files.get(&path) {
                        crate::meter::processed(artifact.bytes);
                        inputs.insert(
                            file.name.as_slice(),
                            context.open_from(&scopes, artifact).await?,
                        );
                    }
                    names.push(path);
                }
                let verified = set
                    .verify_parallel(&executor, |name| inputs.get(name), &context.cancel)
                    .await
                    .map_err(|err| error(err.to_string()))?;
                let mut missing = Vec::new();
                for (index, status) in verified.files().iter().enumerate() {
                    if !status.complete {
                        if index >= set.recoverable_files() {
                            return super::failed::unrepairable(
                                "extracted PAR2 found damage outside its recoverable files",
                                retain,
                            )
                            .map(|repair_failure| {
                                ExtractedVerification::Unrepairable { repair_failure }
                            });
                        }
                        missing.push((index, format!("group-{group}/file-{index}")));
                    }
                }
                if missing.is_empty() {
                    continue;
                }
                if files.len().saturating_add(missing.len()) > super::publication::MAX_OUTPUTS {
                    return Err(error("extracted PAR2 exceeds the output file limit"));
                }
                let plan = match verified.repair_plan(&context.store, &context.cancel).await {
                    Ok(plan) => plan,
                    Err(err) => {
                        return super::failed::plan_failure(err, retain).map(|repair_failure| {
                            ExtractedVerification::Unrepairable { repair_failure }
                        })
                    }
                };
                let repaired = match plan
                    .stage_files(
                        &executor,
                        &context.store,
                        &mut output,
                        &missing,
                        &context.cancel,
                    )
                    .await
                {
                    Ok(repaired) => repaired,
                    Err(err) => {
                        return super::failed::plan_failure(err, retain).map(|repair_failure| {
                            ExtractedVerification::Unrepairable { repair_failure }
                        })
                    }
                };
                for ((index, key), artifact) in missing.into_iter().zip(repaired) {
                    let name = names[index].clone();
                    files.insert(name.clone(), Artifact::staged(target, key, name, &artifact));
                }
            }
            // A volume that no set can use may describe the files that no set covers. One that
            // still names a set shows that a set was lost.
            let unchecked = strays.iter().any(|(directory, group)| {
                group.id.is_some()
                    || !sets.keys().any(|(checked, _)| checked == directory)
                    || files.keys().any(|name| {
                        directory_of(name).eq_ignore_ascii_case(directory)
                            && parity_name(name).is_none()
                            && !covered.contains(&name.to_lowercase())
                    })
            });
            if unchecked {
                return super::failed::unrepairable(
                    "extracted PAR2 data is damaged and leaves files unchecked",
                    retain,
                )
                .map(|repair_failure| ExtractedVerification::Unrepairable { repair_failure });
            }
            context
                .write_manifest(target, &files.into_values().collect::<Vec<_>>())
                .await?;
            Ok(ExtractedVerification::Changed(true))
        })
        .await
    }
}

/// Checks every file the SFV manifests list, and returns the names of both.
pub(super) async fn verify_sfv(
    context: &Phase<'_>,
    files: &BTreeMap<String, Artifact>,
) -> Result<Vec<String>> {
    let mut expected = BTreeMap::new();
    let mut folded = BTreeMap::new();
    for name in files.keys() {
        folded
            .entry(name.to_lowercase())
            .and_modify(|entry| *entry = None)
            .or_insert(Some(name));
    }
    let candidates = files.iter().filter(|(name, manifest)| {
        output::stem_ext(name).1.eq_ignore_ascii_case("sfv")
            && (1..=MAX_SFV_BYTES).contains(&manifest.bytes)
    });
    let mut checked: Vec<_> = candidates.clone().map(|(name, _)| name.clone()).collect();
    let mut manifests = stream::iter(candidates)
        .map(async |(_, manifest)| {
            let staged = context.open(manifest).await?;
            context
                .store
                .read_range(staged.key(), 0, manifest.bytes as usize)
                .await
                .map_err(storage_error)
        })
        .buffered(SFV_READS_IN_FLIGHT);
    while let Some(bytes) = manifests.next().await {
        let bytes = bytes?;
        let text = String::from_utf8_lossy(&bytes);
        for line in text.trim_start_matches('\u{feff}').lines().map(str::trim) {
            if line.is_empty() || line.starts_with(';') {
                continue;
            }
            let Some((path, checksum)) = line.rsplit_once(char::is_whitespace) else {
                continue;
            };
            let Some(checksum) = (checksum.len() == 8)
                .then(|| u32::from_str_radix(checksum, 16).ok())
                .flatten()
            else {
                continue;
            };
            let path = path.trim_end();
            let Some(name) = files
                .get_key_value(path)
                .map(|(name, _)| name)
                .or_else(|| folded.get(&path.to_lowercase()).copied().flatten())
            else {
                continue;
            };
            if expected
                .insert(name, checksum)
                .is_some_and(|old| old != checksum)
                || expected.len() > MAX_FILES
            {
                return Err(error("conflicting or excessive SFV entries"));
            }
        }
    }
    let bytes = expected
        .keys()
        .map(|name| files[*name].bytes)
        .fold(0u64, u64::saturating_add);
    if bytes > MAX_RANGE_SCAN_BYTES {
        return Err(error("SFV verification exceeds the range-read budget"));
    }
    for (name, checksum) in expected {
        if sfv_crc(context, &files[name]).await? != checksum {
            return Err(error(format!("SFV checksum mismatch for {name}")));
        }
        checked.push(name.clone());
    }
    Ok(checked)
}

async fn sfv_crc(context: &Phase<'_>, file: &Artifact) -> Result<u32> {
    if context.cancel.is_cancelled() {
        return Err(error("SFV verification cancelled"));
    }
    let staged = context.open(file).await?;
    let key = staged.key();
    let part_size = PART_SIZE as u64;
    let recorded = file.crcs.as_ref().and_then(|recorded| {
        let version = recorded.version.as_deref()?;
        (file.complete
            && !version.is_empty()
            && recorded.parts.len() as u64 == file.bytes.div_ceil(part_size))
        .then_some((recorded, version))
    });
    if let Some((recorded, version)) = recorded {
        if context.store.0.head(key).await?.is_some_and(|object| {
            object.size() == file.bytes
                && object.version() == version
                && object.etag() == recorded.etag
        }) {
            let runs = recorded
                .parts
                .iter()
                .zip((0..file.bytes).step_by(PART_SIZE))
                .map(|(&crc, offset)| (crc, (file.bytes - offset).min(part_size)))
                .collect::<Vec<_>>();
            return Ok(nzb_unpack::combine_crc32(&runs));
        }
    }
    let check_size = |size| {
        if size == file.bytes {
            Ok(())
        } else {
            Err(storage_error(StorageError::SizeMismatch {
                expected: file.bytes,
                actual: size,
            }))
        }
    };
    if file.bytes == 0 {
        let object = context
            .store
            .0
            .head(key)
            .await?
            .ok_or_else(|| storage_error(StorageError::MissingObject))?;
        check_size(object.size())?;
    }
    let mut crc = crc32fast::Hasher::new();
    let mut generation = None;
    for offset in (0..file.bytes).step_by(MAX_RANGE_BYTES) {
        if context.cancel.is_cancelled() {
            return Err(error("SFV verification cancelled"));
        }
        let length = (file.bytes - offset).min(MAX_RANGE_BYTES as u64) as usize;
        let (object, bytes) = context
            .store
            .read_range_with_metadata(key, offset, length)
            .await
            .map_err(storage_error)?;
        check_size(object.size())?;
        let version = object.version();
        if *generation.get_or_insert_with(|| version.clone()) != version {
            return Err(error("staged object changed during SFV verification"));
        }
        crc.update(&bytes);
    }
    Ok(crc.finalize())
}

const MAX_EARLY_INDEXES: usize = 8;
const MAX_EARLY_INDEX_BYTES: u64 = 4 * 1024 * 1024;

struct EarlyIndex {
    set: RecoverySet<'static>,
    names: Option<EarlyIndexNames>,
}

struct EarlyIndexNames {
    ordered: Vec<Rc<str>>,
    exact: HashSet<Rc<str>>,
    folded: BTreeSet<String>,
}

impl EarlyIndex {
    fn new(set: RecoverySet<'static>) -> Self {
        let names = set
            .files()
            .iter()
            .map(|file| std::str::from_utf8(&file.name).ok().map(Rc::from))
            .collect::<Option<Vec<Rc<str>>>>()
            .map(|ordered| EarlyIndexNames {
                exact: ordered.iter().cloned().collect(),
                folded: ordered
                    .iter()
                    .map(|name| name.to_ascii_lowercase())
                    .collect(),
                ordered,
            });
        Self { set, names }
    }
}

type ParsedIndex = Option<Rc<EarlyIndex>>;

#[derive(Default)]
pub(super) struct EarlyIndexes(Mutex<BTreeMap<(String, String), ParsedIndex>>);

impl EarlyIndexes {
    async fn read(&self, context: &Phase<'_>, artifact: &Artifact) -> Result<ParsedIndex> {
        let mut indexes = self.0.lock().await;
        Ok(
            match indexes.entry((artifact.scope.clone(), artifact.key.clone())) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let staged = context.open(artifact).await?;
                    let parsed = RecoverySet::read_index(&context.store, &staged, &context.cancel)
                        .await
                        .ok()
                        .map(EarlyIndex::new)
                        .map(Rc::new);
                    entry.insert(parsed).clone()
                }
            },
        )
    }
}

pub(super) async fn volumes_match_parity(
    pipeline: &Pipeline,
    context: &Phase<'_>,
    policy: &output::Policy,
    archive: &super::Archive,
    parity: &[Artifact],
    job_files: &BTreeSet<String>,
    indexes: &EarlyIndexes,
) -> Result<bool> {
    let lower = |name: &str| name.to_ascii_lowercase();
    let volume_names = archive
        .volumes
        .iter()
        .map(|volume| lower(&volume.name))
        .collect::<BTreeSet<_>>();
    if archive.volumes.is_empty()
        || volume_names.len() != archive.volumes.len()
        || archive
            .volumes
            .iter()
            .any(|volume| !volume.complete || volume.etag().is_none())
    {
        return Ok(false);
    }
    let mut inputs = BTreeMap::new();
    for volume in &archive.volumes {
        let digest = volume
            .digest
            .clone()
            .filter(|_| policy.quick_verify && !policy.quick_verify_ignored(&volume.name));
        inputs.insert(
            volume.name.as_bytes(),
            (context.open(volume).await?, digest),
        );
    }
    let candidates = parity
        .iter()
        .filter(|artifact| artifact.complete && artifact.bytes <= MAX_EARLY_INDEX_BYTES)
        .take(MAX_EARLY_INDEXES);
    for artifact in candidates {
        let Some(index) = indexes.read(context, artifact).await? else {
            continue;
        };
        let Some(names) = &index.names else {
            return Ok(false);
        };
        if !archive
            .volumes
            .iter()
            .any(|volume| names.exact.contains(volume.name.as_str()))
        {
            continue;
        }
        if names.folded.len() != names.ordered.len()
            || !names.folded.iter().all(|name| job_files.contains(name))
            || !archive
                .volumes
                .iter()
                .all(|volume| names.exact.contains(volume.name.as_str()))
        {
            return Ok(false);
        }
        let (groups, _) = super::group_archives(
            names
                .ordered
                .iter()
                .map(|name| Artifact {
                    scope: String::new(),
                    key: String::new(),
                    name: name.to_string(),
                    bytes: 0,
                    complete: false,
                    digest: None,
                    crcs: None,
                    etag: None,
                    landed_ms: None,
                    unproven: false,
                })
                .collect(),
        );
        if !groups.iter().any(|group| {
            group.format == archive.format
                && group
                    .volumes
                    .iter()
                    .map(|volume| lower(&volume.name))
                    .collect::<BTreeSet<_>>()
                    == volume_names
        }) {
            return Ok(false);
        }
        let set = &index.set;
        let executor = ServiceExecutor(pipeline.env.service("PAR2")?, crate::meter::service_call);
        let verified = set
            .verify_parallel_with_digests(
                &executor,
                |name| {
                    inputs
                        .get(name)
                        .map(|(artifact, digest)| (artifact, digest.as_ref()))
                },
                &context.cancel,
            )
            .await
            .map_err(|err| error(err.to_string()))?;
        let complete = set
            .files()
            .iter()
            .zip(verified.files())
            .filter(|(file, _)| inputs.contains_key(file.name.as_slice()))
            .filter(|(_, status)| status.complete)
            .count();
        return Ok(complete == archive.volumes.len());
    }
    Ok(false)
}
