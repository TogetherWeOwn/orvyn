use std::collections::{BTreeMap, BTreeSet};

use futures_util::{stream, StreamExt};
use md5::{digest::common::hazmat::SerializableState, Digest as _, Md5};
use nzb_core::checksum_lists::{Checksum, Claims, ListKind};
use nzb_par2::{workers::ServiceExecutor, DownloadDigest, RecoverySet};
use nzb_storage::{RangeStore, StagedArtifact, StagedScopes, StorageError, PART_SIZE};
use nzb_transport::workers::ByobReader;
use serde::{Deserialize, Serialize};
use worker::Result;

use super::{
    parity_name, safe_name, stand_in::Described, storage_error, Artifact, Downloads, Phase,
    Pipeline,
};
use crate::{error, output};

const MAX_LIST_BYTES: u64 = 256 * 1024;
const LIST_READS_IN_FLIGHT: usize = 2;
/// A range is read in small pieces so it never sits in JavaScript as a whole.
const SFV_READ: usize = 1024 * 1024;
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

struct LentVolume {
    directory: String,
    named_set: Option<[u8; 16]>,
    volume: Option<StagedArtifact>,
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
            let mut sets = BTreeMap::<_, Vec<_>>::new();
            let mut lent = Vec::new();
            let mut mixed = Vec::new();
            let mut mains = BTreeSet::new();
            let mut unled = BTreeSet::new();
            let mut arrived = BTreeSet::new();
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
                arrived.insert(artifact.name.to_lowercase());
                if parity_name(&artifact.name).is_some() {
                    parity_count += 1;
                    if parity_count > MAX_EXTRACTED_PARITY_FILES {
                        return Err(error("too many PAR2 volumes in extracted output"));
                    }
                    let directory = directory_of(&artifact.name).to_owned();
                    let mut named_set = None;
                    let volume = if artifact.bytes == 0 {
                        None
                    } else {
                        let staged = context.open_from(&scopes, &artifact).await?;
                        let prefix = context
                            .store
                            .read_staged(
                                staged.key(),
                                staged.etag(),
                                0,
                                artifact.bytes.min(64) as usize,
                            )
                            .await
                            .map_err(storage_error)?;
                        named_set = nzb_par2::probe_set_id(&prefix);
                        Some(staged)
                    };
                    let framed = match &volume {
                        Some(volume) => context.framed_sets(volume).await?,
                        None => None,
                    };
                    let shown = if let Some(framed) = framed {
                        // A volume that shows no set is lent to all.
                        let others = framed.named.difference(&framed.shown);
                        for &id in others.filter(|_| !framed.shown.is_empty()) {
                            mixed.push(((directory.clone(), id), volume.clone()));
                        }
                        if let Some(id) = framed.main {
                            mains.insert((directory.clone(), id));
                        } else {
                            unled.extend(framed.shown.iter().map(|&id| (directory.clone(), id)));
                        }
                        framed.shown
                    } else {
                        // A damaged header can name another real set. Only this volume's
                        // own Main packet can place it in a set.
                        RecoverySet::find_id(&context.store, &volume, &context.cancel)
                            .await
                            .map_err(|err| error(err.to_string()))?
                            .into_iter()
                            .inspect(|&id| {
                                mains.insert((directory.clone(), id));
                            })
                            .collect()
                    };
                    if shown.is_empty() {
                        lent.push(LentVolume {
                            directory,
                            named_set,
                            volume,
                        });
                    } else {
                        for id in shown {
                            sets.entry((directory.clone(), id))
                                .or_default()
                                .extend(volume.clone());
                        }
                    }
                    if !keep_parity {
                        continue;
                    }
                }
                if files.insert(artifact.name.clone(), artifact).is_some() {
                    return Err(error("duplicate extracted filename"));
                }
            }
            if !any_parity {
                return Ok(ExtractedVerification::Changed(false));
            }
            // A volume that shows one set can also hold recovery slices of another.
            for (key, volume) in mixed {
                if let Some(volumes) = sets.get_mut(&key) {
                    volumes.extend(volume);
                }
            }
            if mains.len() > MAX_EXTRACTED_PARITY_SETS
                || sets.len() - mains.len() > MAX_EXTRACTED_PARITY_FILES
            {
                return Err(error("too many PAR2 volumes in extracted output"));
            }
            let mut strays = vec![true; lent.len()];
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
            let mut checked = BTreeSet::new();
            let mut checked_bytes = 0u64;
            let damaged = || {
                super::failed::unrepairable(
                    "extracted PAR2 data is damaged and leaves files unchecked",
                    retain,
                )
                .map(|repair_failure| ExtractedVerification::Unrepairable { repair_failure })
            };
            // A set that is not the first of any volume is read last, and only if a file that it
            // describes did not arrive.
            let (first, further): (Vec<_>, Vec<_>) =
                sets.iter().partition(|(key, _)| mains.contains(*key));
            let ordered = first
                .into_iter()
                .map(|set| (false, set))
                .chain(further.into_iter().map(|set| (true, set)));
            for (group, (further, ((directory, id), volumes))) in ordered.enumerate() {
                let known = |file: &nzb_par2::File| {
                    std::str::from_utf8(&file.name).is_ok_and(|name| {
                        let path = if directory.is_empty() {
                            name.to_lowercase()
                        } else {
                            format!("{directory}/{name}").to_lowercase()
                        };
                        // PAR2 files are not of the output, so none of them is missing.
                        parity_name(name).is_some()
                            || arrived.contains(&path)
                            || covered.contains(&path)
                    })
                };
                let own = volumes.len();
                let volumes = volumes
                    .iter()
                    .chain(
                        lent.iter()
                            .filter(|lender| &lender.directory == directory)
                            .filter_map(|lender| lender.volume.as_ref()),
                    )
                    .collect::<Vec<_>>();
                let all_checked = |described: &[nzb_par2::File]| {
                    !described.is_empty()
                        && described.iter().all(|file| {
                            checked.contains(&(directory, file.name.clone(), file.length, file.md5))
                        })
                };
                let set =
                    match RecoverySet::read_set(&context.store, *id, &volumes, &context.cancel)
                        .await
                    {
                        Ok(set) => set,
                        Err(nzb_par2::Error::MissingIndex(_)) => {
                            match RecoverySet::described(
                                &context.store,
                                *id,
                                &volumes,
                                &context.cancel,
                            )
                            .await
                            {
                                // Without a Main packet, a volume is of no use for the check.
                                Ok(files)
                                    if further
                                        && (all_checked(&files)
                                            || !unled.contains(&(directory.clone(), *id))
                                                && files.iter().all(known)) =>
                                {
                                    continue;
                                }
                                Ok(_)
                                | Err(nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_)) => {
                                    return damaged()
                                }
                                Err(err) => return Err(error(err.to_string())),
                            }
                        }
                        Err(nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_)) if further => {
                            match RecoverySet::described(
                                &context.store,
                                *id,
                                &volumes,
                                &context.cancel,
                            )
                            .await
                            {
                                Ok(files)
                                    if all_checked(&files)
                                        || !unled.contains(&(directory.clone(), *id))
                                            && files.iter().all(known) =>
                                {
                                    continue;
                                }
                                Ok(_)
                                | Err(nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_)) => {
                                    return damaged()
                                }
                                Err(err) => return Err(error(err.to_string())),
                            }
                        }
                        Err(err) => return Err(error(err.to_string())),
                    };
                for index in 0..own {
                    if set.holds(index).is_none() {
                        return Err(error("a PAR2 volume could not be read"));
                    }
                }
                let mut index = own;
                for (stray, lender) in strays.iter_mut().zip(&lent) {
                    if &lender.directory != directory || lender.volume.is_none() {
                        continue;
                    }
                    match set.holds(index) {
                        Some(true) => *stray = false,
                        Some(false) => {}
                        // Another try can read it. Without it, nothing shows what the volume is.
                        None => return Err(error("a PAR2 volume could not be read")),
                    }
                    index += 1;
                }
                // Another set can describe the same files, for example with another block size.
                let described = set
                    .files()
                    .iter()
                    .map(|file| (directory, file.name.clone(), file.length, file.md5))
                    .collect::<Vec<_>>();
                if described.iter().all(|file| checked.contains(file))
                    || further && set.files().iter().all(known)
                {
                    continue;
                }
                let mut inputs = BTreeMap::new();
                let mut names = Vec::with_capacity(set.files().len());
                for (file, description) in set.files().iter().zip(&described) {
                    let leaf = std::str::from_utf8(&file.name)
                        .ok()
                        .filter(|name| safe_name(name) && parity_name(name).is_none())
                        .ok_or_else(|| error("invalid extracted PAR2 filename"))?;
                    let path = if directory.is_empty() {
                        leaf.to_owned()
                    } else {
                        format!("{directory}/{leaf}")
                    };
                    if !output::safe_path(&path)
                        || !covered.insert(path.to_lowercase()) && !checked.contains(description)
                    {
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
                checked.extend(described);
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
                let plan = match verified.repair_plan() {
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
            // names a set that was not checked shows that a set was lost.
            let unchecked = strays.iter().zip(&lent).any(|(&stray, lender)| {
                let directory = &lender.directory;
                stray
                    && (lender
                        .named_set
                        .is_some_and(|id| !sets.contains_key(&(directory.clone(), id)))
                        || !sets.keys().any(|(checked, _)| checked == directory)
                        || files.keys().any(|name| {
                            directory_of(name).eq_ignore_ascii_case(directory)
                                && parity_name(name).is_none()
                                && !covered.contains(&name.to_lowercase())
                        }))
            });
            if unchecked {
                return damaged();
            }
            context
                .write_manifest(target, &files.into_values().collect::<Vec<_>>())
                .await?;
            Ok(ExtractedVerification::Changed(true))
        })
        .await
    }
}

/// What the SFV files and MD5 lists of a job say about its files.
pub(super) struct Lists {
    /// The files that a list proves, and the lists.
    pub proven: BTreeSet<String>,
    /// The files that a list names, when none of them has its checksum.
    unmet: Vec<(Vec<String>, Vec<Checksum>)>,
    conflict: bool,
    budget: u64,
    /// What was read of the files, by their scope and key.
    md5s: BTreeMap<(String, String), [u8; 16]>,
    crcs: BTreeMap<(String, String), u32>,
}

impl Lists {
    pub(super) fn new() -> Self {
        Self {
            proven: BTreeSet::new(),
            unmet: Vec::new(),
            conflict: false,
            budget: MAX_RANGE_SCAN_BYTES,
            md5s: BTreeMap::new(),
            crcs: BTreeMap::new(),
        }
    }

    /// Reads the lists and checks the files with the names in them. A file also has the name that it was
    /// posted with. `volumes` are the PAR2 volumes that are published. `copies` are files that have the
    /// content of another file. A copy has only its own name, and no other file counts for that name.
    ///
    /// A later call with more copies replaces what the lists say, and reads no file again.
    pub(super) async fn read(
        mut self,
        context: &Phase<'_>,
        files: &BTreeMap<String, Artifact>,
        volumes: &[Artifact],
        copies: &[Artifact],
        downloads: &Downloads,
        described: &[Described],
    ) -> Result<Self> {
        let lists = &mut self;
        lists.unmet.clear();
        lists.conflict = false;
        let first_copy = files.len() + volumes.len();
        let copied: BTreeSet<_> = copies.iter().map(|copy| &copy.name).collect();
        let others = volumes.iter().chain(copies).map(|file| (&file.name, file));
        let files: Vec<_> = files.iter().chain(others).collect();
        let mut names = Vec::new();
        let mut texts = Vec::new();
        for (number, &(name, file)) in files.iter().enumerate() {
            let posted = file
                .download(downloads)
                .filter(|_| number < first_copy)
                .map(|download| &download.name);
            for name in [Some(name), posted.filter(|posted| *posted != name)]
                .into_iter()
                .flatten()
            {
                if number >= first_copy || !copied.contains(name) {
                    names.push((name.as_str(), number));
                }
                if let Some(kind) = ListKind::of(name) {
                    if file.complete && (1..=MAX_LIST_BYTES).contains(&file.bytes) {
                        texts.push((number, kind, file));
                    }
                }
            }
        }
        let mut claims = Claims::new(names);
        let mut texts = stream::iter(texts)
            .map(async |(number, kind, file)| {
                let staged = context.open(file).await?;
                context
                    .store
                    .read_staged(staged.key(), staged.etag(), 0, file.bytes as usize)
                    .await
                    .map(|bytes| (number, kind, bytes))
                    .map_err(storage_error)
            })
            .buffered(LIST_READS_IN_FLIGHT);
        while let Some(text) = texts.next().await {
            let (number, kind, bytes) = text?;
            let (name, file) = files[number];
            if claims.read(number, kind, &String::from_utf8_lossy(&bytes)) && file.checked {
                lists.proven.insert(name.clone());
            }
        }
        let Ok(claims) = claims.finish() else {
            lists.conflict = true;
            return Ok(self);
        };
        for claim in claims {
            let mut unmet = Vec::new();
            for number in claim.files {
                let (name, file) = files[number];
                if file.complete
                    && lists
                        .holds(context, (name, file), described, &claim.checksums)
                        .await?
                {
                    lists.proven.insert(name.clone());
                    unmet.clear();
                    break;
                }
                unmet.push(name.clone());
            }
            if !unmet.is_empty() {
                lists.unmet.push((unmet, claim.checksums));
            }
        }
        Ok(self)
    }

    /// Fails if a file is not the one that a list names. `dropped` are the downloads that were left out,
    /// each with the finished file that it is.
    pub(super) async fn settle(
        mut self,
        context: &Phase<'_>,
        files: &BTreeMap<String, Artifact>,
        dropped: &[(String, String)],
        described: &[Described],
    ) -> Result<()> {
        if self.conflict {
            return Err(error("two checksum lines for one file"));
        }
        'unmet: for (names, checksums) in std::mem::take(&mut self.unmet) {
            for (_, name) in dropped.iter().filter(|(name, _)| names.contains(name)) {
                let finished = (name, &files[name]);
                if self.holds(context, finished, described, &checksums).await? {
                    continue 'unmet;
                }
            }
            let kind = match checksums[..] {
                [Checksum::Md5(_), ..] => "MD5",
                _ => "SFV",
            };
            return Err(error(format!("{kind} checksum mismatch for {}", names[0])));
        }
        Ok(())
    }

    /// Whether the file has one of the checksums. PAR2 has compared the files that it describes with
    /// their MD5, so they are not read again.
    async fn holds(
        &mut self,
        context: &Phase<'_>,
        (name, file): (&String, &Artifact),
        described: &[Described],
        checksums: &[Checksum],
    ) -> Result<bool> {
        let known = described.iter().find(|known| known.name == *name);
        let object = (file.scope.clone(), file.key.clone());
        if let [Checksum::Md5(_), ..] = checksums {
            let recorded = file.digest.as_ref().map(|digest| digest.full);
            let recorded = recorded.or(self.md5s.get(&object).copied());
            let md5 = match known.map(|known| known.md5).or(recorded) {
                Some(md5) => md5,
                None => {
                    self.spend(file)?;
                    let service = context.env.service("PAR2")?;
                    let executor = ServiceExecutor(service, crate::meter::service_call);
                    let staged = context.open(file).await?;
                    let md5 = nzb_par2::file_md5(&executor, &staged, &context.cancel)
                        .await
                        .map_err(|err| error(err.to_string()))?;
                    self.md5s.insert(object, md5);
                    md5
                }
            };
            return Ok(checksums.contains(&Checksum::Md5(md5)));
        }
        if let Some(known) = known.and_then(|known| known.checksum.as_ref()) {
            let same = |checksum: &Checksum| matches!(checksum, Checksum::Crc32(crc32) if known.matches(file.bytes, *crc32));
            if checksums.iter().any(same) {
                return Ok(true);
            }
        }
        let crc = match self.crcs.get(&object) {
            Some(&crc) => crc,
            None => sfv_crc(context, file, Some(self)).await?,
        };
        self.crcs.insert(object, crc);
        Ok(checksums.contains(&Checksum::Crc32(crc)))
    }

    fn spend(&mut self, file: &Artifact) -> Result<()> {
        let left = self.budget.checked_sub(file.bytes);
        self.budget =
            left.ok_or_else(|| error("the checksum lists exceed the range-read budget"))?;
        Ok(())
    }
}

pub(super) fn combine_parts(bytes: u64, parts: &[u32]) -> u32 {
    let runs = parts
        .iter()
        .zip((0..bytes).step_by(PART_SIZE))
        .map(|(&crc, offset)| (crc, (bytes - offset).min(PART_SIZE as u64)))
        .collect::<Vec<_>>();
    nzb_unpack::combine_crc32(&runs)
}

pub(super) async fn sfv_crc(
    context: &Phase<'_>,
    file: &Artifact,
    lists: Option<&mut Lists>,
) -> Result<u32> {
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
            return Ok(combine_parts(file.bytes, &recorded.parts));
        }
    }
    if let Some(lists) = lists {
        lists.spend(file)?;
    }
    let check_object = |object: &worker::Object| {
        nzb_storage::check_etag(staged.etag(), &object.etag()).map_err(storage_error)?;
        let size = object.size();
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
        check_object(&object)?;
    }
    let mut crc = crc32fast::Hasher::new();
    let mut generation = None;
    let mut buffer = vec![0; SFV_READ];
    for offset in (0..file.bytes).step_by(PART_SIZE) {
        if context.cancel.is_cancelled() {
            return Err(error("SFV verification cancelled"));
        }
        let length = (file.bytes - offset).min(part_size) as usize;
        let (object, body) = context
            .store
            .open_range_with_metadata(key, offset, length)
            .await
            .map_err(storage_error)?;
        check_object(&object)?;
        let version = object.version();
        if *generation.get_or_insert_with(|| version.clone()) != version {
            return Err(error("staged object changed during SFV verification"));
        }
        let mut reader = ByobReader::new(&body, SFV_READ as u32)?;
        for read in (0..length).step_by(SFV_READ) {
            let bytes = &mut buffer[..SFV_READ.min(length - read)];
            reader.read_exact(bytes).await?;
            crc.update(bytes);
        }
        if !reader.at_end().await? {
            return Err(error("staged range is longer than requested"));
        }
    }
    Ok(crc.finalize())
}
