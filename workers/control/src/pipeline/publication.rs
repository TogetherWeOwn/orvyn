use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::{stream, StreamExt};
use nzb_par2::workers::ServiceExecutor;
use nzb_storage::{
    s3::S3Store,
    workers::{R2Store, WorkerDestination, WorkerHttp},
    CleanupJournal, Destination, RangeStore, StagedScopes, PART_SIZE,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use worker::Result;

use super::{
    checks, manifest_key, saved_names, storage_error, Archive, Artifact, Hold, Phase, Pipeline,
    MAX_INDEX, MAX_MANIFEST,
};
use crate::{
    api::{self, Params},
    config,
    coordinator::{self, Command, ID_PREFIX},
    db::{FinalJournal, Job},
    error,
    output::{self, Collision, Policy, Sort, UnwantedAction},
};

pub(super) const MAX_OUTPUTS: usize = 16_384;
const MAX_KEY_BYTES: usize = 1024;
const MANIFEST_READS_IN_FLIGHT: usize = 3;
const MANIFEST_JOURNAL_BATCH: usize = 64;
const SIGNATURE_READS_IN_FLIGHT: usize = 4;
const CATALOG_READS_IN_FLIGHT: usize = 2;

/// Paths of an archive published in the step that checks them, which bounds that step's D1
/// queries for its outputs.
const MAX_CHECKED_PATHS: usize = 64;

/// The result of a publication step that checked the archives' paths first.
#[derive(Deserialize, Serialize)]
pub(super) enum CheckedPublication {
    /// The first archive was published to this path.
    Published(String),
    /// The paths are known, but the archive publishes in its own step: it has many outputs or
    /// post-processing was paused.
    Deferred,
    /// A path depends on content, or the job was cancelled; nothing was published.
    Staged,
}

#[derive(Deserialize, Serialize)]
pub(super) enum Publication {
    Ready,
    Published(String),
    Hold(Hold),
    Abort,
    Resubmitted(u8),
    NestedRejected,
    Cancelled,
}

/// Keep publication within the preparation step for a few single-part files.
pub(super) fn fits_inline(files: &[Artifact]) -> bool {
    (1..=3).contains(&files.len())
        && files
            .iter()
            .all(|file| file.complete && (1..=PART_SIZE as u64).contains(&file.bytes))
}

pub(super) fn scope(id: &str, position: usize) -> String {
    format!("{id}-publish{position}")
}

/// These policies determine final names and acceptance from each entry header.
/// Content-dependent checks and job-wide rewrites use the staged output plan.
pub(super) fn streamable(policy: &Policy) -> bool {
    policy.direct_unpack
        && !policy.pause_download_during_processing
        && !policy.collapse_folders
        && !policy.recursive_unpack
        && !policy.verify_extracted_parity
        && !policy.resubmit_nzb_only
        && !policy.ignore_samples
        && policy.cleanup_extensions.is_empty()
        && policy.sorters.iter().all(|sorter| !sorter.enabled)
        && matches!(policy.collision, Collision::Fail)
        && matches!(policy.unwanted_action, UnwantedAction::Allow)
        && matches!(policy.password_action, output::PasswordAction::Fail)
}

pub(super) fn has_path_catalog(archive: &Archive) -> bool {
    matches!(archive.format.as_str(), "zip" | "7z")
}

#[derive(Deserialize, Serialize)]
struct DestinationManifest {
    names: Vec<String>,
    metadata_bytes: usize,
}

impl Phase<'_> {
    pub(super) async fn record_output(
        &self,
        destination: &config::Destination,
        root: &str,
    ) -> Result<()> {
        if root.starts_with(super::FAILED_PREFIX) {
            return Err(error("invalid publication path"));
        }
        self.claim_output(destination, root, None).await?;
        Ok(())
    }

    /// Records the destination and the output prefix of this job in one statement, keeping a
    /// value an earlier step or attempt already saved, and returns the prefix now stored.
    /// `claimed` is the job row the root was derived from: the write only matches while that
    /// row still has the category, name and prefix the root came from, because a category or
    /// name change can land between the phase claim and publication. `None` means the root
    /// came from a fresh read of the row, so the write needs no guard.
    async fn claim_output(
        &self,
        destination: &config::Destination,
        root: &str,
        claimed: Option<&Job>,
    ) -> Result<Option<String>> {
        use worker::wasm_bindgen::JsValue;
        let sealed = crate::history::seal_destination(self.env, self.id, destination)?;
        let mut args: Vec<JsValue> = vec![sealed.into(), root.into(), self.id.into()];
        let mut guard = "";
        if let Some(job) = claimed {
            guard = " AND category = ?4 AND name = ?5 AND output_prefix IS ?6";
            args.push(job.category.as_str().into());
            args.push(job.name.as_str().into());
            args.push(
                job.output_prefix
                    .as_deref()
                    .map_or(JsValue::NULL, Into::into),
            );
        }
        self.db
            .sql(
                &format!(
                    "UPDATE jobs SET publication_destination = coalesce(publication_destination, ?1),
                         output_prefix = coalesce(output_prefix, ?2)
                     WHERE id = ?3{guard} RETURNING output_prefix"
                ),
                &args,
            )?
            .first(Some("output_prefix"))
            .await
    }

    pub(super) async fn write_manifest(&self, scope: &str, files: &[Artifact]) -> Result<()> {
        if files.is_empty() {
            return Err(error("empty archive output manifest"));
        }
        self.write_checkpoint(scope, files).await
    }

    pub(super) async fn write_checkpoint(
        &self,
        scope: &str,
        data: &(impl Serialize + ?Sized),
    ) -> Result<()> {
        let manifest =
            serde_json::to_vec(data).map_err(|_| error("could not record archive output"))?;
        if manifest.len() > MAX_MANIFEST {
            return Err(error("oversized archive output manifest"));
        }
        let key = manifest_key(scope);
        self.journal()
            .track(&key, None)
            .await
            .map_err(storage_error)?;
        self.store.0.put(key, manifest).execute().await?;
        Ok(())
    }

    pub(super) async fn read_manifest(&self, scope: &str) -> Result<Vec<Artifact>> {
        self.read_checkpoint(scope).await
    }

    pub(super) async fn read_checkpoint<T: DeserializeOwned>(&self, scope: &str) -> Result<T> {
        self.find_checkpoint(scope)
            .await?
            .ok_or_else(|| error("missing archive manifest"))
    }

    pub(super) async fn find_checkpoint<T: DeserializeOwned>(
        &self,
        scope: &str,
    ) -> Result<Option<T>> {
        let Some(object) = self.store.0.get(manifest_key(scope)).execute().await? else {
            return Ok(None);
        };
        if object.size() > MAX_MANIFEST as u64 {
            return Err(error("oversized archive manifest"));
        }
        let bytes = object
            .body()
            .ok_or_else(|| error("missing archive manifest body"))?
            .bytes()
            .await?;
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| error("invalid archive manifest"))
    }
}

impl Pipeline {
    pub(super) async fn archive_names_are_static(
        &self,
        archives: &[Archive],
    ) -> Result<Option<bool>> {
        self.phase("Preparing output", async |context| {
            let settings = context.settings()?;
            for archive in archives {
                if !archive_names_are_static(context, &settings.output, archive).await? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await
    }

    /// Publishes an archive whose volumes all match the job's PAR2 descriptions before the
    /// rest of the job has downloaded. Returns `None` inside the option when the archive is not
    /// provably intact or its final names are not known yet; the regular path then handles it.
    pub(super) async fn publish_verified(
        &self,
        scope: &str,
        archive: &Archive,
        parity: &[Artifact],
        completed: &[String],
        job_files: &BTreeSet<String>,
        indexes: &checks::EarlyIndexes,
    ) -> Result<Option<Option<String>>> {
        self.phase("Publishing", async |context| {
            let settings = context.settings()?;
            if !checks::volumes_match_parity(
                self,
                context,
                &settings.output,
                archive,
                parity,
                job_files,
                indexes,
            )
            .await?
                || (settings.output.deobfuscate
                    && !archive_names_are_static(context, &settings.output, archive).await?)
                || context.resumable_rar5(archive).await?.is_some()
            {
                return Ok(None);
            }
            // Journal the scope before any destination write: it marks the job as publishing
            // early, which keeps post-processing cancellation available, and its manifest key
            // is removed with the rest of staging.
            context
                .journal()
                .track(&manifest_key(scope), None)
                .await
                .map_err(storage_error)?;
            self.destination_sink(context, &settings, scope, archive, completed)
                .await
                .map(Some)
        })
        .await
    }

    /// Checks that every archive publishes under paths known before extraction, then streams
    /// the first archive to the destination in the same step. A path that depends on content
    /// returns no path, and the archives take the staged route instead.
    pub(super) async fn extract_checked_to_destination(
        &self,
        scope: &str,
        archives: &[Archive],
    ) -> Result<Option<CheckedPublication>> {
        // Post-processing stays cancellable while the paths are read.
        self.phase("Preparing output", async |context| {
            let settings = context.settings()?;
            let Some(first) = archives.first() else {
                return Err(error("no archive to publish"));
            };
            // Catalog lookups are read-only. Consume them in archive order so a later
            // failure cannot override an earlier decision to use staged extraction.
            let mut catalogs = stream::iter(archives)
                .map(|archive| static_paths(context, &settings.output, archive))
                .buffered(CATALOG_READS_IN_FLIGHT);
            let mut first_paths = 0;
            while let Some(catalog) = catalogs.next().await {
                let Some(paths) = catalog? else {
                    // An earlier attempt of this step that set the output prefix may have
                    // written to the destination, so the step keeps its route and retries.
                    let started = context
                        .db
                        .job(context.id)
                        .await?
                        .is_some_and(|job| job.output_prefix.is_some());
                    if started {
                        return Err(error("archive paths could not be read"));
                    }
                    return Ok(CheckedPublication::Staged);
                };
                if first_paths == 0 {
                    first_paths = paths.max(1);
                }
            }
            // The separate step waits for a pause on entry, as publication did before.
            if first_paths > MAX_CHECKED_PATHS
                || crate::scheduler::post_processing_paused(context.db).await?
            {
                return Ok(CheckedPublication::Deferred);
            }
            if !context.db.begin_publication(context.id).await? {
                // Cancelled while the paths were read: the staged route's next step stops.
                return Ok(CheckedPublication::Staged);
            }
            let path = self
                .destination_sink(context, &settings, scope, first, &[])
                .await?;
            Ok(CheckedPublication::Published(path))
        })
        .await
    }

    pub(super) async fn extract_to_destination(
        &self,
        scope: &str,
        archive: &Archive,
        completed: &[String],
    ) -> Result<Option<String>> {
        self.phase("Publishing", async |context| {
            let settings = context.settings()?;
            self.destination_sink(context, &settings, scope, archive, completed)
                .await
        })
        .await
    }

    async fn destination_sink(
        &self,
        context: &Phase<'_>,
        settings: &config::Settings,
        scope: &str,
        archive: &Archive,
        completed: &[String],
    ) -> Result<String> {
        crate::meter::inputs_landed(archive.last_volume_landed_ms());
        {
            let policy = &settings.output;
            let derive = |job: &Job| {
                job.output_prefix.clone().unwrap_or_else(|| {
                    root_path(
                        policy,
                        None,
                        settings.category_directory(&job.category),
                        &job.name,
                        context.id,
                    )
                })
            };
            // The phase claim already returned this job's row, so one statement records the
            // destination and the prefix without reading it again.
            let claimed = context.job;
            let root = derive(claimed);
            if root.starts_with(super::FAILED_PREFIX) {
                return Err(error("invalid publication path"));
            }
            let (root, job_bytes) = match context
                .claim_output(&settings.destination, &root, Some(claimed))
                .await?
            {
                Some(stored) => (stored, claimed.bytes),
                None => {
                    // A category or name change landed after the claim: derive the root from
                    // the current row, as a read in this step would have.
                    let job = context
                        .db
                        .job(context.id)
                        .await?
                        .ok_or_else(|| error("missing job"))?;
                    let root = derive(&job);
                    if root.starts_with(super::FAILED_PREFIX) {
                        return Err(error("invalid publication path"));
                    }
                    let stored = context
                        .claim_output(&settings.destination, &root, None)
                        .await?
                        .ok_or_else(|| error("missing job"))?;
                    (stored, job.bytes)
                }
            };
            if root.starts_with(super::FAILED_PREFIX) {
                return Err(error("invalid publication path"));
            }

            let mut used = BTreeSet::new();
            let mut metadata_bytes = 0;
            for scope in completed {
                let manifest: DestinationManifest = context.read_checkpoint(scope).await?;
                used.extend(manifest.names);
                metadata_bytes += manifest.metadata_bytes;
            }
            let prior_bytes = metadata_bytes;
            let (r2, s3, current);
            let destination: WorkerDestination<'_, crate::outbound::Client<'_>> =
                match &settings.destination {
                    config::Destination::R2 => {
                        r2 = R2Store(context.env.bucket("COMPLETED")?);
                        Destination::R2(&r2)
                    }
                    config::Destination::S3 { external } => {
                        current = config::current(context.env, context.db).await?;
                        s3 = S3Store::new(
                            external.config().map_err(storage_error)?,
                            WorkerHttp(crate::outbound::Client::new(context.env, &current)),
                        );
                        Destination::ExternalS3(&s3)
                    }
                };
            let final_journal = FinalJournal {
                db: context.db,
                job_id: context.id,
            };
            let volumes = context.open_archive(archive).await?;
            let volumes = volumes.iter().collect::<Vec<_>>();
            let mut claim = |path: &str| {
                let (folder, leaf) = path.rsplit_once('/').unwrap_or(("", path));
                let (stem, extension) = output::stem_ext(leaf);
                let name = if policy.rename_ignored(leaf) {
                    policy.relative_path(folder, leaf)
                } else {
                    policy.file_path(folder, stem, extension)
                };
                if !output::safe_path(&name) || root.len() + name.len() + 1 > MAX_KEY_BYTES {
                    return Err(nzb_unpack::Error::Invalid(
                        "invalid or oversized output path",
                    ));
                }
                let canonical = name.to_lowercase();
                if !used.insert(canonical.clone()) {
                    return Err(nzb_unpack::Error::Invalid("output filenames collide"));
                }
                metadata_bytes += "unpacked/".len() + 2 * path.len();
                if used.len() > MAX_OUTPUTS || metadata_bytes > MAX_MANIFEST {
                    return Err(nzb_unpack::Error::Invalid(
                        "output exceeds the publication metadata limit",
                    ));
                }
                Ok((format!("{root}/{name}"), canonical))
            };
            // Stored ZIP members are copied range by range; anything else, or
            // a catalog that cannot be read here, goes through the decoder.
            let stored = match (&destination, archive.format.as_str()) {
                (Destination::R2(_), "zip") => nzb_unpack::stored_zip(
                    &context.store,
                    &volumes,
                    &archive.prefix,
                    &context.cancel,
                )
                .await
                .ok()
                .flatten(),
                _ => None,
            };
            let mut pool = None;
            let result = if let (Some(layout), Destination::R2(bucket)) = (&stored, &destination) {
                let executor =
                    ServiceExecutor(context.env.service("PAR2")?, crate::meter::service_call);
                let mut outputs = Vec::with_capacity(layout.members.len());
                let mut entries = Vec::with_capacity(layout.members.len());
                let claimed = layout.members.iter().try_for_each(|member| {
                    let (key, canonical) = claim(&member.path)?;
                    outputs.push((member, key));
                    entries.push((member.path.clone(), canonical));
                    Ok::<_, nzb_unpack::Error>(())
                });
                let composer = super::compose::Composer::from_env(context.env);
                match (claimed, composer) {
                    (Ok(()), Some(composer)) => {
                        let crcs = archive
                            .volumes
                            .iter()
                            .zip(&volumes)
                            .filter_map(|(artifact, staged)| {
                                Some((staged.key().to_owned(), artifact.crcs.clone()?))
                            })
                            .collect();
                        match super::compose::publish(
                            &composer,
                            &context.store,
                            bucket,
                            layout,
                            &crcs,
                            &outputs,
                            &context.cancel,
                            &final_journal,
                        )
                        .await
                        {
                            Ok(left) if !left.is_empty() => {
                                let left = left
                                    .into_iter()
                                    .map(|position| outputs[position].clone())
                                    .collect::<Vec<_>>();
                                super::stored::publish(
                                    bucket,
                                    &executor,
                                    layout,
                                    &left,
                                    &context.cancel,
                                    &final_journal,
                                    super::stored::Reads::Legacy,
                                )
                                .await
                                .map(|()| entries)
                            }
                            result => result.map(|_| entries),
                        }
                    }
                    (Ok(()), None) => super::stored::publish(
                        bucket,
                        &executor,
                        layout,
                        &outputs,
                        &context.cancel,
                        &final_journal,
                        super::stored::Reads::for_job(job_bytes, context.env, context.id)?,
                    )
                    .await
                    .map(|()| entries),
                    (Err(error), _) => Err(error),
                }
            } else {
                let password = context.db.archive_password(context.env, context.id).await?;
                let dictionaries =
                    pool.insert(crate::window::DictionaryPool::new(context.env, false)?);
                nzb_unpack::decode_outputs(
                    &context.store,
                    &volumes,
                    &archive.prefix,
                    |_| password,
                    &context.cancel,
                    Some(&*dictionaries),
                    async |path: &str, size, bytes| {
                        let (key, canonical) = claim(path)?;
                        destination
                            .upload(&key, bytes, size, &context.cancel, &final_journal)
                            .await?;
                        crate::meter::output(size);
                        Ok(canonical)
                    },
                )
                .await
            };
            if let Some(pool) = pool {
                pool.close().await;
            }
            let entries = result.map_err(|err| {
                if err.is_password_error() {
                    error("No supplied archive password worked")
                } else {
                    error(err.to_string())
                }
            })?;
            if entries.is_empty() {
                return Err(error("empty archive output manifest"));
            }
            context
                .write_checkpoint(
                    scope,
                    &DestinationManifest {
                        names: entries.into_iter().map(|(_, name)| name).collect(),
                        metadata_bytes: metadata_bytes - prior_bytes,
                    },
                )
                .await?;
            Ok(format!(
                "{}/{root}",
                settings.completed_path.trim_end_matches('/')
            ))
        }
    }

    pub(super) async fn prepare_output(
        &self,
        singles: Vec<Artifact>,
        scopes: &[String],
        inline: bool,
    ) -> Result<Option<Publication>> {
        self.phase("Preparing output", async |context| {
            let job = context.job;
            let settings = context.settings()?;
            let policy = &settings.output;
            let directory = settings.category_directory(&job.category);
            let sort = policy.sort(&job.name, &job.category);
            let inline = inline && matches!(&settings.destination, config::Destination::R2);
            // An inline claim may already have saved the prefix that publication will use,
            // so names are checked against it rather than one derived from a renamed job.
            let root = match job.output_prefix.as_deref().filter(|_| inline) {
                Some(prefix) => prefix.to_owned(),
                None => root_path(policy, sort.as_ref(), directory, &job.name, context.id),
            };
            // A retry after a partial publish continues the plan its first attempt saved,
            // so a rename since then cannot publish a file again under another name.
            if let Some(prefix) = job.output_prefix.as_deref().filter(|_| inline) {
                let saved = context
                    .find_checkpoint::<Vec<Artifact>>(&scope(context.id, 0))
                    .await?;
                let valid = |saved: &Vec<Artifact>| {
                    saved_names::covered(&singles, saved)
                        && saved.iter().all(|file| {
                            output::safe_path(&file.name)
                                && prefix.len() + file.name.len() < MAX_KEY_BYTES
                        })
                };
                if let Some(saved) = saved.filter(valid) {
                    let result =
                        publish_standalone_r2(context, &settings, prefix, &saved, false).await?;
                    return Ok(result.unwrap_or(Publication::Ready));
                }
            }
            let mut batches = vec![singles];
            let mut files = batches[0].len();
            let mut bytes = 0;
            // Apply the aggregate limits and resolve collisions in archive order.
            let mut manifests = stream::iter(scopes)
                .map(|scope| context.read_manifest(scope))
                .buffered(MANIFEST_READS_IN_FLIGHT);
            while let Some(batch) = manifests.next().await {
                let batch = batch?;
                files += batch.len();
                bytes += batch
                    .iter()
                    .map(|artifact| artifact.key.len() + artifact.name.len())
                    .sum::<usize>();
                if files > MAX_OUTPUTS || bytes > MAX_MANIFEST {
                    return Err(error("output exceeds the publication metadata limit"));
                }
                batches.push(batch);
            }

            for (position, batch) in batches.iter_mut().enumerate() {
                if context.cancel.is_cancelled() {
                    return Err(error("output preparation cancelled"));
                }
                batch.retain(|artifact| !policy.cleanup(&artifact.name));
                if position > 0 && policy.collapse_folders {
                    collapse(batch, scopes.len() == 1);
                }
                rename(context, policy, sort.as_ref(), &job.name, batch).await?;
                batch.retain(|artifact| !policy.cleanup_extension(&artifact.name));
            }

            // Judge only deliverable filenames, after cleanup and signature-based renaming.
            if let Some(outcome) = filter(policy, &mut batches)? {
                return Ok(outcome);
            }
            if policy.resubmit_nzb_only && job.post_processing > 0 && job.nested_parent.is_none() {
                if let Some(outcome) = resubmit_indexes(context, &settings, job, &batches).await? {
                    return Ok(outcome);
                }
            }
            let mut used = BTreeMap::new();
            let mut suffixes = BTreeMap::new();
            for (position, batch) in batches.iter_mut().enumerate() {
                for (index, artifact) in batch.iter_mut().enumerate() {
                    let base = artifact.name.clone();
                    let canonical_base = base.to_lowercase();
                    loop {
                        if !output::safe_path(&artifact.name)
                            || root.len() + artifact.name.len() + 1 > MAX_KEY_BYTES
                        {
                            return Err(error("invalid or oversized output path"));
                        }
                        let canonical = artifact.name.to_lowercase();
                        if matches!(policy.collision, Collision::Replace)
                            || !used.contains_key(&canonical)
                        {
                            used.insert(canonical, (position, index));
                            break;
                        }
                        if matches!(policy.collision, Collision::Fail) {
                            return Err(error("output filenames collide"));
                        }
                        let attempt = suffixes.entry(canonical_base.clone()).or_insert(1);
                        *attempt += 1;
                        let (folder, leaf) = base.rsplit_once('/').unwrap_or(("", &base));
                        let (stem, ext) = output::stem_ext(leaf);
                        // Reserve the end of the stem for the suffix when its original name is long.
                        let suffix = format!(" ({attempt})");
                        let limit = 239usize.saturating_sub(ext.len() + suffix.len());
                        let stem = &stem[..stem.floor_char_boundary(limit)];
                        let leaf = if ext.is_empty() {
                            format!("{stem}{suffix}")
                        } else {
                            format!("{stem}{suffix}.{ext}")
                        };
                        artifact.name = if folder.is_empty() {
                            leaf
                        } else {
                            format!("{folder}/{leaf}")
                        };
                    }
                }
            }
            if used.is_empty() {
                return Err(error("no files remain after output filtering"));
            }

            if matches!(policy.collision, Collision::Replace) {
                for (position, batch) in batches.iter_mut().enumerate() {
                    let mut index = 0;
                    batch.retain(|artifact| {
                        let keep =
                            used.get(&artifact.name.to_lowercase()) == Some(&(position, index));
                        index += 1;
                        keep
                    });
                }
            }
            // A held queue leaves the inline manifest for the ordinary publication step.
            let mut saved = 0;
            if inline {
                match publish_standalone_r2(context, &settings, &root, &batches[0], true).await? {
                    Some(result) => return Ok(result),
                    None => saved = 1,
                }
            }
            let journal = context.journal();
            for (index, pending) in batches[saved..].chunks(MANIFEST_JOURNAL_BATCH).enumerate() {
                if context.cancel.is_cancelled() {
                    return Err(error("output preparation cancelled"));
                }
                let offset = saved + index * MANIFEST_JOURNAL_BATCH;
                let keys: Vec<_> = (offset..offset + pending.len())
                    .map(|position| manifest_key(&scope(context.id, position)))
                    .collect();
                // Cleanup can find every object in this batch even if a put fails partway.
                journal.track_objects(&keys).await.map_err(storage_error)?;
                for (key, batch) in keys.into_iter().zip(pending) {
                    if context.cancel.is_cancelled() {
                        return Err(error("output preparation cancelled"));
                    }
                    let body = serde_json::to_vec(batch)
                        .map_err(|_| error("could not record output manifest"))?;
                    if body.len() > MAX_MANIFEST {
                        return Err(error("oversized output manifest"));
                    }
                    context.store.0.put(key, body).execute().await?;
                }
            }
            context
                .db
                .sql(
                    "UPDATE jobs SET output_prefix = ?1 WHERE id = ?2 AND output_prefix IS NULL",
                    &[root.as_str().into(), context.id.into()],
                )?
                .run()
                .await?;
            Ok(Publication::Ready)
        })
        .await
    }
}

async fn publish_standalone_r2(
    context: &Phase<'_>,
    settings: &config::Settings,
    root: &str,
    artifacts: &[Artifact],
    save: bool,
) -> Result<Option<Publication>> {
    if root.starts_with(super::FAILED_PREFIX) {
        return Err(error("invalid publication path"));
    }
    #[derive(Deserialize)]
    struct Claim {
        output_prefix: Option<String>,
    }
    let destination =
        crate::history::seal_destination(context.env, context.id, &settings.destination)?;
    // A held post-processing queue returns a NULL root so preparation saves its
    // manifest and lets the ordinary publication step wait for the pause.
    let claim = context.db.sql(
        "WITH gate(open) AS (
             SELECT (SELECT post_processing_paused FROM queue_control WHERE id = 1) IS NOT 1
         )
         UPDATE jobs SET (phase, output_prefix, publication_destination) = (
             SELECT CASE WHEN open THEN 'Publishing' ELSE phase END,
                    CASE WHEN open THEN coalesce(output_prefix, ?2) ELSE output_prefix END,
                    CASE WHEN open THEN coalesce(publication_destination, ?3) ELSE publication_destination END
             FROM gate
         )
         WHERE id = ?1 AND running = 1 AND state <> 'cancelling'
         RETURNING CASE WHEN (SELECT open FROM gate) THEN output_prefix END AS output_prefix",
        &[context.id.into(), root.into(), destination.into()],
    )?;
    let staging_journal = context.journal();
    let staged = StagedScopes::load(
        &staging_journal,
        artifacts
            .iter()
            .map(|file| (file.scope.as_str(), file.key.as_str())),
    );
    // Save the resolved names before any object is published so a retry reuses them.
    let plan = scope(context.id, 0);
    let manifest = async {
        if save {
            context.write_manifest(&plan, artifacts).await
        } else {
            Ok(())
        }
    };
    let (claim, staged, manifest) =
        futures_util::future::join3(claim.first::<Claim>(None), staged, manifest).await;
    let Some(claim) = claim? else {
        return Ok(Some(Publication::Cancelled));
    };
    manifest?;
    let Some(root) = claim.output_prefix else {
        return Ok(None);
    };
    if root.starts_with(super::FAILED_PREFIX) {
        return Err(error("invalid publication path"));
    }
    let staging = staged.map_err(storage_error)?;
    let destination = R2Store(context.env.bucket("COMPLETED")?);
    let journal = FinalJournal {
        db: context.db,
        job_id: context.id,
    };
    // Two copies leave connections for cancellation polling. Collect every result so
    // an error in one copy cannot drop a sibling while it is committing its upload.
    let results = stream::iter(artifacts)
        .map(|file| async {
            let staged = context.open_from(&staging, file).await?;
            let key = format!("{root}/{}", file.name);
            destination
                .publish_ranges(&context.store, &staged, &key, &context.cancel, &journal)
                .await
                .map_err(storage_error)?;
            crate::meter::inputs_landed(file.landed_ms);
            crate::meter::output(file.bytes);
            Ok::<_, worker::Error>(())
        })
        .buffered(2)
        .collect::<Vec<_>>()
        .await;
    for result in results {
        result?;
    }
    Ok(Some(Publication::Published(format!(
        "{}/{root}",
        settings.completed_path.trim_end_matches('/')
    ))))
}

impl saved_names::Staged for Artifact {
    fn identity(&self) -> (&str, &str, u64) {
        (&self.scope, &self.key, self.bytes)
    }
}

async fn resubmit_indexes(
    context: &Phase<'_>,
    settings: &config::Settings,
    parent: &Job,
    batches: &[Vec<Artifact>],
) -> Result<Option<Publication>> {
    let files: Vec<_> = batches.iter().flatten().collect();
    if files.is_empty()
        || files.len() > api::MAX_UPLOAD_ENTRIES
        || files.iter().any(|file| {
            !file.complete
                || !(1..=MAX_INDEX as u64).contains(&file.bytes)
                || !output::stem_ext(&file.name).1.eq_ignore_ascii_case("nzb")
        })
        || files.iter().map(|file| file.bytes).sum::<u64>() > api::MAX_EXPANDED_BUNDLE as u64
    {
        return Ok(None);
    }
    let mut params = Params::new();
    params.insert("cat".into(), parent.category.clone());
    params.insert("priority".into(), parent.priority.to_string());
    params.insert("pp".into(), parent.post_processing.to_string());
    let mut children = Vec::with_capacity(files.len());
    let mut expanded = 0;
    let journal = context.journal();
    let mut scopes = BTreeMap::new();
    for (position, file) in files.iter().enumerate() {
        // Load each scope on first use so malformed indexes still fall back before
        // opening any later scope.
        let scope = match scopes.entry(file.scope.as_str()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(
                StagedScopes::load(
                    &journal,
                    files.iter().filter_map(|sibling| {
                        (sibling.scope == file.scope)
                            .then_some((sibling.scope.as_str(), sibling.key.as_str()))
                    }),
                )
                .await
                .map_err(storage_error)?,
            ),
        };
        let staged = context.open_from(scope, file).await?;
        const { assert!(MAX_INDEX <= nzb_storage::MAX_RANGE_BYTES) };
        let bytes = context
            .store
            .read_range(staged.key(), 0, file.bytes as usize)
            .await
            .map_err(storage_error)?;
        let mut digest = Sha256::new();
        digest.update(b"nested-nzb\0");
        digest.update(parent.id.as_bytes());
        digest.update(parent.attempt.to_le_bytes());
        digest.update((position as u32).to_le_bytes());
        digest.update(&bytes);
        let id = format!(
            "{ID_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(&digest.finalize()[..16])
        );
        let filename = file
            .name
            .rsplit('/')
            .next()
            .unwrap_or(&file.name)
            .to_owned();
        let Ok(child) = api::prepare_index(context.env, settings, &params, filename, bytes, id)
        else {
            return Ok(None);
        };
        expanded += child.xml.len();
        if expanded > api::MAX_EXPANDED_BUNDLE {
            return Ok(None);
        }
        children.push(child);
    }
    if !context.db.begin_publication(context.id).await? {
        return Ok(Some(Publication::Cancelled));
    }
    let expected = children.len() as u8;
    for job in children {
        if !coordinator::command(
            context.env,
            Command::StageNested {
                parent: parent.id.clone(),
                job,
            },
        )
        .await?
        {
            return Ok(Some(Publication::NestedRejected));
        }
    }
    Ok(Some(Publication::Resubmitted(expected)))
}

fn filter(policy: &Policy, batches: &mut [Vec<Artifact>]) -> Result<Option<Publication>> {
    if matches!(policy.unwanted_action, UnwantedAction::Allow) {
        return Ok(None);
    }
    for batch in batches {
        if batch.iter().any(|artifact| policy.unwanted(&artifact.name)) {
            match policy.unwanted_action {
                UnwantedAction::Skip => batch.retain(|artifact| !policy.unwanted(&artifact.name)),
                UnwantedAction::Fail => {
                    return Err(error("output contains an unwanted file extension"))
                }
                UnwantedAction::Pause => return Ok(Some(Publication::Hold(Hold::Extensions))),
                UnwantedAction::Abort => return Ok(Some(Publication::Abort)),
                UnwantedAction::Allow => unreachable!(),
            }
        }
    }
    Ok(None)
}

pub(crate) fn root_path(
    policy: &Policy,
    sort: Option<&Sort<'_>>,
    category_directory: &str,
    release: &str,
    id: &str,
) -> String {
    let folder = sort.map_or_else(|| release.to_owned(), Sort::folder);
    let folder = policy.folder_path(&folder);
    let limit = policy.max_folder_bytes.saturating_sub(id.len() + 1).max(1);
    let (parent, leaf) = folder.rsplit_once('/').unwrap_or(("", &folder));
    let leaf = &leaf[..leaf.floor_char_boundary(limit)];
    let parent = if parent.is_empty() {
        String::new()
    } else {
        format!("{parent}/")
    };
    format!("{category_directory}/{parent}{leaf}-{id}")
}

fn collapse(batch: &mut [Artifact], archive_wrapper: bool) {
    if archive_wrapper {
        strip_wrapper(batch);
    }
    strip_wrapper(batch);
}

fn strip_wrapper(batch: &mut [Artifact]) {
    let Some((first, _)) = batch.first().and_then(|file| file.name.split_once('/')) else {
        return;
    };
    if batch.iter().all(|file| {
        file.name
            .split_once('/')
            .is_some_and(|(folder, _)| folder == first)
    }) {
        let count = first.len() + 1;
        for file in batch {
            file.name.drain(..count);
        }
    }
}

async fn rename(
    context: &Phase<'_>,
    policy: &Policy,
    sort: Option<&Sort<'_>>,
    release: &str,
    batch: &mut [Artifact],
) -> Result<()> {
    batch.sort_by(|left, right| {
        (&left.name, &left.scope, &left.key).cmp(&(&right.name, &right.scope, &right.key))
    });
    let mut names = BTreeMap::new();
    let mut changes = Vec::new();
    {
        // Yield signatures in sorted order so part numbers and sidecars keep their names.
        let mut signatures = stream::iter(batch.iter().enumerate())
            .filter(|(_, artifact)| {
                futures_util::future::ready(!policy.rename_ignored(&artifact.name))
            })
            .map(|(index, artifact)| async move {
                let (stem, extension) = output::stem_ext(&artifact.name);
                let detected = if policy.deobfuscate && opaque(stem) {
                    media_signature(context, artifact).await?
                } else {
                    None
                };
                Ok::<_, worker::Error>((index, artifact.bytes, extension, detected))
            })
            .buffered(SIGNATURE_READS_IN_FLIGHT);
        while let Some(signature) = signatures.next().await {
            let (index, bytes, extension, detected) = signature?;
            let ext = detected.unwrap_or(extension);
            if let Some(name) = sort
                .and_then(|sort| sort.filename(bytes, ext))
                .or_else(|| detected.map(|_| release.to_owned()))
            {
                changes.push((index, name, ext.to_owned()));
            }
        }
    }
    let mut totals = BTreeMap::new();
    for (_, name, _) in &changes {
        *totals.entry(name.clone()).or_insert(0) += 1;
    }
    let mut counts = BTreeMap::new();
    let mut renamed = BTreeSet::new();
    for (index, mut name, extension) in changes {
        if totals[&name] > 1 {
            let part = counts.entry(name.clone()).or_insert(0);
            *part += 1;
            name.push_str(
                &sort.map_or_else(|| format!(" - Part {part}"), |sort| sort.part_label(*part)),
            );
        }
        renamed.insert(index);
        let artifact = &mut batch[index];
        let (folder, leaf) = artifact
            .name
            .rsplit_once('/')
            .unwrap_or(("", &artifact.name));
        let stem = output::stem_ext(leaf).0;
        let old = (folder.to_owned(), stem.to_owned());
        names
            .entry(old)
            .and_modify(|name| *name = None)
            .or_insert_with(|| Some(name.clone()));
        artifact.name = policy.file_path(folder, &name, &extension);
    }
    for (index, artifact) in batch.iter_mut().enumerate() {
        if renamed.contains(&index) {
            continue;
        }
        let (folder, leaf) = artifact
            .name
            .rsplit_once('/')
            .unwrap_or(("", &artifact.name));
        if policy.rename_ignored(leaf) {
            artifact.name = policy.relative_path(folder, leaf);
            continue;
        }
        let (stem, ext) = output::stem_ext(leaf);
        let companion = if output::is_sidecar(ext) {
            stem.match_indices('.')
                .map(|(end, _)| end)
                .chain(std::iter::once(stem.len()))
                .rev()
                .find_map(|end| {
                    names
                        .get(&(folder.to_owned(), stem[..end].to_owned()))
                        .and_then(|name| name.as_ref())
                        .map(|name| format!("{name}{}", &stem[end..]))
                })
        } else {
            None
        };
        artifact.name = policy.file_path(folder, companion.as_deref().unwrap_or(stem), ext);
    }
    Ok(())
}

async fn archive_names_are_static(
    context: &Phase<'_>,
    policy: &Policy,
    archive: &Archive,
) -> Result<bool> {
    Ok(static_paths(context, policy, archive).await?.is_some())
}

/// The number of paths in the archive's catalog when none of them depends on content.
async fn static_paths(
    context: &Phase<'_>,
    policy: &Policy,
    archive: &Archive,
) -> Result<Option<usize>> {
    let volumes = context.open_archive(archive).await?;
    let volumes = volumes.iter().collect::<Vec<_>>();
    let Ok(paths) = nzb_unpack::catalog_paths(&context.store, &volumes, &context.cancel).await
    else {
        return Ok(None);
    };
    Ok((!paths
        .iter()
        .any(|path| !policy.rename_ignored(path) && opaque(output::stem_ext(path).0)))
    .then_some(paths.len()))
}

pub(super) fn opaque(stem: &str) -> bool {
    stem.len() >= 24 && stem.bytes().all(|byte| byte.is_ascii_hexdigit())
}

async fn media_signature(context: &Phase<'_>, artifact: &Artifact) -> Result<Option<&'static str>> {
    if artifact.bytes < 12 {
        return Ok(None);
    }
    let input = context.open(artifact).await?;
    let head = context
        .store
        .read_range(input.key(), 0, 12)
        .await
        .map_err(storage_error)?;
    Ok(if head.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        Some("mkv")
    } else if head.get(4..8) == Some(b"ftyp") {
        Some("mp4")
    } else if head.starts_with(b"fLaC") {
        Some("flac")
    } else {
        None
    })
}
