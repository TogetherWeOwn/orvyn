use std::{
    collections::{BTreeMap, BTreeSet},
    ops::AsyncFnOnce,
    pin::pin,
    time::Duration,
};

use futures_util::future::{select, Either};
use nzb_index::NzbDocument;
use nzb_par2::{workers::ServiceExecutor, RecoverySet};
use nzb_storage::{
    cleanup_job,
    s3::S3Store,
    workers::{R2Store, WorkerDestination, WorkerHttp},
    CancellationToken, CleanupJournal, Destination, MultipartStore, Part, StagedArtifact,
    StagingJob,
};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;
use worker::{Delay, Env, Result};

use crate::{
    config,
    db::{Db, Journal},
    download, error,
    runtime::{step, WorkflowStep},
};

pub const MAX_INDEX: usize = 2 * 1024 * 1024;
pub const MAX_FILES: usize = 512;
const MAX_MANIFEST: usize = 8 * 1024 * 1024;

const MAX_DOWNLOAD_STEPS: usize = 22_000;

fn download_key(scope: &str) -> String {
    format!("_staging/{scope}/file")
}

#[derive(Serialize, Deserialize)]
struct PartReceipt {
    cursor: download::Cursor,
    etag: Option<String>,
    done: bool,
}

pub fn index_key(id: &str) -> String {
    format!("_indexes/{id}.nzb")
}

#[derive(Clone, Serialize, Deserialize)]
struct Artifact {
    scope: String,
    key: String,
    name: String,
    bytes: u64,
    complete: bool,
}

#[derive(Serialize, Deserialize)]
pub struct Outcome {
    pub output: Option<String>,
}

#[derive(Clone)]
struct Pipeline {
    env: Env,
    id: String,
}

pub struct Phase<'a> {
    pub db: &'a Db,
    pub id: &'a str,
    pub cancel: CancellationToken,
    store: R2Store,
}

impl Phase<'_> {
    fn journal(&self) -> Journal<'_> {
        Journal {
            db: self.db,
            job_id: self.id,
        }
    }

    async fn fresh<'a>(
        &'a self,
        journal: &'a Journal<'_>,
        scope: &str,
    ) -> Result<StagingJob<'a, R2Store, Journal<'a>>> {
        cleanup_job(&self.store, journal, scope)
            .await
            .map_err(storage_error)?;
        StagingJob::resume(&self.store, journal, scope, &self.cancel)
            .await
            .map_err(storage_error)
    }

    async fn open(&self, artifact: &Artifact) -> Result<StagedArtifact> {
        let journal = self.journal();
        let job = StagingJob::resume(&self.store, &journal, &artifact.scope, &self.cancel)
            .await
            .map_err(storage_error)?;
        job.artifact(&artifact.key, artifact.bytes)
            .map_err(storage_error)
    }

    async fn index(&self) -> Result<NzbDocument> {
        let object = self
            .store
            .0
            .get(index_key(self.id))
            .execute()
            .await?
            .ok_or_else(|| error("missing NZB index"))?;
        if object.size() > MAX_INDEX as u64 {
            return Err(error("NZB exceeds size limit"));
        }
        let xml = object
            .body()
            .ok_or_else(|| error("missing index body"))?
            .text()
            .await?;
        NzbDocument::parse(&xml).map_err(|_| error("invalid NZB index"))
    }
}

impl Pipeline {
    async fn phase<T>(
        &self,
        name: &str,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let db = Db::new(&self.env)?;
        let active = db
            .job(&self.id)
            .await?
            .ok_or_else(|| error("job unavailable"))?;
        if active.state == "cancelling" {
            return Ok(None);
        }
        if active.running == 0 {
            return Err(error("waiting for the job to regain the queue slot"));
        }
        db.progress(&self.id, name, active.done_bytes).await?;
        let context = Phase {
            db: &db,
            id: &self.id,
            cancel: CancellationToken::new(),
            store: R2Store(self.env.bucket("STAGING")?),
        };
        let watch = async {
            loop {
                Delay::from(Duration::from_secs(5)).await;
                if let Ok(Some(job)) = db.job(&self.id).await {
                    if job.state == "cancelling" {
                        context.cancel.cancel();
                        break;
                    }
                }
            }
        };
        let (result, cancelled) = match select(pin!(action(&context)), pin!(watch)).await {
            Either::Left((result, _)) => (result, context.cancel.is_cancelled()),
            Either::Right(((), action)) => (action.await, true),
        };
        if cancelled {
            Ok(None)
        } else {
            result.map(Some)
        }
    }

    async fn ingest(&self) -> Result<Option<Vec<u64>>> {
        self.phase("Reading NZB", async |context| {
            let index = context.index().await?;
            if index.files().len() > MAX_FILES {
                return Err(error("NZB contains too many files"));
            }
            Ok(index
                .files()
                .iter()
                .map(nzb_index::NzbFile::total_bytes)
                .collect())
        })
        .await
    }

    async fn start_file(&self, scope: &str) -> Result<Option<String>> {
        self.phase("Downloading", async |context| {
            let key = download_key(scope);
            let journal = context.journal();
            let tracked = context.db.sql(
                "SELECT upload_id FROM staging_uploads WHERE job_id = ? AND object_key = ? AND upload_id IS NOT NULL",
                &[self.id.as_str().into(), key.as_str().into()],
            )?.first::<String>(Some("upload_id")).await?;
            if let Some(upload) = tracked {
                return Ok(upload);
            }
            journal.track(&key, None).await.map_err(storage_error)?;
            let upload = context.store.begin(&key).await.map_err(storage_error)?;
            journal
                .track(&key, Some(&upload))
                .await
                .map_err(storage_error)?;
            Ok(upload)
        })
        .await
    }

    async fn download_part(
        &self,
        number: usize,
        part: u16,
        scope: &str,
        upload: &str,
        prior: u64,
        cursor: download::Cursor,
    ) -> Result<Option<PartReceipt>> {
        self.phase("Downloading", async |context| {
            let index = context.index().await?;
            let file = index
                .files()
                .get(number)
                .ok_or_else(|| error("missing indexed file"))?;
            let settings = config::snapshot(&self.env, context.db, &self.id).await?;
            let data =
                download::next_part(&self.env, context, file, &settings.servers, cursor).await?;
            let etag = if data.body.is_empty() {
                None
            } else if context.cancel.is_cancelled() {
                return Err(storage_error(nzb_storage::StorageError::Cancelled));
            } else {
                Some(
                    context
                        .store
                        .upload_part(&download_key(scope), upload, part, &data.body)
                        .await
                        .map_err(storage_error)?,
                )
            };
            context
                .db
                .progress(&self.id, "Downloading", prior + data.cursor.received)
                .await?;
            Ok(PartReceipt {
                cursor: data.cursor,
                etag,
                done: data.done,
            })
        })
        .await
    }

    async fn commit_file(
        &self,
        number: usize,
        scope: String,
        upload: &str,
        progress: u64,
        cursor: download::Cursor,
        parts: &[Part],
    ) -> Result<Option<Artifact>> {
        self.phase("Downloading", async |context| {
            let key = download_key(&scope);
            let existing = context.store.0.head(&key).await?;
            if let Some(object) = existing {
                if object.size() != cursor.offset {
                    return Err(error("staged file size does not match its checkpoint"));
                }
            } else if parts.is_empty() {
                context
                    .store
                    .abort(&key, upload)
                    .await
                    .map_err(storage_error)?;
                context.store.put_empty(&key).await.map_err(storage_error)?;
            } else {
                context
                    .store
                    .complete(&key, upload, parts)
                    .await
                    .map_err(storage_error)?;
            }
            let journal = context.journal();
            journal.track(&key, None).await.map_err(storage_error)?;
            context
                .db
                .progress(&self.id, "Downloading", progress)
                .await?;

            let complete = cursor.meta.is_some() && !cursor.partial;
            let name = if let Some(meta) = cursor.meta {
                meta.name
            } else {
                let index = context.index().await?;
                index
                    .files()
                    .get(number)
                    .and_then(|file| file.subject.split('"').nth(1))
                    .filter(|name| safe_name(name))
                    .unwrap_or_default()
                    .to_owned()
            };
            Ok(Artifact {
                scope,
                key: "file".into(),
                name,
                bytes: cursor.offset,
                complete,
            })
        })
        .await
    }

    async fn verify(&self, downloads: Vec<Artifact>) -> Result<Option<Vec<Artifact>>> {
        self.phase("Verifying and repairing", async |context| {
            let mut files = BTreeMap::new();
            let mut parity = BTreeMap::<String, Vec<StagedArtifact>>::new();
            let mut unknown = 0usize;
            for artifact in downloads {
                if artifact.name.is_empty() {
                    unknown += 1;
                    continue;
                }
                if let Some(base) = parity_name(&artifact.name) {
                    if artifact.bytes != 0 {
                        parity
                            .entry(base)
                            .or_default()
                            .push(context.open(&artifact).await?);
                    }
                } else if files.insert(artifact.name.clone(), artifact).is_some() {
                    return Err(error("duplicate downloaded filename"));
                }
            }
            let scope = format!("{}-repair", self.id);
            let journal = context.journal();
            let mut job = context.fresh(&journal, &scope).await?;
            let mut group = 0;
            for volumes in parity.values() {
                let volumes = volumes.iter().collect::<Vec<_>>();
                let set = match RecoverySet::read(&context.store, &volumes, &context.cancel).await {
                    Ok(set) => set,
                    Err(nzb_par2::Error::MissingIndex(_)) => continue,
                    Err(err) => return Err(error(err.to_string())),
                };
                let mut inputs = BTreeMap::new();
                for file in set.files() {
                    if let Ok(name) = std::str::from_utf8(&file.name) {
                        if let Some(artifact) = files.get(name) {
                            inputs.insert(file.name.as_slice(), context.open(artifact).await?);
                        }
                    }
                }
                let executor = ServiceExecutor(self.env.service("PAR2")?);
                let verified = set
                    .verify_parallel(&executor, |name| inputs.get(name), &context.cancel)
                    .await
                    .map_err(|e| error(e.to_string()))?;
                let mut missing = Vec::new();
                for (position, file) in verified.files().iter().enumerate() {
                    if file.complete {
                        if let Ok(name) = std::str::from_utf8(&set.files()[position].name) {
                            if let Some(artifact) = files.get_mut(name) {
                                artifact.complete = true;
                            }
                        }
                    } else {
                        if position >= set.recoverable_files() {
                            return Err(error("PAR2 found damage outside its recoverable files"));
                        }
                        missing.push((position, format!("group-{group}/file-{position}")));
                    }
                }
                if !missing.is_empty() {
                    let plan = verified.repair_plan().map_err(|e| error(e.to_string()))?;
                    let repaired = plan
                        .stage_files(
                            &executor,
                            &context.store,
                            &mut job,
                            &missing,
                            &context.cancel,
                        )
                        .await
                        .map_err(|e| error(e.to_string()))?;
                    for ((position, key), result) in missing.into_iter().zip(repaired) {
                        let name = std::str::from_utf8(&set.files()[position].name)
                            .ok()
                            .filter(|name| safe_name(name))
                            .ok_or_else(|| error("invalid PAR2 filename"))?
                            .to_owned();
                        if !files.contains_key(&name) {
                            unknown = unknown.saturating_sub(1);
                        }
                        files.insert(
                            name.clone(),
                            Artifact {
                                scope: scope.clone(),
                                key,
                                name,
                                bytes: result.bytes(),
                                complete: true,
                            },
                        );
                    }
                }
                group += 1;
            }

            if unknown != 0
                || files.is_empty()
                || files.len() > MAX_FILES
                || files.values().any(|part| !part.complete)
            {
                return Err(error(
                    "download has missing or damaged files without usable recovery data",
                ));
            }
            Ok(files.into_values().collect())
        })
        .await
    }

    async fn unpack(&self, number: usize, archive: Archive) -> Result<Option<bool>> {
        self.phase("Extracting archives", async |context| {
            let scope = format!("{}-unpack{number}", self.id);
            let journal = context.journal();
            let mut job = context.fresh(&journal, &scope).await?;
            let mut volumes = Vec::new();
            for volume in &archive.volumes {
                volumes.push(context.open(volume).await?);
            }
            let index = context.index().await?;
            let password = index
                .metadata
                .iter()
                .find(|entry| entry.kind.eq_ignore_ascii_case("password"))
                .map(|entry| entry.value.clone());
            let entries = nzb_unpack::stage_archive(
                &context.store,
                &mut job,
                &volumes.iter().collect::<Vec<_>>(),
                &archive.prefix,
                |_| password,
                &context.cancel,
            )
            .await
            .map_err(|e| error(e.to_string()))?;
            let artifacts: Vec<_> = entries
                .into_iter()
                .map(|(name, artifact)| Artifact {
                    scope: scope.clone(),
                    key: format!("unpacked/{name}"),
                    name,
                    bytes: artifact.bytes(),
                    complete: true,
                })
                .collect();
            let manifest = serde_json::to_vec(&artifacts)
                .map_err(|_| error("could not record archive output"))?;
            if manifest.len() > MAX_MANIFEST || artifacts.is_empty() {
                return Err(error("empty or oversized archive output manifest"));
            }
            // A manifest is bounded metadata. File payloads always use staging multipart writes.
            let key = manifest_key(&scope);
            journal.track(&key, None).await.map_err(storage_error)?;
            context.store.0.put(key, manifest).execute().await?;
            Ok(true)
        })
        .await
    }

    async fn output(&self, scope: Option<usize>, singles: Vec<Artifact>) -> Result<Option<String>> {
        self.phase("Publishing", async |context| {
            let job = context
                .db
                .job(&self.id)
                .await?
                .ok_or_else(|| error("missing job"))?;
            let settings = config::snapshot(&self.env, context.db, &self.id).await?;
            let root = format!("{}/{}-{}", job.category, job.name, self.id);
            let (r2, s3);
            let destination: WorkerDestination<'_> = match &settings.destination {
                config::Destination::R2 => {
                    r2 = R2Store(self.env.bucket("COMPLETED")?);
                    Destination::R2(&r2)
                }
                config::Destination::S3 { external } => {
                    s3 = S3Store::new(external.config().map_err(storage_error)?, WorkerHttp);
                    Destination::ExternalS3(&s3)
                }
            };
            let artifacts = if let Some(number) = scope {
                let key = manifest_key(&format!("{}-unpack{number}", self.id));
                let manifest = context
                    .store
                    .0
                    .get(key)
                    .execute()
                    .await?
                    .ok_or_else(|| error("missing archive manifest"))?;
                if manifest.size() > MAX_MANIFEST as u64 {
                    return Err(error("oversized archive manifest"));
                }
                let body = manifest
                    .body()
                    .ok_or_else(|| error("missing archive manifest body"))?
                    .bytes()
                    .await?;
                serde_json::from_slice(&body).map_err(|_| error("invalid archive manifest"))?
            } else {
                singles
            };
            let journal = context.journal();
            let mut current_scope = String::new();
            let mut stage = None;
            for artifact in artifacts {
                if current_scope != artifact.scope {
                    stage = Some(
                        StagingJob::resume(
                            &context.store,
                            &journal,
                            &artifact.scope,
                            &context.cancel,
                        )
                        .await
                        .map_err(storage_error)?,
                    );
                    current_scope = artifact.scope.clone();
                }
                let stage = stage.as_ref().expect("output scope has been loaded");
                let staged = stage
                    .artifact(&artifact.key, artifact.bytes)
                    .map_err(storage_error)?;
                let key = format!("{root}/{}", artifact.name);
                context
                    .db
                    .sql(
                        "INSERT OR IGNORE INTO final_objects VALUES (?, ?)",
                        &[self.id.as_str().into(), key.as_str().into()],
                    )?
                    .run()
                    .await?;
                stage
                    .publish(&staged, &key, &destination)
                    .await
                    .map_err(storage_error)?;
            }
            Ok(format!(
                "{}/{root}",
                settings.completed_path.trim_end_matches('/')
            ))
        })
        .await
    }
}

// worker-build exports Rust classes through its JavaScript adapter.
#[wasm_bindgen]
#[derive(Default)]
pub struct PipelineRunner;

#[wasm_bindgen]
impl PipelineRunner {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self
    }

    pub async fn run(
        &self,
        id: String,
        env: Env,
        workflow: WorkflowStep,
    ) -> std::result::Result<JsValue, JsValue> {
        let outcome = run(Pipeline { env, id }, &workflow).await?;
        Ok(serde_wasm_bindgen::to_value(&outcome)?)
    }
}

async fn run(pipeline: Pipeline, workflow: &WorkflowStep) -> Result<Outcome> {
    let cancelled = Outcome { output: None };
    let Some(sizes) = step(workflow, "read NZB", {
        let pipeline = pipeline.clone();
        move || {
            let pipeline = pipeline.clone();
            async move { pipeline.ingest().await }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };
    let mut downloads = Vec::with_capacity(sizes.len());
    let mut offset = 0;
    let mut steps = 0;
    for (index, bytes) in sizes.into_iter().enumerate() {
        let scope = format!("{}-d{index}", pipeline.id);
        let Some(upload) = step(workflow, &format!("open file {index}"), {
            let (pipeline, scope) = (pipeline.clone(), scope.clone());
            move || {
                let (pipeline, scope) = (pipeline.clone(), scope.clone());
                async move { pipeline.start_file(&scope).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        let mut cursor = download::Cursor::default();
        let mut parts = Vec::new();
        for part in 1..=10_000u16 {
            steps += 1;
            if steps > MAX_DOWNLOAD_STEPS {
                return Err(error("NZB exceeds the workflow multipart step budget"));
            }
            let Some(receipt) = step(workflow, &format!("download file {index} part {part}"), {
                let (pipeline, scope, upload, cursor) = (
                    pipeline.clone(),
                    scope.clone(),
                    upload.clone(),
                    cursor.clone(),
                );
                move || {
                    let (pipeline, scope, upload, cursor) = (
                        pipeline.clone(),
                        scope.clone(),
                        upload.clone(),
                        cursor.clone(),
                    );
                    async move {
                        pipeline
                            .download_part(index, part, &scope, &upload, offset, cursor)
                            .await
                    }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            cursor = receipt.cursor;
            if let Some(etag) = receipt.etag {
                parts.push(Part { number: part, etag });
            }
            if receipt.done {
                break;
            }
            if part == 10_000 {
                return Err(error("file exceeds the R2 multipart part limit"));
            }
        }
        offset += bytes;
        let Some(artifact) = step(workflow, &format!("commit file {index}"), {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, scope, upload, cursor, parts) = (
                    pipeline.clone(),
                    scope.clone(),
                    upload.clone(),
                    cursor.clone(),
                    parts.clone(),
                );
                async move {
                    pipeline
                        .commit_file(index, scope, &upload, offset, cursor, &parts)
                        .await
                }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        downloads.push(artifact);
    }

    let Some(files) = step(workflow, "PAR2 verification and repair", {
        let pipeline = pipeline.clone();
        move || {
            let (pipeline, downloads) = (pipeline.clone(), downloads.clone());
            async move { pipeline.verify(downloads).await }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };

    let (archives, singles) = group_archives(files);
    let count = archives.len();
    for (position, archive) in archives.into_iter().enumerate() {
        let Some(true) = step(workflow, &format!("extract archive {position}"), {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, archive) = (pipeline.clone(), archive.clone());
                async move { pipeline.unpack(position, archive).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
    }
    let Some(mut output) = step(workflow, "publish standalone files", {
        let pipeline = pipeline.clone();
        move || {
            let (pipeline, singles) = (pipeline.clone(), singles.clone());
            async move { pipeline.output(None, singles).await }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };
    for position in 0..count {
        let Some(path) = step(workflow, &format!("publish archive {position}"), {
            let pipeline = pipeline.clone();
            move || {
                let pipeline = pipeline.clone();
                async move { pipeline.output(Some(position), Vec::new()).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        output = path;
    }
    Ok(Outcome {
        output: Some(output),
    })
}

fn storage_error(err: nzb_storage::StorageError) -> worker::Error {
    error(err.to_string())
}

fn manifest_key(scope: &str) -> String {
    format!("_staging/{scope}/manifest.json")
}

fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 240
        && !name.contains(['/', '\\', ':'])
        && !name.chars().any(char::is_control)
        && !matches!(name, "." | "..")
}

fn parity_name(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    if let Some((base, suffix)) = stem.rsplit_once(".vol") {
        if suffix.split_once('+').is_some_and(|(start, count)| {
            start.parse::<u32>().is_ok() && count.parse::<u32>().is_ok()
        }) {
            return Some(base.to_owned());
        }
    }
    Some(stem.to_owned())
}

#[derive(Clone)]
struct Archive {
    prefix: String,
    volumes: Vec<Artifact>,
}

fn group_archives(files: Vec<Artifact>) -> (Vec<Archive>, Vec<Artifact>) {
    let mut groups = BTreeMap::<(String, &str), Vec<(u32, Artifact)>>::new();
    let mut singles = Vec::new();
    for file in files {
        let lower = file.name.to_ascii_lowercase();
        let Some((base, format, number)) = archive_volume(&lower) else {
            singles.push(file);
            continue;
        };
        groups
            .entry((base.into(), format))
            .or_default()
            .push((number, file));
    }
    let mut prefixes = BTreeSet::new();
    let mut archives = Vec::new();
    for ((base, format), mut volumes) in groups {
        volumes.sort_by_key(|entry| entry.0);
        let mut prefix = base;
        if prefix.is_empty()
            || prefix == "."
            || prefix == ".."
            || !prefixes.insert(prefix.clone())
            || singles
                .iter()
                .any(|file| file.name.eq_ignore_ascii_case(&prefix))
        {
            let index = archives.len();
            prefix = format!("archive-{index}-{format}");
            while !prefixes.insert(prefix.clone())
                || singles
                    .iter()
                    .any(|file| file.name.eq_ignore_ascii_case(&prefix))
            {
                prefix.push('_');
            }
        }
        archives.push(Archive {
            prefix,
            volumes: volumes.into_iter().map(|entry| entry.1).collect(),
        });
    }
    (archives, singles)
}

fn archive_volume(name: &str) -> Option<(&str, &'static str, u32)> {
    let (base, extension) = name.rsplit_once('.')?;
    match extension {
        "rar" => {
            if let Some((stem, part)) = base.rsplit_once(".part") {
                if let Ok(number) = part.parse() {
                    return Some((stem, "rar", number));
                }
            }
            Some((base, "rar", 0))
        }
        "7z" => Some((base, "7z", 0)),
        "zip" => Some((base, "zip", u32::MAX)),
        other if other.len() == 3 => {
            let (prefix, tail) = other.split_at_checked(1)?;
            match prefix {
                "r" => Some((base, "rar", tail.parse::<u32>().ok()? + 1)),
                "z" => Some((base, "zip", tail.parse().ok()?)),
                _ => {
                    let number = other.parse().ok()?;
                    if let Some(stem) = base.strip_suffix(".7z") {
                        Some((stem, "7z", number))
                    } else {
                        base.strip_suffix(".zip").map(|stem| (stem, "zip", number))
                    }
                }
            }
        }
        _ => None,
    }
}
