use std::collections::BTreeMap;

use nzb_index::NzbDocument;
use worker::{Bucket, Env, Object, Result};

use crate::{api::valid_id, db::Db, error, pipeline::MAX_INDEX};

const INDEX_PREFIX: &str = "_indexes/";
const GRAB_INDEX_PREFIX: &str = "_indexes/grab/";
const ARTIFACT_PREFIX: &str = "_staging/";
const BENCHMARK_PREFIX: &str = "_benchmarks/";
const ORPHAN_AGE_MS: u64 = 24 * 60 * 60 * 1000;
const PAGE_SIZE: u32 = 128;

pub(crate) fn index_key(id: &str) -> String {
    format!("{INDEX_PREFIX}{id}.nzb")
}

pub(crate) async fn backup_duplicate(env: &Env, id: &str, xml: String) -> Result<()> {
    env.bucket("COMPLETED")?
        .put(format!("_duplicates/{id}.nzb"), xml.into_bytes())
        .execute()
        .await?;
    Ok(())
}

pub(crate) fn grab_index_key(id: &str, generation: u32, attempt: u32) -> String {
    format!("{GRAB_INDEX_PREFIX}{id}/{generation}-{attempt}.nzb")
}

pub(crate) fn replacement_index_key(id: &str, nonce: &str) -> String {
    format!("{GRAB_INDEX_PREFIX}{id}/replace-{nonce}.nzb")
}

pub(crate) async fn read_index(
    env: &Env,
    staging: &Bucket,
    id: &str,
    grab_index: Option<&str>,
) -> Result<Option<Object>> {
    if let Some(key) = grab_index {
        return staging.get(key).execute().await;
    }
    let key = index_key(id);
    match staging.get(&key).execute().await? {
        Some(object) => Ok(Some(object)),
        None => env.bucket("COMPLETED")?.get(key).execute().await,
    }
}

pub(crate) async fn load_index(
    env: &Env,
    staging: &Bucket,
    id: &str,
    key: Option<&str>,
) -> Result<Option<NzbDocument>> {
    let Some(object) = read_index(env, staging, id, key).await? else {
        return Ok(None);
    };
    if object.size() > MAX_INDEX as u64 {
        return Err(error("NZB exceeds size limit"));
    }
    let xml = object
        .body()
        .ok_or_else(|| error("missing index body"))?
        .text()
        .await?;
    NzbDocument::parse(&xml)
        .map(Some)
        .map_err(|_| error("invalid NZB index"))
}

pub(crate) async fn index_exists(env: &Env, id: &str) -> Result<bool> {
    let key = index_key(id);
    Ok(env.bucket("STAGING")?.head(&key).await?.is_some()
        || env.bucket("COMPLETED")?.head(key).await?.is_some())
}

/// The coordinator calls this after the writer stops and all journaled uploads are gone.
pub(crate) async fn finish(
    env: &Env,
    staging: &Bucket,
    id: &str,
    retain_index: bool,
    grab_index: Option<&str>,
) -> Result<()> {
    let archive = env.bucket("COMPLETED")?;
    let key = index_key(id);
    let staged = grab_index.unwrap_or(&key);
    if retain_index {
        // Keep the original in a reserved namespace in the permanent bucket.
        // Copy before deleting so an interrupted cleanup can be repeated safely.
        if let Some(index) = staging.get(staged).execute().await? {
            if index.size() > MAX_INDEX as u64 {
                return Err(error("Oversized NZB in staging"));
            }
            let body = index.body().ok_or_else(|| error("Missing NZB body"))?;
            archive.put(&key, body.bytes().await?).execute().await?;
        }
    } else {
        archive.delete(&key).await?;
    }
    staging.delete(staged).await?;

    // Reclaim objects even if their journal entry was lost. The separator prevents
    // one job's prefix from matching another job ID.
    let prefix = format!("{ARTIFACT_PREFIX}{id}-");
    loop {
        let page = staging
            .list()
            .prefix(&prefix)
            .limit(PAGE_SIZE)
            .execute()
            .await?;
        let keys: Vec<_> = page.objects().iter().map(Object::key).collect();
        if keys.is_empty() {
            return Ok(());
        }
        staging.delete_multiple(keys).await?;
    }
}

pub(crate) async fn sweep(env: &Env, scheduled_at: u64) -> Result<()> {
    let cutoff = scheduled_at.saturating_sub(ORPHAN_AGE_MS);
    let db = Db::new(env)?;
    let staging = env.bucket("STAGING")?;
    // Benchmark uploads never hold back the rest of the sweep.
    if crate::benchmarks::abort_interrupted(env, &db, cutoff)
        .await
        .is_err()
    {
        worker::console_warn!("Could not clean interrupted benchmark uploads");
    }
    for prefix in [ARTIFACT_PREFIX, INDEX_PREFIX, BENCHMARK_PREFIX] {
        let mut cursor = None;
        loop {
            let mut list = staging.list().prefix(prefix).limit(PAGE_SIZE);
            if let Some(cursor) = cursor {
                list = list.cursor(cursor);
            }
            let page = list.execute().await?;
            let mut protected_jobs = BTreeMap::new();
            let mut expired = Vec::new();
            for object in page.objects() {
                if object.uploaded().as_millis() >= cutoff {
                    continue;
                }
                let key = object.key();
                if let Some(id) = key
                    .strip_prefix(GRAB_INDEX_PREFIX)
                    .and_then(|tail| tail.split_once('/'))
                    .map(|(id, _)| id)
                {
                    let current = db
                        .sql(
                            "SELECT 1 AS retained FROM jobs WHERE id = ? AND grab_index_key = ?
                           AND (finished IS NULL OR cleanup = 1)",
                            &[id.into(), key.as_str().into()],
                        )?
                        .first::<u8>(Some("retained"))
                        .await?
                        .is_some();
                    if !current {
                        expired.push(key);
                    }
                    continue;
                }
                if let Some(id) = staging_owner(&key) {
                    let owned = match protected_jobs.get(id) {
                        Some(owned) => *owned,
                        None => {
                            // Failed jobs can be retried with the same ID. Their artifacts
                            // are removed under the coordinator's terminal cleanup fence.
                            let owned = db
                                .sql(
                                    "SELECT 1 AS owned FROM jobs WHERE id = ? AND
                                 (cleanup = 1 OR state NOT IN ('completed', 'deleted'))",
                                    &[id.into()],
                                )?
                                .first::<u8>(Some("owned"))
                                .await?
                                .is_some();
                            protected_jobs.insert(id.to_owned(), owned);
                            owned
                        }
                    };
                    if owned {
                        continue;
                    }
                }
                expired.push(key);
            }
            if !expired.is_empty() {
                staging.delete_multiple(expired).await?;
            }
            cursor = page.cursor();
            if cursor.is_none() {
                break;
            }
        }
    }
    Ok(())
}

pub(crate) fn staging_owner(key: &str) -> Option<&str> {
    let id = if let Some(grab) = key.strip_prefix(GRAB_INDEX_PREFIX) {
        grab.split_once('/')?.0
    } else if let Some(index) = key.strip_prefix(INDEX_PREFIX) {
        index.strip_suffix(".nzb")?
    } else {
        // Existing artifact scopes append a hyphen and a stage name to the job ID.
        let scope = key.strip_prefix(ARTIFACT_PREFIX)?.split_once('/')?.0;
        scope.rsplit_once('-')?.0
    };
    valid_id(id).then_some(id)
}
