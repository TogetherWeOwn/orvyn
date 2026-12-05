use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use nzb_index::NzbDocument;
use serde::Deserialize;
use worker::{Bucket, Conditional, Env, Object, ResponseBody, Result};

mod index_cache;
use index_cache::{CacheError, Fetched, IndexCache};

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
    read_index_unless(env, staging, id, grab_index, None).await
}

/// Reads the index, skipping the body when its etag still equals `known`.
async fn read_index_unless(
    env: &Env,
    staging: &Bucket,
    id: &str,
    grab_index: Option<&str>,
    known: Option<String>,
) -> Result<Option<Object>> {
    let only_if = known.map(|etag| Conditional {
        etag_does_not_match: Some(etag),
        ..Conditional::default()
    });
    if let Some(key) = grab_index {
        return get_unless(staging, key, &only_if).await;
    }
    let key = index_key(id);
    match get_unless(staging, &key, &only_if).await? {
        Some(object) => Ok(Some(object)),
        None => get_unless(&env.bucket("COMPLETED")?, &key, &only_if).await,
    }
}

async fn get_unless(
    bucket: &Bucket,
    key: &str,
    only_if: &Option<Conditional>,
) -> Result<Option<Object>> {
    let request = bucket.get(key);
    match only_if {
        Some(only_if) => request.only_if(only_if.clone()),
        None => request,
    }
    .execute()
    .await
}

thread_local! {
    static INDEXES: RefCell<IndexCache> = RefCell::default();
}

/// Loads the index with `order` applied, parsing it only when this isolate
/// has not already parsed the same R2 object.
pub(crate) async fn load_index_cached(
    env: &Env,
    staging: &Bucket,
    id: &str,
    grab_index: Option<&str>,
    order: Option<&[usize]>,
) -> Result<Option<Rc<NzbDocument>>> {
    let key = grab_index.map_or_else(|| index_key(id), str::to_owned);
    let mut known = INDEXES.with_borrow(|cache| cache.etag(&key, order));
    loop {
        let conditional = known.is_some();
        let Some(object) = read_index_unless(env, staging, id, grab_index, known.take()).await?
        else {
            INDEXES.with_borrow_mut(|cache| cache.forget(&key));
            return Ok(None);
        };
        let fetched = match object.body() {
            None => Fetched::Unchanged {
                etag: object.etag(),
            },
            Some(body) => {
                if object.size() > MAX_INDEX as u64 {
                    return Err(error("NZB exceeds size limit"));
                }
                Fetched::Fresh {
                    etag: object.etag(),
                    xml: body.text().await?,
                }
            }
        };
        match INDEXES.with_borrow_mut(|cache| cache.resolve(&key, order, fetched)) {
            // Another step in this isolate replaced the entry during the read;
            // the second, unconditional read always returns the body.
            Err(CacheError::MissingBody) if conditional => continue,
            result => {
                return result.map(Some).map_err(|err| {
                    error(match err {
                        CacheError::MissingBody => "missing index body",
                        CacheError::InvalidIndex => "invalid NZB index",
                        CacheError::InvalidOrder => "invalid NZB file order",
                    })
                });
            }
        }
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
            let ResponseBody::Stream(stream) = body.response_body()? else {
                return Err(error("Missing NZB stream"));
            };
            archive.put(&key, stream).execute().await?;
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
        // The writer has stopped, so a deleted final page leaves nothing to list.
        if !page.truncated() {
            return Ok(());
        }
    }
}

pub(crate) async fn sweep(env: &Env, db: &Db, scheduled_at: u64) -> Result<()> {
    let cutoff = scheduled_at.saturating_sub(ORPHAN_AGE_MS);
    let staging = env.bucket("STAGING")?;
    // Benchmark uploads never hold back the rest of the sweep.
    let benchmark_cleanup = crate::benchmarks::abort_interrupted(env, db, cutoff).await;
    // A bucket can have unfinished multipart uploads even when no objects
    // are listed. Always check their journal before skipping the prefix scans.
    if staging
        .list()
        .limit(1)
        .execute()
        .await
        .is_ok_and(|page| !page.truncated() && page.objects().is_empty())
    {
        return benchmark_cleanup;
    }
    for prefix in [ARTIFACT_PREFIX, INDEX_PREFIX, BENCHMARK_PREFIX] {
        let mut cursor = None;
        loop {
            let mut list = staging.list().prefix(prefix).limit(PAGE_SIZE);
            if let Some(cursor) = cursor {
                list = list.cursor(cursor);
            }
            let page = list.execute().await?;
            let mut expired: Vec<_> = page
                .objects()
                .iter()
                .filter(|object| object.uploaded().as_millis() < cutoff)
                .map(Object::key)
                .collect();
            let ids = expired
                .iter()
                .filter_map(|key| grab_index_owner(key).or_else(|| staging_owner(key)))
                .collect();
            let jobs = sweep_owners(db, ids).await?;
            expired.retain(|key| {
                if let Some(id) = grab_index_owner(key) {
                    return jobs.get(id).and_then(|job| job.grab_index.as_deref())
                        != Some(key.as_str());
                }
                !staging_owner(key)
                    .and_then(|id| jobs.get(id))
                    .is_some_and(|job| job.keep_artifacts == 1)
            });
            if !expired.is_empty() {
                staging.delete_multiple(expired).await?;
            }
            cursor = page.cursor();
            if cursor.is_none() {
                break;
            }
        }
    }
    benchmark_cleanup
}

#[derive(Deserialize)]
struct SweepOwner {
    id: String,
    keep_artifacts: u8,
    grab_index: Option<String>,
}

async fn sweep_owners(db: &Db, ids: BTreeSet<&str>) -> Result<BTreeMap<String, SweepOwner>> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    // Failed jobs can retry with the same ID. Their artifacts are removed under
    // the coordinator's terminal cleanup fence. Grab indexes use their own rule.
    // The JSON parameter lets a full page fit in one D1 statement.
    let result = db
        .sql(
            "SELECT id,
                    CASE WHEN cleanup = 1 OR state NOT IN ('completed', 'deleted')
                         THEN 1 ELSE 0 END AS keep_artifacts,
                    CASE WHEN finished IS NULL OR cleanup = 1 THEN grab_index_key END AS grab_index
             FROM jobs WHERE id IN (SELECT value FROM json_each(?1))",
            &[serde_json::to_string(&ids)?.into()],
        )?
        .all()
        .await?;
    if !result.success() {
        return Err(error("Staging ownership lookup failed"));
    }
    Ok(result
        .results::<SweepOwner>()?
        .into_iter()
        .map(|owner| (owner.id.clone(), owner))
        .collect())
}

fn grab_index_owner(key: &str) -> Option<&str> {
    Some(key.strip_prefix(GRAB_INDEX_PREFIX)?.split_once('/')?.0)
}

pub(crate) fn staging_owner(key: &str) -> Option<&str> {
    let id = if key.starts_with(GRAB_INDEX_PREFIX) {
        grab_index_owner(key)?
    } else if let Some(index) = key.strip_prefix(INDEX_PREFIX) {
        index.strip_suffix(".nzb")?
    } else {
        // Existing artifact scopes append a hyphen and a stage name to the job ID.
        let scope = key.strip_prefix(ARTIFACT_PREFIX)?.split_once('/')?.0;
        scope.rsplit_once('-')?.0
    };
    valid_id(id).then_some(id)
}
