use std::collections::BTreeSet;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use worker::{Bucket, Env, Method, Object, Response, Result};

use crate::{
    api::{arg, failure, first_arg, prepare_index, valid_id, Params},
    config,
    coordinator::{self, Command, QueueCoordinator, ID_PREFIX},
    db::Db,
    pipeline::MAX_INDEX,
    staging::{index_key, staging_owner},
};

const MAX_SELECTION: usize = 8;
const PAGE_SIZE: u32 = 48;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Recover,
    Delete,
}

pub async fn list(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let prefix = match arg(params, "kind") {
        "" | "index" => "_indexes/",
        "artifact" => "_staging/",
        _ => return failure("Choose index or artifact", 400),
    };
    let staging = env.bucket("STAGING")?;
    let mut list = staging.list().prefix(prefix).limit(PAGE_SIZE);
    let cursor = arg(params, "cursor");
    if !cursor.is_empty() {
        if cursor.len() > 2048 {
            return failure("Invalid staging cursor", 400);
        }
        list = list.cursor(cursor);
    }
    let page = list.execute().await?;
    let candidates: Vec<_> = page
        .objects()
        .into_iter()
        .filter_map(|object| {
            let key = object.key();
            let id = staging_owner(&key)?.to_owned();
            Some((id, key, object.size()))
        })
        .collect();
    #[derive(Deserialize)]
    struct Owner {
        id: String,
    }
    let ids = serde_json::to_string(&candidates.iter().map(|(id, _, _)| id).collect::<Vec<_>>())?;
    let owned: BTreeSet<_> = db
        .sql(
            "SELECT id FROM jobs WHERE id IN (SELECT value FROM json_each(?))",
            &[ids.into()],
        )?
        .all()
        .await?
        .results::<Owner>()?
        .into_iter()
        .map(|owner| owner.id)
        .collect();
    let mut orphans = Vec::new();
    for (id, key, bytes) in candidates {
        if !owned.contains(&id) {
            orphans.push(json!({
                "id": id, "key": key, "bytes": bytes,
                "recoverable": key == index_key(&id) && bytes <= MAX_INDEX as u64,
            }));
        }
    }
    Response::from_json(&json!({"orphans": orphans, "cursor": page.cursor()}))
}

pub async fn change(env: &Env, method: Method, action: &str, params: &Params) -> Result<Response> {
    if method != Method::Post {
        return failure("Use POST to change staging artifacts", 405);
    }
    let (operation, multiple) = match action {
        "add_orphan" => (Operation::Recover, false),
        "add_all_orphan" => (Operation::Recover, true),
        "delete_orphan" => (Operation::Delete, false),
        "delete_all_orphan" => (Operation::Delete, true),
        _ => return failure("Unsupported API mode", 400),
    };
    let ids = first_arg(params, &["value", "nzo_ids", "nzo_id"]);
    let mut ids: Vec<_> = ids.split(',').map(str::trim).map(str::to_owned).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() > if multiple { MAX_SELECTION } else { 1 } || ids.iter().any(|id| !valid_id(id)) {
        return failure("Provide the confirmed orphan job IDs", 400);
    }
    let results: Vec<Change> =
        coordinator::command_result(env, Command::ReconcileOrphans { operation, ids }).await?;
    Response::from_json(&json!({"status": true, "results": results}))
}

#[derive(Deserialize, Serialize)]
pub struct Change {
    id: String,
    state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
}

pub async fn apply(
    queue: &QueueCoordinator,
    env: &Env,
    db: &Db,
    operation: Operation,
    ids: Vec<String>,
) -> Result<Response> {
    let staging = env.bucket("STAGING")?;
    let settings = config::current(env, db).await?;
    let mut results = Vec::new();
    for id in ids {
        let change = if !valid_id(&id) || db.job(&id).await?.is_some() {
            ("owned", None)
        } else {
            match operation {
                Operation::Delete => (delete(&staging, &id).await?, None),
                Operation::Recover => recover(queue, env, db, &settings, &staging, &id).await?,
            }
        };
        results.push(Change {
            id,
            state: change.0.into(),
            job_id: change.1,
        });
    }
    Response::from_json(&results)
}

async fn delete(staging: &Bucket, id: &str) -> Result<&'static str> {
    let index = index_key(id);
    // Let all three reads settle before releasing the mutation lock on error.
    let (head, artifacts, grabs) = futures_util::join!(
        staging.head(&index),
        staging
            .list()
            .prefix(format!("_staging/{id}-"))
            .limit(PAGE_SIZE)
            .execute(),
        staging
            .list()
            .prefix(format!("_indexes/grab/{id}/"))
            .limit(PAGE_SIZE)
            .execute(),
    );
    let mut keys = Vec::new();
    if head?.is_some() {
        keys.push(index);
    }
    let mut more = false;
    for page in [artifacts?, grabs?] {
        more |= page.truncated();
        keys.extend(page.objects().iter().map(Object::key));
    }
    if keys.is_empty() {
        return Ok("missing");
    }
    staging.delete_multiple(keys).await?;
    Ok(if more { "more" } else { "deleted" })
}

async fn recover(
    queue: &QueueCoordinator,
    env: &Env,
    db: &Db,
    settings: &config::Settings,
    staging: &Bucket,
    id: &str,
) -> Result<(&'static str, Option<String>)> {
    let Some(index) = staging.get(index_key(id)).execute().await? else {
        return Ok(("missing_index", None));
    };
    if index.size() > MAX_INDEX as u64 {
        return Ok(("invalid_index", None));
    }
    let Some(body) = index.body() else {
        return Ok(("missing_index", None));
    };
    let bytes = body.bytes().await?;
    // A recovered job uses a new staging namespace. The original remains eligible
    // for the age-based sweep even if its objects are being removed concurrently.
    let mut digest = Sha256::new();
    digest.update(b"recovered-index\0");
    digest.update(id.as_bytes());
    digest.update(&bytes);
    let job_id = format!(
        "{ID_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(&digest.finalize()[..16])
    );
    if db
        .job(&job_id)
        .await?
        .is_some_and(|job| job.phase != "Intake failed")
    {
        return Ok(("recovered", Some(job_id)));
    }
    let params = Params::from([("priority".into(), "-2".into())]);
    let Ok(job) = prepare_index(
        env,
        settings,
        &params,
        format!("Recovered {id}.nzb"),
        bytes,
        job_id.clone(),
    ) else {
        return Ok(("invalid_index", None));
    };
    if queue.add(db, job).await? {
        Ok(("recovered", Some(job_id)))
    } else {
        Ok(("duplicate", None))
    }
}
