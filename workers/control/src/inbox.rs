use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use worker::{wasm_bindgen::JsValue, Env, Result};

use crate::{
    api::{clean_name, decode_index, new_job},
    bounded,
    config::{self, Settings},
    coordinator::QueueCoordinator,
    db::Db,
    integrations::source_job_id,
    pipeline::MAX_INDEX,
};

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Inbox {
    pub prefix: String,
    pub minutes: u16,
    #[serde(default)]
    pub category: String,
}

impl Inbox {
    pub fn validate(&self, settings: &Settings) -> std::result::Result<(), &'static str> {
        let valid_prefix = self.prefix.len() <= 120
            && self.prefix.starts_with("inbox/")
            && self
                .prefix
                .strip_suffix('/')
                .is_some_and(|path| path.split('/').all(config::valid_category));
        if !valid_prefix
            || !(15..=1440).contains(&self.minutes)
            || !self.minutes.is_multiple_of(15)
            || !(self.category.is_empty()
                || self.category == "default"
                || settings.categories.contains(&self.category))
        {
            return Err("Use an inbox/ prefix ending in /, a multiple of 15 minutes, and a configured category");
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Page {
    cursor: Option<String>,
    lease: u64,
}

/// Scans one inbox page when a scan is due. Returns `None` when no page was
/// scanned, otherwise whether more pages remain.
pub async fn scan(
    queue: &QueueCoordinator,
    env: &Env,
    db: &Db,
    settings: &Settings,
) -> Result<Option<bool>> {
    let Some(inbox) = &settings.inbox else {
        return Ok(None);
    };
    let page: Option<Page> = db
        .sql(
            "UPDATE inbox_scan SET cursor = CASE WHEN prefix = ?1 THEN cursor END,
            prefix = ?1, lease = unixepoch() + 120, next_scan = unixepoch() + 120
         WHERE id = 1 AND lease <= unixepoch() AND (prefix != ?1 OR next_scan <= unixepoch())
         RETURNING cursor, lease",
            &[inbox.prefix.as_str().into()],
        )?
        .first(None)
        .await?;
    let Some(page) = page else {
        return Ok(None);
    };
    let bucket = env.bucket("STAGING")?;
    let mut list = bucket.list().prefix(&inbox.prefix).limit(12);
    if let Some(cursor) = &page.cursor {
        list = list.cursor(cursor);
    }
    let listed = list.execute().await?;
    let candidates: Vec<_> = listed
        .objects()
        .into_iter()
        .filter_map(|object| {
            let key = object.key();
            let lower = key.to_ascii_lowercase();
            if object.size() > MAX_INDEX as u64
                || ![".nzb", ".nzb.gz", ".nzb.bz2"]
                    .iter()
                    .any(|suffix| lower.ends_with(suffix))
            {
                return None;
            }
            let version = object.version();
            let mut digest = Sha256::new();
            digest.update(key.as_bytes());
            digest.update([0]);
            digest.update(version.as_bytes());
            let id = source_job_id("r2-inbox", &digest.finalize());
            Some((key, version, id))
        })
        .collect();
    let seen = seen_ids(db, candidates.iter().map(|(_, _, id)| id.as_str())).await?;
    let category = if inbox.category.is_empty() {
        "default"
    } else {
        &inbox.category
    };
    let priority = settings
        .category_rules
        .get(category)
        .map_or(0, |rule| rule.priority);
    for (key, version, id) in candidates {
        if seen.contains(&id) {
            continue;
        }
        let Some(current) = bucket.get(&key).execute().await? else {
            continue;
        };
        if current.version() != version {
            continue;
        }
        let Some(body) = current.body() else {
            continue;
        };
        let filename = key.rsplit('/').next().unwrap_or(&key);
        let bytes = bounded(body.stream()?, MAX_INDEX).await?;
        let Ok((filename, xml)) = decode_index(filename.into(), bytes) else {
            ignore(db, &id).await?;
            continue;
        };
        let Ok(index) = nzb_index::NzbDocument::parse(&xml) else {
            ignore(db, &id).await?;
            continue;
        };
        if settings.exceeds_job_size(index.total_bytes())
            || (!settings.allow_incomplete_nzb && index.is_incomplete())
        {
            continue;
        }
        let name = clean_name(&filename);
        let name = if name.is_empty() {
            "Download".into()
        } else {
            name
        };
        let Ok(mut job) = new_job(
            xml,
            &index,
            name,
            category,
            priority,
            settings.reject_duplicates,
        ) else {
            ignore(db, &id).await?;
            continue;
        };
        job.id.clone_from(&id);
        job.post_processing = settings.category_processing(category);
        if !queue.add(db, job).await? {
            ignore(db, &id).await?;
        }
    }
    let more = listed.truncated();
    let cursor = listed.cursor().map_or(JsValue::NULL, Into::into);
    // A manual scan requested during this page can still start the next pass.
    db.sql(
        "UPDATE inbox_scan SET cursor = ?1, lease = 0,
            next_scan = CASE WHEN ?2 OR next_scan = 0 THEN 0 ELSE (unixepoch() / 900 + ?3) * 900 END
         WHERE id = 1 AND lease = ?4",
        &[
            cursor,
            u8::from(more).into(),
            (inbox.minutes / 15).into(),
            (page.lease as f64).into(),
        ],
    )?
    .run()
    .await?;
    Ok(Some(more))
}

async fn seen_ids<'a>(db: &Db, ids: impl Iterator<Item = &'a str>) -> Result<BTreeSet<String>> {
    #[derive(Deserialize)]
    struct Seen {
        id: String,
    }

    let ids: Vec<_> = ids.collect();
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let ids = serde_json::to_string(&ids)?;
    let rows = db
        .sql(
            "WITH candidates AS (SELECT value FROM json_each(?1))
             SELECT id FROM jobs WHERE id IN (SELECT value FROM candidates)
               AND NOT (state = 'deleted' AND phase = 'Intake failed' AND cleanup = 0)
             UNION ALL
             SELECT id FROM inbox_ignored WHERE id IN (SELECT value FROM candidates)",
            &[ids.into()],
        )?
        .all()
        .await?
        .results::<Seen>()?;
    Ok(rows.into_iter().map(|row| row.id).collect())
}

async fn ignore(db: &Db, id: &str) -> Result<()> {
    db.sql(
        "INSERT OR IGNORE INTO inbox_ignored (id) VALUES (?)",
        &[id.into()],
    )?
    .run()
    .await?;
    Ok(())
}
