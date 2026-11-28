use std::collections::BTreeMap;

use nzb_storage::{CleanupJournal, StorageError};
use serde::{Deserialize, Serialize};
use worker::{wasm_bindgen::JsValue, D1Database, D1PreparedStatement, Env, Result};

#[derive(Clone, Deserialize, Serialize)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub category: String,
    pub priority: i32,
    pub state: String,
    pub running: u8,
    pub started: u8,
    pub bytes: u64,
    pub done_bytes: u64,
    pub phase: String,
    pub failure: Option<String>,
    pub output: Option<String>,
    pub created: u64,
    pub finished: Option<u64>,
}

#[derive(Deserialize, Serialize)]
pub struct Audit {
    state: String,
    phase: String,
    at: u64,
}

pub struct Db(pub D1Database);

impl Db {
    pub fn new(env: &Env) -> Result<Self> {
        Ok(Self(env.d1("DB")?))
    }

    pub fn sql(&self, query: &str, args: &[JsValue]) -> Result<D1PreparedStatement> {
        self.0.prepare(query).bind(args)
    }

    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        self.sql("SELECT * FROM jobs WHERE id = ?", &[id.into()])?
            .first(None)
            .await
    }

    pub async fn active(&self) -> Result<Option<Job>> {
        self.0
            .prepare("SELECT * FROM jobs WHERE running = 1")
            .first(None)
            .await
    }

    pub async fn paused(&self) -> Result<bool> {
        let paused: Option<u8> = self
            .0
            .prepare("SELECT paused FROM queue_control WHERE id = 1")
            .first(Some("paused"))
            .await?;
        Ok(paused == Some(1))
    }

    pub async fn list(
        &self,
        history: bool,
        start: u32,
        limit: u32,
        category: &str,
    ) -> Result<Vec<Job>> {
        let query = if history {
            "SELECT * FROM jobs WHERE finished IS NOT NULL AND hidden = 0 AND (?1 = '' OR category = ?1) ORDER BY finished DESC, sequence DESC LIMIT ?2 OFFSET ?3"
        } else {
            "SELECT * FROM jobs WHERE finished IS NULL AND hidden = 0 AND (?1 = '' OR category = ?1) ORDER BY running DESC, priority DESC, sequence LIMIT ?2 OFFSET ?3"
        };
        self.sql(query, &[category.into(), limit.into(), start.into()])?
            .all()
            .await?
            .results()
    }

    pub async fn count(&self, history: bool, category: &str) -> Result<u64> {
        self.sql(
            "SELECT count(*) AS total FROM jobs WHERE (finished IS NOT NULL) = ? AND hidden = 0 AND (?2 = '' OR category = ?2)",
            &[u8::from(history).into(), category.into()],
        )?.first(Some("total")).await?.ok_or_else(|| crate::error("missing job count"))
    }

    pub async fn audit(&self, id: &str) -> Result<Vec<Audit>> {
        self.sql("SELECT state, phase, at FROM job_audit WHERE job_id = ? ORDER BY sequence DESC LIMIT 100", &[id.into()])?
            .all().await?.results()
    }

    pub async fn progress(&self, id: &str, phase: &str, bytes: u64) -> Result<()> {
        self.sql("UPDATE jobs SET phase = ?, done_bytes = max(done_bytes, min(bytes, ?)) WHERE id = ? AND running = 1",
            &[phase.into(), (bytes.min(9_007_199_254_740_991) as f64).into(), id.into()])?
            .run().await?;
        Ok(())
    }
}

pub struct Journal<'a> {
    pub db: &'a Db,
    pub job_id: &'a str,
}

fn journal_error(_: worker::Error) -> StorageError {
    StorageError::Backend {
        operation: "access staging journal",
        message: "D1 journal unavailable".into(),
    }
}

#[derive(Deserialize)]
pub struct Upload {
    pub object_key: String,
    pub upload_id: Option<String>,
}

impl CleanupJournal for Journal<'_> {
    async fn pending(&self, prefix: &str) -> nzb_storage::Result<BTreeMap<String, Option<String>>> {
        let mut end = prefix.to_owned();
        end.push(char::MAX);
        let mut cursor = prefix.to_owned();
        let mut pending = BTreeMap::new();
        loop {
            let rows: Vec<Upload> = self
                .db
                .sql(
                    "SELECT object_key, upload_id FROM staging_uploads
                 WHERE job_id = ? AND object_key > ? AND object_key < ?
                 ORDER BY object_key LIMIT 100",
                    &[
                        self.job_id.into(),
                        cursor.as_str().into(),
                        end.as_str().into(),
                    ],
                )
                .map_err(journal_error)?
                .all()
                .await
                .map_err(journal_error)?
                .results()
                .map_err(journal_error)?;
            let count = rows.len();
            for row in rows {
                cursor.clone_from(&row.object_key);
                pending.insert(row.object_key, row.upload_id);
            }
            if count < 100 {
                return Ok(pending);
            }
        }
    }

    async fn track(&self, key: &str, upload: Option<&str>) -> nzb_storage::Result<()> {
        self.db.sql(
            "INSERT INTO staging_uploads VALUES (?, ?, ?) ON CONFLICT(job_id, object_key) DO UPDATE SET upload_id = excluded.upload_id",
            &[self.job_id.into(), key.into(), upload.map_or(JsValue::NULL, JsValue::from)],
        ).map_err(journal_error)?.run().await.map_err(journal_error)?;
        Ok(())
    }

    async fn forget(&self, key: &str) -> nzb_storage::Result<()> {
        self.db
            .sql(
                "DELETE FROM staging_uploads WHERE job_id = ? AND object_key = ?",
                &[self.job_id.into(), key.into()],
            )
            .map_err(journal_error)?
            .run()
            .await
            .map_err(journal_error)?;
        Ok(())
    }
}
