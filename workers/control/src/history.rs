use futures_util::{stream, StreamExt};
use nzb_storage::{s3::S3Store, workers::WorkerHttp};
use serde::Deserialize;
use worker::{Env, Result};

use crate::{config, db::Db, error, outbound};

pub(crate) const S3_DELETE_CONCURRENCY: usize = 4;

fn destination_context(id: &str) -> String {
    format!("publication-destination:{id}")
}

pub async fn record_destination(
    env: &Env,
    db: &Db,
    id: &str,
    destination: &config::Destination,
) -> Result<()> {
    let destination = seal_destination(env, id, destination)?;
    db.sql(
        "UPDATE jobs SET publication_destination = ?1
         WHERE id = ?2 AND publication_destination IS NULL",
        &[destination.into(), id.into()],
    )?
    .run()
    .await?;
    Ok(())
}

pub(crate) fn seal_destination(
    env: &Env,
    id: &str,
    destination: &config::Destination,
) -> Result<String> {
    config::seal(
        env,
        &serde_json::to_vec(destination)?,
        destination_context(id).as_bytes(),
    )
}

pub async fn clean_pending(env: &Env, db: &Db, settings: &config::Settings) -> Result<bool> {
    #[derive(Deserialize)]
    struct Pending {
        id: String,
        publication_destination: String,
        object_keys: String,
    }
    let completed = env.bucket("COMPLETED")?;
    // The correlated LIMIT walks the (job_id, object_key) primary key for each due job.
    let jobs: Vec<Pending> = db
        .prepare(
            "SELECT id, publication_destination,
                (SELECT json_group_array(object_key) FROM (
                    SELECT object_key FROM completed_objects WHERE job_id = jobs.id
                    ORDER BY object_key LIMIT 24
                )) AS object_keys
             FROM jobs
             WHERE remove_output_after <= unixepoch()
             ORDER BY remove_output_after, sequence LIMIT 4",
        )
        .all()
        .await?
        .results()?;
    let mut acknowledgments = Vec::new();
    let mut acknowledged_jobs = Vec::new();
    for job in &jobs {
        let id = job.id.as_str();
        let result = async {
            let destination: config::Destination = serde_json::from_slice(&config::unseal(
                env,
                &job.publication_destination,
                destination_context(id).as_bytes(),
            )?)?;
            let keys: Vec<String> = serde_json::from_str(&job.object_keys)?;
            if keys.is_empty() {
                db.sql(
                    "UPDATE jobs SET output = NULL, remove_output_after = NULL, publication_destination = NULL
                     WHERE id = ? AND remove_output_after IS NOT NULL",
                    &[id.into()],
                )?.run().await?;
                return Ok(None);
            }
            match destination {
                config::Destination::R2 => {
                    completed.delete_multiple(keys).await?;
                }
                config::Destination::S3 { external } => {
                    let store = S3Store::new(
                        external.config().map_err(|err| error(err.to_string()))?,
                        WorkerHttp(outbound::Client::new(env, settings)),
                    );
                    let mut deletes = stream::iter(&keys)
                        .map(|key| store.delete(key))
                        .buffer_unordered(S3_DELETE_CONCURRENCY);
                    // Settle all requests before retrying. Keep the whole batch journaled
                    // if any delete failed so a later pass can retry it idempotently.
                    let mut result = Ok(());
                    while let Some(deleted) = deletes.next().await {
                        result = result.and(deleted);
                    }
                    result.map_err(|err| error(err.to_string()))?;
                }
            }
            db.sql(
                "DELETE FROM completed_objects WHERE job_id = ?1
                 AND object_key IN (SELECT value FROM json_each(?2))",
                &[id.into(), job.object_keys.as_str().into()],
            ).map(Some)
        }.await;
        match result {
            Ok(Some(acknowledgment)) => {
                acknowledgments.push(acknowledgment);
                acknowledged_jobs.push(id);
            }
            Ok(None) => {}
            Err(_) => defer_cleanup(db, id).await?,
        }
    }
    // Each statement acknowledges only the keys sent to storage for that job.
    // If the transaction fails, keep the same retry backoff as a failed delete.
    if !acknowledgments.is_empty() && db.0.batch(acknowledgments).await.is_err() {
        for id in acknowledged_jobs {
            defer_cleanup(db, id).await?;
        }
    }
    Ok(!jobs.is_empty())
}

async fn defer_cleanup(db: &Db, id: &str) -> Result<()> {
    nzb_core::observability::note("completed_output_cleanup_failed");
    db.sql(
        "UPDATE jobs SET remove_output_after = unixepoch() + 300 WHERE id = ?
         AND remove_output_after IS NOT NULL",
        &[id.into()],
    )?
    .run()
    .await?;
    Ok(())
}
