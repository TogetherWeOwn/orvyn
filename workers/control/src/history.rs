use futures_util::{stream, StreamExt};
use nzb_storage::{s3::S3Store, workers::WorkerHttp};
use serde::Deserialize;
use worker::{Env, Result};

use crate::{config, db::Db, error, outbound};

const S3_DELETE_CONCURRENCY: usize = 4;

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
    }
    let completed = env.bucket("COMPLETED")?;
    let jobs: Vec<Pending> = db
        .prepare(
            "SELECT id, publication_destination FROM jobs
             WHERE remove_output_after <= unixepoch()
             ORDER BY remove_output_after, sequence LIMIT 4",
        )
        .all()
        .await?
        .results()?;
    for job in &jobs {
        let id = job.id.as_str();
        let result = async {
            let destination: config::Destination = serde_json::from_slice(&config::unseal(
                env,
                &job.publication_destination,
                destination_context(id).as_bytes(),
            )?)?;
            #[derive(Deserialize)]
            struct Published {
                object_key: String,
            }
            let objects: Vec<Published> = db
                .sql("SELECT object_key FROM completed_objects WHERE job_id = ? LIMIT 24", &[id.into()])?
                .all().await?.results()?;
            if objects.is_empty() {
                db.sql(
                    "UPDATE jobs SET output = NULL, remove_output_after = NULL, publication_destination = NULL
                     WHERE id = ? AND remove_output_after IS NOT NULL",
                    &[id.into()],
                )?.run().await?;
                return Ok(());
            }
            match destination {
                config::Destination::R2 => {
                    completed.delete_multiple(objects.iter().map(|object| object.object_key.clone()).collect()).await?;
                }
                config::Destination::S3 { external } => {
                    let store = S3Store::new(
                        external.config().map_err(|err| error(err.to_string()))?,
                        WorkerHttp(outbound::Client::new(env, settings)),
                    );
                    let mut deletes = stream::iter(&objects)
                        .map(|object| store.delete(&object.object_key))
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
            let keys = serde_json::to_string(&objects.iter().map(|object| &object.object_key).collect::<Vec<_>>())?;
            db.sql(
                "DELETE FROM completed_objects WHERE job_id = ?1
                 AND object_key IN (SELECT value FROM json_each(?2))",
                &[id.into(), keys.into()],
            )?.run().await?;
            Ok::<(), worker::Error>(())
        }.await;
        if result.is_err() {
            nzb_core::observability::note("completed_output_cleanup_failed");
            db.sql(
                "UPDATE jobs SET remove_output_after = unixepoch() + 300 WHERE id = ?
                 AND remove_output_after IS NOT NULL",
                &[id.into()],
            )?
            .run()
            .await?;
        }
    }
    Ok(!jobs.is_empty())
}
