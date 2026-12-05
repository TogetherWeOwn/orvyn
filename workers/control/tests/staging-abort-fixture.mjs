export const stagingAbortFixture = "Staging abort fixture";
export const journalCanary = "fixture raw journal error";
export const abortCanary = "fixture raw abort error";

export async function installStagingAbortFaults(db) {
  await db.batch([
    db.prepare("CREATE TABLE fixture_staging_aborts (attempt INTEGER PRIMARY KEY, upload_id TEXT)"),
    db.prepare("INSERT INTO fixture_staging_aborts (attempt) VALUES (1), (2)"),
    db.prepare(`CREATE TRIGGER fixture_fail_upload_journal BEFORE UPDATE OF upload_id ON staging_uploads
      WHEN NEW.upload_id IS NOT NULL AND NEW.object_key = '_staging/' || NEW.job_id || '-d0/file'
        AND (SELECT name FROM jobs WHERE id = NEW.job_id) = '${stagingAbortFixture}'
        AND EXISTS (SELECT 1 FROM fixture_staging_aborts WHERE upload_id IS NULL)
      BEGIN SELECT RAISE(FAIL, '${journalCanary}'); END`),
  ]);
}

export function withStagingAbortFaults(bucket, db, job) {
  const fileKey = `_staging/${job}-d0/file`;
  return new Proxy(bucket, {
    get(target, property) {
      if (property === "resumeMultipartUpload") return (key, id) => {
        const upload = target.resumeMultipartUpload(key, id);
        if (key !== fileKey) return upload;
        return new Proxy(upload, {
          get(multipart, member) {
            if (member === "abort") return async () => {
              const { attempt } = await db.prepare(
                "SELECT min(attempt) AS attempt FROM fixture_staging_aborts WHERE upload_id IS NULL",
              ).first();
              if (attempt === 1) await multipart.abort();
              if (attempt !== null) {
                await db.prepare("UPDATE fixture_staging_aborts SET upload_id = ? WHERE attempt = ?")
                  .bind(id, attempt).run();
                if (attempt === 2) throw new Error(abortCanary);
              } else {
                await multipart.abort();
              }
            };
            const value = Reflect.get(multipart, member);
            return typeof value === "function" ? value.bind(multipart) : value;
          },
        });
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
}
