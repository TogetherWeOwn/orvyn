import assert from "node:assert/strict";
import { createDecipheriv, createHash } from "node:crypto";
import { failedPrefix, moved, renamed } from "./publish-claim-fixture.mjs";

// Statements a step issues to claim its destination and prefix before the first destination
// byte: one write now, one row read and two writes before the claim shared one statement.
const claimed = { reads: 0, writes: 1 };
const separate = { reads: 1, writes: 2 };

const digest = (body) => createHash("sha256").update(body).digest("hex");

// The sealed destination carries a random nonce, so compare what it decrypts to.
export function unsealDestination(configKey, id, sealed) {
  const raw = Buffer.from(sealed, "base64");
  const decipher = createDecipheriv("aes-256-gcm", Buffer.from(configKey, "base64"), raw.subarray(0, 12));
  decipher.setAAD(Buffer.from(`publication-destination:${id}`));
  decipher.setAuthTag(raw.subarray(-16));
  return JSON.parse(Buffer.concat([decipher.update(raw.subarray(12, -16)), decipher.final()]).toString());
}

export async function publishClaimSmoke(context) {
  const { add, finished, until, arr, parts, storedZip, db, bucket, final, proofs, settings, save, configKey, shard } = context;
  const baseline = shard === "publish-claim" && process.env.PUBLISH_CLAIM_BASELINE === "1";
  const claim = baseline ? separate : claimed;
  const savedOutput = settings.output;
  const savedDestination = settings.destination;
  const savedPasswords = settings.passwords;
  // A configured password list keeps archives off the streaming route this proof measures.
  settings.passwords = [];
  settings.output = { ...savedOutput, direct_unpack: true, deobfuscate: true };
  const external = {
    endpoint: "https://objects.example.net", bucket: "fixture-bucket", region: "auto",
    access_key: "fixture-client", secret_key: "publish-claim-fixture-secret", virtual_hosted: false,
  };
  const use = async (destination) => {
    settings.destination = destination;
    await save();
  };

  const archives = (mode, count) => Array.from({ length: count }, (_, index) => {
    const body = Buffer.from(`publish claim ${mode} ${index}\n`);
    const article = `publish-claim-${mode}-${index}`;
    parts.set(`<${article}>`, [`archive-${index}.zip`, storedZip([["message.txt", body]])]);
    return { article, path: `archive-${index}/message.txt`, sha256: digest(body) };
  });
  const published = async (root, destination) => {
    if (destination.kind === "s3") {
      const prefix = `/${external.bucket}/${root}`;
      return [...final].map(([path, body]) => [decodeURIComponent(path), body])
        .filter(([path]) => path.startsWith(prefix))
        .map(([path, body]) => ({ path: path.slice(prefix.length), sha256: digest(body) }))
        .sort((a, b) => a.path.localeCompare(b.path));
    }
    return Promise.all((await bucket.list({ prefix: root })).objects.map(async ({ key }) => ({
      path: key.slice(root.length), sha256: digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
    })));
  };
  const steps = (id) => (proofs.get(id) ?? []).filter(({ name }) => name !== undefined);
  const row = (id) => db.prepare("SELECT output_prefix, publication_destination, category, name FROM jobs WHERE id = ?")
    .bind(id).first();

  const summary = {};
  const run = async (mode, { count = 4, destination = { kind: "r2" }, root, members = archives(mode, count), expect = {} }) => {
    await use(destination);
    const name = `Publish claim ${mode}`;
    const id = await add(name, members.map(({ article }) => article), 0, "", { pp: "3" });
    if (mode === "cancel") {
      await until(() => (proofs.get(id) ?? []).some(({ waiting }) => waiting));
      await arr("cancel_pp", { value: id }, { method: "POST" });
    }
    const result = await finished(id);
    await until(async () => (await db.prepare("SELECT cleanup FROM jobs WHERE id = ?").bind(id).first("cleanup")) === 0);
    const prefix = root(id);
    const job = await row(id);
    const observed = steps(id);
    const actual = (await published(prefix, destination)).sort((a, b) => a.path.localeCompare(b.path));
    const sorted = members.map(({ path, sha256 }) => ({ path, sha256 })).sort((a, b) => a.path.localeCompare(b.path));
    if (process.env.PUBLISH_CLAIM_DEBUG) {
      console.log(JSON.stringify({ mode, prefix, job: { ...job, publication_destination: undefined },
        keys: (await bucket.list()).objects.map(({ key }) => key).filter((key) => key.includes(id)) }));
    }
    if (mode === "cancel" || mode === "failed") {
      assert.equal(result.status, "Failed", mode);
      assert.deepEqual(actual, [], mode);
      assert.equal(job.publication_destination, null, mode);
      // The failure clears the refused prefix, so no destination or prefix stays recorded.
      assert.equal(job.output_prefix, null, mode);
    } else {
      assert.equal(result.status, "Completed", `${mode}: ${result.fail_message}`);
      assert.deepEqual(actual, sorted, mode);
      assert.equal(job.output_prefix, prefix.slice(0, -1), mode);
      assert.deepEqual(unsealDestination(configKey, id, job.publication_destination), destination, mode);
    }
    if (process.env.PUBLISH_CLAIM_DEBUG) console.log(JSON.stringify({ mode, observed: observed.map(({ row, ...step }) => step) }));
    proofs.delete(id);
    for (const [key, value] of Object.entries(expect)) {
      if (value(observed, job, id) !== true) console.log(JSON.stringify({ mode, key, observed }));
      assert.deepEqual(value(observed, job, id), true, `${mode}: ${key}`);
    }
    return { id, observed, job, members };
  };

  const count = (observed, name) => observed.filter((step) => step.name === name);
  const archiveSteps = ["check paths and extract to destination 0", "extract to destination 1",
    "extract to destination 2", "extract to destination 3"];
  const sameClaim = (step, wanted) => step.reads === wanted.reads && step.writes === wanted.writes;
  const every = (observed, names, wanted, attempts = 1) => [names].flat().every((name) => {
    const found = count(observed, name);
    return found.length === attempts && found.every((step) => sameClaim(step, wanted));
  });

  // One claim statement per archive step, with the same destination, prefix, keys and bytes.
  const tv = (name) => (id) => `tv/${name}-${id}/`;
  const paired = await run("paired", {
    root: tv("Publish claim paired"),
    expect: {
      claims: (observed) => every(observed, archiveSteps, claim),
      completed: (observed) => observed.every((step) => step.completed && step.byte),
    },
  });
  summary.paired = paired.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));
  const total = paired.observed.reduce((sum, step) => sum + step.reads + step.writes, 0);
  assert.equal(total, baseline ? 12 : 4, "claim statements across a four-archive job");

  // The step result is lost after the first archive was published: the retry finds the
  // prefix and destination already saved and keeps them.
  const retried = await run("retry", {
    root: tv("Publish claim retry"),
    expect: {
      attempts: (observed) => count(observed, archiveSteps[0]).map(({ completed }) => completed).join() === "false,true",
      claims: (observed) => every(observed, archiveSteps[0], claim, 2) && every(observed, archiveSteps.slice(1), claim),
      prefix: (observed) => count(observed, archiveSteps[0]).every(({ row }) => row.output_prefix !== undefined),
    },
  });
  summary.retry = retried.observed.map(({ name, attempt, reads, writes }) => ({ name, attempt, reads, writes }));
  assert.equal(count(retried.observed, archiveSteps[0])[1].row.output_prefix, retried.job.output_prefix);

  // A category or name change after the phase claim still publishes under the new value:
  // the one-statement write matches no row, and the step reads the job again.
  const category = await run("category", {
    root: (id) => `${moved}/Publish claim category-${id}/`,
    expect: {
      injected: (observed) => count(observed, archiveSteps[0]).every(({ injected }) => injected),
      claims: (observed) => count(observed, archiveSteps[0]).every((step) => sameClaim(step, separate))
        && every(observed, archiveSteps.slice(1), claim),
    },
  });
  assert.equal(category.job.category, moved);
  summary.category = category.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));
  const rename = await run("rename", {
    root: (id) => `tv/${renamed}-${id}/`,
    expect: {
      injected: (observed) => count(observed, archiveSteps[0]).every(({ injected }) => injected),
      claims: (observed) => count(observed, archiveSteps[0]).every((step) => sameClaim(step, separate))
        && every(observed, archiveSteps.slice(1), claim),
    },
  });
  assert.equal(rename.job.name, renamed);
  summary.rename = rename.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));

  // A cancelled job claims nothing and publishes nothing.
  const cancelled = await run("cancel", {
    root: tv("Publish claim cancel"),
    expect: {
      nothing: (observed) => observed.every((step) => step.reads === 0 && step.writes === 0 && !step.byte),
    },
  });
  summary.cancel = cancelled.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));

  // A saved prefix under the failed-output root is refused before any write.
  const failed = await run("failed", {
    root: (id) => `${failedPrefix.slice(1)}-${id}/`,
    expect: {
      refused: (observed) => observed.length > 0 && observed.every((step) => !step.completed && step.writes === 0 && !step.byte),
    },
  });
  summary.failed = failed.observed.map(({ name, attempt, reads, writes }) => ({ name, attempt, reads, writes }));

  // An external S3 destination records the same sealed destination and keys.
  const s3 = await run("s3", {
    count: 2,
    destination: { kind: "s3", external },
    root: (id) => `tv/Publish claim s3-${id}/`,
    expect: {
      claims: (observed) => every(observed, archiveSteps.slice(0, 2), claim),
    },
  });
  summary.s3 = s3.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));

  // A job with no archive claims through the standalone-file step: one write for both columns.
  const body = Buffer.from("publish claim plain\n");
  parts.set("<publish-claim-plain>", ["plain.txt", body]);
  const plain = await run("plain", {
    destination: { kind: "s3", external },
    members: [{ article: "publish-claim-plain", path: "plain.txt", sha256: digest(body) }],
    root: tv("Publish claim plain"),
    expect: {
      claim: (observed) => count(observed, "publish standalone files").length === 1
        && count(observed, "publish standalone files").every(({ writes }) => writes === claim.writes),
    },
  });
  summary.plain = plain.observed.map(({ name, reads, writes }) => ({ name, reads, writes }));

  settings.output = savedOutput;
  settings.destination = savedDestination;
  settings.passwords = savedPasswords;
  await save();
  if (shard === "publish-claim") console.log(JSON.stringify({ baseline, summary }));
}
