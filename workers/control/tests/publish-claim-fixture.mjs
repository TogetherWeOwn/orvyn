// Counts the D1 statements a publication step issues to claim its destination and prefix
// before the first destination byte, and injects the races and faults the claim must survive.
const archiveSteps = /^(check paths and extract to destination 0|extract to destination \d+)$/;
const firstStep = "check paths and extract to destination 0";
const standaloneStep = "publish standalone files";
const read = /^SELECT \* FROM jobs WHERE id = \?$/;
const write = /^UPDATE jobs SET (publication_destination|output_prefix) /;
const publishing = "UPDATE jobs SET phase = 'Publishing' WHERE id = ?";
// begin_publication, which runs after the phase claim and before the claim of the destination.

export const renamed = "Publish claim rename renamed";
// A category no other fixture configures, so its directory is its own name.
export const moved = "publish-claim-moved";
export const failedPrefix = "/failed/publish-claim";

export function publishClaimFixture(env, id, mode, report) {
  const { DB, COMPLETED } = env;
  const wrap = (target, intercept) => new Proxy(target, {
    get(target, property) {
      const value = intercept(property) ?? Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
  let trace;
  let injected = false;
  let releaseCancel;
  let cancelled = false;

  // A category or name change that lands after the phase claim and before publication.
  const inject = async () => {
    if (injected || trace?.name !== firstStep || trace.attempt !== 1) return;
    if (mode === "category") await DB.prepare("UPDATE jobs SET category = ? WHERE id = ?").bind(moved, id).run();
    else if (mode === "rename") await DB.prepare("UPDATE jobs SET name = ? WHERE id = ?").bind(renamed, id).run();
    else return;
    injected = true;
    trace.injected = true;
  };

  const db = wrap(DB, (property) => property === "prepare" ? (sql) => {
    const statement = DB.prepare(sql);
    if (!trace) return statement;
    const normalized = sql.replace(/\s+/g, " ").trim();
    if (mode === "cancel" && normalized === "SELECT state FROM jobs WHERE id = ?") {
      return { bind: (...args) => ({ first: async (column) => {
        const value = await statement.bind(...args).first(column);
        if (value === "cancelling") setTimeout(() => releaseCancel?.(), 0);
        return value;
      } }) };
    }
    const entry = read.test(normalized) ? "read" : write.test(normalized) ? "write" : null;
    if (entry) trace.statements.push({ kind: entry, sql: normalized, afterByte: trace.firstByte });
    if (normalized.startsWith(publishing)) {
      return { bind: (...args) => ({ run: async () => {
        if (mode === "cancel" && trace.name === firstStep && !cancelled) {
          // Hold the step inside its phase, where the cancellation watch runs, until the
          // watch sees the job cancelling.
          cancelled = true;
          const blocked = new Promise((resolve) => { releaseCancel = resolve; });
          await report({ waiting: true });
          await blocked;
        }
        const result = await statement.bind(...args).run();
        await inject();
        return result;
      } }) };
    }
    return statement;
  } : undefined);

  const destinationWrite = (operation) => (...args) => {
    if (trace) trace.firstByte ||= true;
    return COMPLETED[operation](...args);
  };
  const completed = wrap(COMPLETED, (property) =>
    ["put", "createMultipartUpload"].includes(property) ? destinationWrite(property) : undefined);

  return {
    env: Object.assign(Object.create(env), { DB: db, COMPLETED: completed }),
    async run(name, callback, context) {
      if (!archiveSteps.test(name) && name !== standaloneStep) return callback(context);
      const sample = {
        name, attempt: context.attempt, statements: [], firstByte: false, completed: false,
      };
      trace = sample;
      try {
        if (mode === "failed" && name === firstStep && context.attempt === 1) {
          await DB.prepare("UPDATE jobs SET output_prefix = ? WHERE id = ?").bind(`${failedPrefix}-${id}`, id).run();
        }
        const result = await callback(context);
        if (mode === "retry" && name === firstStep && sample.attempt === 1) {
          sample.fault = "result";
          throw new Error("fixture lost the publication step result after publishing its first archive");
        }
        sample.completed = true;
        return result;
      } finally {
        trace = undefined;
        // The statements before the first destination byte are the claim; with no byte
        // written, as on an external destination, every statement of the step counts.
        const before = (kind) => sample.statements.filter((entry) => entry.kind === kind && !entry.afterByte).length;
        const row = await DB.prepare("SELECT output_prefix, publication_destination IS NOT NULL AS recorded, category, name FROM jobs WHERE id = ?")
          .bind(id).first();
        await report({
          name, attempt: sample.attempt, completed: sample.completed, fault: sample.fault,
          injected: sample.injected ?? false, byte: sample.firstByte,
          reads: before("read"), writes: before("write"),
          sql: sample.statements.map((entry) => entry.sql),
          row,
        });
      }
    },
  };
}
