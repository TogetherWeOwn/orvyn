"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { RULES, matches } = require("./check-patterns.cjs");

const rule = (name) => RULES.find((candidate) => candidate.name === name);

test("a discarded await counts even when rustfmt wraps it", () => {
  const source = "let _ = context\n    .store\n    .abort(&key, &upload)\n    .await;\nlet _ = reply.send(page);\n";
  assert.deepEqual(matches(rule("discarded await"), source), [1]);
});

test("a host test that includes Worker source counts", () => {
  const source = '#[path = "../src/pipeline/volumes.rs"]\nmod volumes;\nuse nzb_index::names;\n';
  assert.deepEqual(matches(rule("Worker source included into a host test"), source), [1]);
});

test("a short-circuiting join counts only in the pipeline", () => {
  const join = rule("short-circuiting join in the pipeline");
  const source = "let (a, b) = try_join(commit, next).await?;\nlet all = futures_util::future::join_all(calls).await;\ntry_join_all(calls).await?;\n";
  assert.deepEqual(matches(join, source), [1, 3]);
  assert.ok(join.paths.test("workers/control/src/pipeline.rs"));
  assert.ok(join.paths.test("workers/control/src/pipeline/compose.rs"));
  assert.ok(!join.paths.test("workers/control/src/pipelines.rs"));
});

test("the product name counts in any case, outside the Wrangler configs", () => {
  const name = rule("product name");
  assert.deepEqual(matches(name, 'const TITLE: &str = "Orvyn";\n// ORVYN\nlet app = branding.app_name;\n'), [1, 2]);
  assert.ok(name.paths.test("workers/control/ui/app.js"));
  assert.ok(name.skip.test("workers/control/wrangler.articles.toml"));
});
