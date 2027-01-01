const assert = require("node:assert/strict");

function jobs(text) {
  const body = text.split(/^jobs:\n/m)[1] ?? "";
  const found = {};
  for (const block of body.split(/^(?=  [\w-]+:\n)/m)) {
    const name = /^  ([\w-]+):\n/.exec(block)?.[1];
    if (name) found[name] = block;
  }
  return found;
}

const steps = (block) => block.split(/^ {6}- /m).slice(1);

function productionStatus(text) {
  const workflow = jobs(text.replace(/^\s*#.*\n/gm, ""));
  const all = steps(workflow.deploy_production);
  const run = /^(?: {8})?run: bash \.github\/scripts\/deploy-workers\.sh production "\$RELEASE_SHA"$/m;
  const deploys = all.filter((step) => run.test(step));
  assert.equal(deploys.length, 1, "expected one production deploy command");
  const stepId = (step) => /^(?: {8})?id: (.+)$/m.exec(step)?.[1];
  const deployId = stepId(deploys[0]);
  assert.equal(deployId, "deploy", "the step running deploy-workers.sh must own id: deploy");
  assert.equal(all.filter((step) => stepId(step) === deployId).length, 1, "duplicate deploy id");

  const publishers = Object.values(workflow).flatMap(steps).filter((step) => /\bcreateCommitStatus\s*\(/.test(step));
  assert.equal(publishers.length, 1, "expected one production status publisher");
  assert.ok(all.indexOf(publishers[0]) > all.indexOf(deploys[0]), "status must follow the deploy");
  return { deployId, publisher: publishers[0] };
}

module.exports = { jobs, steps, productionStatus };
