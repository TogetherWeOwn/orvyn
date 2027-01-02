// The groups of the workerd smoke. ops/workerd-smoke.sh runs each one in a process of its own, in this
// order: the longest come first. The smoke fails if a group is missing here or if no group calls a test.
export const groups = [
  "promised-bytes",
  "archives",
  "misplaced-volumes-needed",
  "misplaced-volumes-all",
  "damaged-starts-needed",
  "damaged-starts-all",
  "parity-names",
  "queue",
  "operations",
  "extracted-scopes",
  "paused",
  "lane-stats",
  "step-stats",
  "lanes",
  "lane-uploads",
];

// A part of a group, to run it alone by hand. The group runs it too.
export const parts = {
  signatures: "archives",
  sfv: "archives",
  "publication-journal": "archives",
  "publish-claim": "archives",
  catalogs: "archives",
  "dispatch-window": "queue",
  raw: "queue",
};

// The verification skill in .agents/skills runs these one at a time. They print what a person or an agent then checks.
export const manual = [
  "doctor", "client", "sample-manual", "sample-app", "sample-resume-manual", "sample-resume-app",
  "sample-failure-manual", "sample-failure-app",
];
