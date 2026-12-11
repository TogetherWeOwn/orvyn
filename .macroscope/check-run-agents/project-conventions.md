---
title: Project Conventions
model: gpt-6-1-sol
reasoning: low
input: incremental
tools:
  - browse_code
  - modify_pr
include:
  - "crates/**/*.rs"
  - "workers/**/*.rs"
  - "workers/**/*.mjs"
  - "workers/control/ui/**"
  - ".github/scripts/**"
  - "ops/**"
  - "tools/**"
exclude:
  - "**/tests/**"
  - "**/tests.rs"
  - "vendor/**"
requires:
  - Check
maxBudgetPerRun: 5
maxBudgetPerPR: 25
conclusion: neutral
showToolCalls: true
---

# Project conventions review

- No code, comment, test, doc, commit or PR references an external newsreader project by name.
- No Cloudflare Containers: downloading, decoding, PAR2 and archive work stay in Workers and Durable Objects (fan out, shard, or use the dictionary pool).
- R2 staging uses 16–32 MiB multipart parts, never one object per article, and staging data is deleted on completion or cancellation.
- No secret, token, provider or proxy password is logged or committed.
- Logic that needs no I/O goes in `crates/*`, not the Workers.
