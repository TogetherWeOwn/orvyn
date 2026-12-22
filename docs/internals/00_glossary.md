# Glossary

- **Job**: one NZB submission, run as a `DownloadPipeline` Workflow from fetch to publication.
- **Article**: one NNTP message holding a yEnc-encoded segment of a file.
- **Provider**: a configured news server, with its connection limit, TLS or SOCKS5 route and credentials.
- **Lane**: a `DownloadLane` Durable Object running one file of a grouped download step.
- **Staging bucket**: the `STAGING` R2 bucket of temporary multipart parts. Not the staging environment.
- **Destination**: where finished files go: `nzb-completed` (R2) or an external S3 bucket.
- **PAR2 stripe**: a byte range of a repair set, verified or repaired by one par2 Worker call.
- **Dictionary shard**: a `DictionaryShard` Durable Object page of a large RAR or 7z dictionary.
- **Stage receipt**: the per-job D1 row of usage per Workflow step (`job_stage_receipts`). The `finish` row is not a step: it keeps when an attempt finished, in milliseconds.
- **Test site**: a disposable workers.dev deployment named `ts-<project>-<key>`, removed by the test-site sweep.
- **Workerd smoke**: `ops/workerd-smoke.sh`, the local end-to-end run of the built Workers against stubbed NNTP, S3, RSS and webhook endpoints.
