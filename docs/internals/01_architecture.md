# Architecture

## Four Workers, pure crates

- **control** (`nzb-control`) is the public Worker: the dashboard, the API, the queue and the `DownloadPipeline` Workflow. It loads its archive module only when archive intake, the Workflow or a Durable Object first needs it. **articles** (`nzb-articles`) holds the `ProviderConnections` objects that fetch and decode article batches, and loads its own Wasm module on first fetch or alarm. **par2** (`nzb-par2`) verifies and repairs. **egress** (`nzb-egress`) is the bounded outbound HTTP transport. Articles, par2 and egress are service-only.
- Keep rules that need no I/O in `crates/*` so they run in host tests. The Workers handle Cloudflare bindings and pass work between stages.

## No containers

- Keep all downloading, yEnc decoding, parity verification and repair, and archive extraction inside Workers and Durable Objects. Never add Cloudflare Containers.
- Fan article fetching and decoding out across parallel Workers. Shard PAR2 Reed-Solomon work across byte stripes. Dictionaries larger than one isolate's memory go to the `DictionaryShard` Durable Object RAM pool (`PagedWindow`) over internal RPC.

## Aborted objects

Cloudflare may run several Durable Objects of one class in the same isolate, where they share every `thread_local`.

- An aborted object is never polled or dropped again while its isolate lives on, so a guard it held in shared state never comes back. Make shared claims lapse unless their owner keeps renewing them, as [`lane_slots.rs`](../../crates/core/src/lane_slots.rs) does for the download lanes.
- A response that is ready only after its reader was aborted is neither read nor cancelled. A body that the runtime pulls out of Rust then keeps its bytes until garbage collection, minutes later. The provider object writes each batch itself and drops it when nobody takes it, as `send_batch` does in [`download.rs`](../../workers/control/src/download.rs).
- Lanes, the Workflow and the provider object can each run another version during a deploy, for five minutes or longer, and nothing restarts an object on the version it already runs. When a caller needs new behavior from an object, give it a new route: older code refuses that before it sets anything aside. Lanes ask on `/lane-articles` for this reason.
- After a deploy or rollback, a Workflow replays the step results that the other version saved under the same names. `step` in [`runtime.rs`](../../workers/control/src/runtime.rs) refuses them by a mark, and the queue does not accept an outcome from another version. Change `VERSION` in any release that must not trust what the release before it accepted.
- A job that starts again does so in a new Workflow instance. Only the queue may start it, and only after the old instance has ended: an instance that is still running continues on whichever version takes over, next to the new attempt. An older version can record an end, and take a retry, while the instance runs. So the queue ends the instances of all earlier attempts before it starts one. If the older version started the next attempt itself, both runs can move to this version. Then each phase compares the job's attempt with the one in the run's instance ID, and the earlier run stops.
- A D1 write of a queue object that was replaced can land minutes later, and the statements of older versions name no attempt. A statement that ends or finishes a job must name its attempt. Triggers bind the older versions: an older version can complete a job that was started again only with files in its current folder, and no version can finish a job that waits or runs. The queue compares every end that it did not record itself (`ended_attempt`) with the attempt's Workflow, and starts the job again when they differ.
- A write that has begun cannot be called back, so no job may publish in a folder that an earlier writer knows. `folder_number` ends every folder name. A database trigger raises it for each attempt, also for one that an older version starts, and so does withdrawing early files. Never take the folder from `output_prefix`: older versions publish to the folder in it. From the first published file until the queue records the end, it holds a `/failed/` path, so that an older version that takes over fails and does not split the job over two folders. An older version's cleanup can outlive its step and clear that path, so a trigger puts it back until the job leaves the folder or ends. The files in the current folder are in `folder_objects`. A trigger moves them to `final_objects` when the job leaves the folder, and to `completed_objects` when it is done. Keep them out of `final_objects` until then: an older version's cleanup deletes every file listed there, and it can go on after the job has started again. A job removes the files in `final_objects` before it completes. Deleting it from history removes what landed later, as far as `final_objects` still lists it.
- Grouped lanes read through several provider objects, which borrow connections from the provider's original object. Every object reads a part of every batch: one that served a single lane would leave its connections idle whenever that lane has nothing to read. A version without these loans cannot count them, so nothing may read through it until every lane object has closed its sockets. `provider_batch` in `download.rs` does this for every batch.
- A wake-up from one object runs the waiting code inside that object, where the other object's requests never finish. Wait for shared state on the object's own timer.

## Memory

An isolate holds at most 128 MB, JavaScript and WebAssembly together. WebAssembly memory never shrinks, so what one archive needed is gone for every archive after it.

- [`heap.rs`](../../crates/unpack/src/heap.rs) keeps the large buffers of the archive module in two regions. Decoder windows fill the first, of 52 MiB, from its start and reads from its end. The second, of 16 MiB, is for whole storage parts and stays unclaimed until one comes. Use `passing_buffer` for a large buffer that is gone before a decoder runs.
- A buffer in a request, a response or a storage call counts until that call ends. Read a large object in pieces, as `load_tail` does in [`rar5.rs`](../../workers/control/src/pipeline/rar5.rs), and ask `range_limit` in [`isolate.rs`](../../crates/storage/src/isolate.rs) how much to read at once.
- Pass the size of an upload with `stage_sized` when it is known. R2 then gets the bytes while they are produced, so no part waits in memory. S3 needs whole parts and gets smaller ones once memory is tight. An archive member is only unpacked once all its volumes are there, so such an upload never waits for a download.
- Downloads share an isolate with each other and with the unpacker, so they send R2 each article as it arrives. A download that starts paused or with a limit below 1 MiB/s collects each part first, one at a time, because R2 may give up an upload that nothing reaches for minutes. How long it waits is not documented. If R2 drops an upload, the step reads that part again.
- The [memory test](../evidence/worker-memory/README.md) searches for the archives that need the most. Run it again after a change to any of these.
- One job runs at a time, but it can unpack two archives at once while its lanes download. Count all of them together, because workerd runs them in one isolate and Cloudflare doesn't say whether it does.

## Data

- D1 is the only SQL database, one per environment, shared by control and articles.
- The R2 staging bucket holds temporary data in multipart parts (`PART_SIZE`), never one object per article, and is cleaned up on completion or cancellation. The final destination is `nzb-completed` or an external S3-compatible bucket, chosen at runtime in the dashboard.
- Record usage per job and Workflow step in D1. Aggregate route, job and failure metrics in Analytics Engine.

## Transport

- Direct TLS through Workers runtime sockets, or an optional SOCKS5 proxy with pure-Rust `tokio-rustls` end-to-end TLS so servers see one outbound IP.
- Pipelined NNTP and `simd128` yEnc decoding in `crates/transport`.

## Environments and access

- Production control answers only on its custom domain, under `APP_BASE_PATH` as well as root. Staging is `[env.staging]` in each config, with its own Workers, D1, R2 and Workflow bindings.
- The dashboard, its assets and the API sit behind Cloudflare Access (`CF_ACCESS_TEAM_DOMAIN`, `CF_ACCESS_AUD`); API routes also need the API key. Missing Access settings deny every request outside local development.
- Workflows and Durable Objects start near `PLACEMENT_HINT`, the region of D1 and both R2 buckets.

## Observability

Use the [observability runbook](../operations/01_control-worker.md#production-worker-observability-settings) to check the live log settings against the Wrangler configs.
