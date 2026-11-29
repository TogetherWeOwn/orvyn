# Control Worker

Run the commands from the workspace root. Install the matching Rust Worker build
tool with `cargo install --locked worker-build --version 0.9.0`.

## Local Worker

Apply the D1 migrations and start the three Workers with Wrangler.

```sh
wrangler d1 migrations apply DB --local -c workers/control/wrangler.toml
wrangler dev --local -c workers/control/wrangler.toml \
  -c workers/control/wrangler.articles.toml -c workers/par2-repair/wrangler.toml
```

Set `API_KEY` and `CONFIG_KEY` in the ignored `workers/control/.dev.vars`
file. Use a fresh random API key and a Base64-encoded 32-byte encryption key.
Set `APP_NAME` there or as a Worker variable to customize the dashboard title.

For the deterministic workerd smoke, build the control and repair Workers with
`RUSTFLAGS='-C target-feature=+simd128' worker-build <crate-directory> --release --no-opt`.
Run `workers/control/tests/workerd.mjs` using the command in its header. The
smoke exercises Direct Unpack before a later RAR volume commits, PAR2
recovery of damaged and obfuscated volumes, 128 MiB RAR and 1 GiB 7z
dictionaries, and stubbed NNTP, S3, RSS and webhook endpoints. Set
`NZB_SMOKE_BYTES=2147483661` for a 2 GiB multipart transfer or
`NZB_SMOKE_ACTIVE=1` to exercise active pause, resume, and cancellation. The
window unit test additionally simulates 50 GiB of logical decoder history.

## Bindings and storage

Apply the D1 migrations before updating the control Worker.

The Worker configuration uses the Workers Paid CPU and subrequest budgets for
large jobs. Use the development runtime to check the bindings and pipeline
before deploying.

Provision one shared D1 database, one staging R2 bucket, and one completed R2
bucket. Replace the placeholder D1 ID in both control and article Wrangler
configurations. Both configurations need the same `CONFIG_KEY` Worker secret.
Set `API_KEY` on the control Worker. Keep the article and repair Workers
service-only and configure the public route on the control Worker.

Enable incomplete multipart upload expiry on the staging and final buckets.
The queue aborts known staging uploads and deletes their temporary objects when
a workflow ends. The lifecycle rule covers an invocation that stops before its
upload ID reaches the journal.

Set the completed path to the location where connected media managers can read
the destination bucket. The history API returns that path plus the object
prefix, which includes the category and the unique job ID. A media manager
needs a bucket mount or equivalent filesystem mapping to import the files.

RAR and 7z LZ dictionaries up to 1 GiB can use the internal dictionary
binding. Decoders keep up to four 2 MiB pages resident per paged dictionary.
Dictionary shards cache their last page and use private Durable Object storage
to preserve history through idle eviction. Each extraction uses fresh shard
IDs. Completion, failure and cancellation release touched shards, with a
three-hour alarm to cover interrupted cleanup. RAR PPMd and 7z PPMd keep the
smaller local memory cap.

Direct Unpack starts from the filenames in NZB subjects and stages output as
recognized RAR volumes arrive. ZIP and 7z can start once their catalog-bearing
volumes are available. The queue publishes after PAR2 verification. If repair
replaces any input to a direct extraction, the workflow extracts the repaired
archive again.

Server tiers run from 0 through 7. Within a tier, the configured order breaks
ties. Each server only receives requests for articles that earlier servers did
not provide. Category defaults control priority and the output directory.
RSS and Atom feeds are checked every 15 minutes or on demand. Each entry uses
the first matching title filter. Feed URLs, webhook URLs and the archive
password list are stored in the encrypted configuration. Webhook receivers may
receive a retry with the same `Idempotency-Key` header.
