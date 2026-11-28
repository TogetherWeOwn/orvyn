# Control Worker

Run the commands from the workspace root. Install the matching Rust Worker build
tool with `cargo install --locked worker-build --version 0.9.0`.

## Local Worker

Apply the D1 migration and start the three Workers with Wrangler.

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
smoke uses fixture article bytes and a simulated S3 endpoint. Set
`NZB_SMOKE_BYTES=2147483661` to exercise a 2 GiB multipart transfer, or
`NZB_SMOKE_ACTIVE=1` to exercise active pause, resume, and cancellation.

## Bindings and storage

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

The archive decoder inherits the existing 48 MiB dictionary limit. The
completed destination supports R2 and HTTPS S3-compatible endpoints.
