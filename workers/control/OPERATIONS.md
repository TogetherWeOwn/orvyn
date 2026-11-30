# Control Worker

Run the commands from the workspace root. Install the matching build tool for this checkout with
`cargo install --locked worker-build --version 0.9.0 --root "$PWD/target/lane-tools/worker-build"`.
In the same shell, run `export PATH="$PWD/target/lane-tools/worker-build/bin:$PATH"` before building or deploying.

## Local Worker

Apply the D1 migrations and start the three Workers with Wrangler.

```sh
wrangler d1 migrations apply DB --local -c workers/control/wrangler.toml
wrangler dev --local -c workers/control/wrangler.toml \
  -c workers/control/wrangler.articles.toml -c workers/par2-repair/wrangler.toml
```

Set `API_KEY` and `CONFIG_KEY` in the ignored `workers/control/.dev.vars`
file. Use a fresh random API key and a Base64-encoded 32-byte encryption key.
Set `CF_ACCESS_DEV_BYPASS=true` in that file for local HTTP development on
`localhost`, `127.0.0.1`, or `[::1]`. Both Access settings must be absent.
API routes still require the API key.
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

## Cloudflare Access

Place the control route behind a Cloudflare Access application. Set
`CF_ACCESS_TEAM_DOMAIN` to your team domain, such as
`https://team.cloudflareaccess.com`, and `CF_ACCESS_AUD` to the application's
AUD tag. The Worker checks Access's signed assertion on the dashboard, its
assets and the API. Missing or partial configuration denies requests outside the
explicit local development case.

For automated API clients, use an Access policy that accepts a service token or
another noninteractive Access identity. Configure the client or its gateway to
present that credential in addition to the Worker API key.

## Bindings and storage

Apply the D1 migrations before updating the control or article Worker.

The Worker configuration uses the Workers Paid CPU and subrequest budgets for
large jobs. Use the development runtime to check the bindings and pipeline
before deploying.

Provision one shared D1 database, one staging R2 bucket, and one completed R2
bucket. Replace the placeholder D1 ID in both control and article Wrangler
configurations. Both configurations need the same `CONFIG_KEY` Worker secret.
Set `API_KEY` on the control Worker. Keep the article and repair Workers
service-only and configure the public route on the control Worker.

Set the staging bucket's incomplete multipart expiry to one day. Enable
incomplete multipart expiry on each final bucket, including an external S3
target. The queue aborts journaled staging uploads and removes temporary
objects after the workflow stops on completion, failure, or cancellation.
The staging lifecycle rule aborts interrupted uploads whose IDs never reached
the journal. The scheduled handler sweeps orphaned job artifacts, NZBs, and
benchmark objects older than 24 hours while protecting jobs that can still run.

Set the completed path to the location where connected media managers can read
the destination bucket. The history API returns that path plus the object
prefix, which includes the category and the unique job ID. A media manager
needs a bucket mount or equivalent filesystem mapping to import the files.
Use **Settings → Completed downloads** to choose Cloudflare R2 or External S3.
Enter the provider's HTTPS endpoint, signing region, bucket, and credentials.
Enable virtual-hosted addressing when the bucket is part of the hostname.
For Cloudflare R2's S3 endpoint, use path-style addressing and region `auto`.
Jobs capture the destination when they start.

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
not provide. The article Worker routes each provider to a shared Durable Object
that owns its NNTP connections. Article Worker invocations decode the returned
batches in parallel. Known aliases for the same provider share the lowest
configured connection cap. A provider that reports a connection limit or an
account that fails authentication cools down while the downloader tries backups.
Category defaults control priority and the output directory.
RSS and Atom feeds are checked every 15 minutes or on demand using the feed
rules below. Feed URLs, webhook URLs and the archive password list are stored
in the encrypted configuration. Webhook receivers may receive a retry with the
same `Idempotency-Key` header.

## Queue and bandwidth controls

Set `propagation_delay_seconds` in `/api/settings` to hold new jobs until the
latest posting timestamp in the NZB is old enough. It defaults to zero. Older
eligible jobs can download while newer jobs wait.

`GET /api/server-stats` returns cumulative totals by server host and port.
`bytes` counts received NNTP article body bytes before yEnc decoding.
`articles_ok` counts decoded articles, `articles_missing` counts NNTP
unavailable replies, and `errors` counts failed connections, pipelines, or
decodes. Attempts across providers and retries contribute to these totals.

Compatibility queue mutations use `value` for the job ID and `value2` for the
new category, priority, name, or switch destination. A switch destination is a
queued job ID or a zero-based position in the full queue. Moving across priority
groups gives the job the destination's priority, including its pause behavior.
Failed jobs can be retried with the same job ID. The queue moves the NZB to
the private `_indexes/` prefix in the completed R2 bucket until a successful
retry, cancellation, or removal from history. Previously retained NZBs remain
available for retry and move when the queue next cleans up the job.

`addfile` and `addurl` accept `pp` values `0` (download only), `1` (verify and
repair), `2` (verify, repair, and extract while retaining the archives), and
`3` (verify, repair, and extract). The default is `3`. A submitted archive
`password` is tried before NZB metadata and configured
passwords.

Set `global_bytes_per_second` in `/api/settings` for a baseline cap. Zero is
unlimited. `mode=config&name=speedlimit` interprets a bare number as a percent.
`mode=config&name=set_speedlimit` and `mode=speedlimit` use KiB/s for a bare
number. All accept explicit values such as `50%`, `400K` (KiB/s), and `1M`
(MiB/s). Percentages use the configured global cap or the highest configured
provider cap if the global cap is zero. `100%` restores the settings baseline.
Zero overrides the baseline with unlimited speed. Changes persist across
restarts. `/api/speedlimit` reports the current cap and schedule.

`bandwidth_schedules` uses UTC weekdays (`0` for Sunday) and whole hours.
Ranges include the start hour and end before the end hour. An end hour earlier
than the start hour wraps into the next day. Use `0` to `24` for a full day.
The last matching rule wins. `throttle` applies the lower of the scheduled and
baseline caps. `pause` stops new article waves and `resume` restores the
baseline. A manual pause remains in effect. Each article wave may briefly burst
before the downloader paces the next wave.

## Webhooks

Set `events` to `completed`, `failed`, or both. Omitting it defaults to both
events for new webhooks. An optional `secret` signs the exact JSON request body
with HMAC-SHA256. The `X-Webhook-Signature` header contains `sha256=` followed by
the lowercase hexadecimal digest. Verify the raw request body before parsing it.
After verification, use a digest of that same body to deduplicate retries. The
signed `timestamp` lets receivers apply a freshness window. Set `secret` to an
empty string to remove a saved signing secret.

Send `POST /api/webhooks/test` with the usual `X-API-Key` header and a JSON body
such as `{"name":"automation","event":"completed"}`. The event is optional.
The test uses the configured destination and signing secret and sets `test` to
`true` in the payload.

## Benchmarks

`GET /api/benchmarks` reports the current download speed in decimal MB/s and
usage for a closed 24-hour window. The window ends at a five-minute boundary
at least five minutes in the past to allow for analytics ingestion. D1 sums
decoded bytes from completed downloads, including jobs hidden from history.
Cost per GB uses those decoded bytes, including downloaded parity and archive
volumes. A download finished by an older Worker lacks a measurement, so the API
withholds the cost estimate until the 24-hour window contains only measured
completions. Failed jobs contribute to the failure count and their Cloudflare
usage remains in the numerator.

For live Cloudflare usage, set the `BENCHMARK_ACCOUNT_ID` Worker variable and
the `BENCHMARK_API_TOKEN` Worker secret. Scope the token to the deployment account
with Analytics Read and Workers Observability Read access. Set the script and
bucket variables in the control Wrangler config to the deployed names. Enable
Workers Logs invocation telemetry on each listed script, with query string
redaction enabled to protect compatibility API keys. Keep invocation sampling
at 100% for benchmark comparisons. The API can report download throughput
before Cloudflare analytics are configured.

The cost model uses Workers Paid marginal request and CPU rates, Durable Object
request and duration rates, and Standard R2 Class A and B rates. Durable Object
duration sums invocation wall time at 128 MB, which can differ from billed
active duration. The estimate excludes included allowances, subscription fees,
stored bytes, Workflow steps and state, database and Durable Object storage,
logging, and external provider charges. Missing usage sources and unclassified
R2 operations suppress the total estimate. Cloudflare may sample or delay
analytics data.

`POST /api/benchmarks/run` decodes a fixed 16 MiB yEnc fixture, writes one R2
multipart part, checks the SHA-256 on readback, and deletes the object. It
returns elapsed time, throughput, and the Standard R2 operation estimate for
that sample. The fixture and checksum are repeatable. Latency varies by
runtime and storage location. Run it from the dashboard or call it with a
valid Access assertion and `X-API-Key`. The workerd integration runs it twice
and compares the payload checksum, operation counts, and cleanup.

## Feed rules

The queue checks saved feeds on the 15-minute schedule. **Poll feeds now**
requests a check immediately. A release must satisfy every Require rule and
match no Reject rule. The first matching Accept rule assigns its download
category. Title and category regular expressions are case-insensitive by
default. Existing title substrings can be combined with the new criteria.
Feed category matching uses the categories in the entry, such as an RSS
category name, an Atom category term, or a Newznab category ID.

Size bounds are inclusive and measured in bytes. The poller uses the Newznab
size attribute first, then the enclosure length. If neither is present and
the decision needs a size, it reads the NZB and uses the sum of its segment
sizes. A successfully handled entry is remembered by its feed and GUID or
Atom ID, with its link as a fallback. Unavailable NZBs back off for an hour.

## Verify a Radarr grab and import

1. Run Radarr 7.0.3.10918 on loopback with a temporary data directory and a
   separate empty library. Use the official Linux release with
   `Radarr -nobrowser -data=<data-dir>`. Bind it to `127.0.0.1` and set its
   listening port before startup in `<data-dir>/config.xml`.
2. Bind a gateway to another loopback port. Forward `/api` to
   `https://dl.pyr8zdl.com`, preserving the query, HTTP method and multipart
   body. Inject the Access service token headers at the gateway. Add the
   compatible Usenet download client in Radarr with the gateway host and port,
   no URL base, the Worker API key, and the `movies` category. Use the client's
   **Test** action to verify the connection and category.
3. Add a Remote Path Mapping for the gateway host. Use the Worker's
   `get_config` value for `misc.complete_dir` as the remote path and a writable
   scratch directory as the local path. Keep the category directory and job
   folder under that directory exactly as returned in history. Mount the
   completed bucket there or copy the one test job's objects there once it
   completes.
4. Add **Big Buck Bunny** (TMDb 10378) to the test library with the **Any**
   quality profile and monitoring enabled. To obtain a small test NZB, search
   Easynews for the standalone `Big_Buck_Bunny.mp4` posted in
   `alt.binaries.test` on May 29, 2023 (196,796,887 bytes and 282 segments).
   Confirm each segment is available with NNTP `STAT` before submitting.
   Use a different posting if this download is already recorded and duplicate
   rejection is enabled. Serve the NZB at a URL reachable by Radarr. The film
   was released under Creative Commons Attribution.
5. Grab the release by sending Radarr an authenticated
   `POST /api/v3/release/push` with `title` set to
   `Big.Buck.Bunny.2008.720p.WEB-DL.H264-M6F`, `downloadUrl` set to the NZB
   URL, `protocol` set to `usenet`, `size` set to `196796887`, `publishDate`
   set to the current UTC timestamp and `downloadClientId` set to the client
   created in step 2. Check that Radarr sends a multipart `addfile` request
   with `cat=movies` and that the successful response returns a job ID.
6. Check the Worker's category-filtered `queue` and `history` for that job ID.
   Once history reports `Completed`, check that the media file at the mapped
   history path is readable. Run Radarr's `RefreshMonitoredDownloads` command
   or wait for its scheduled import. Verify `downloadFolderImported` for the
   same download ID in Radarr's history and verify the size or SHA-256 of the
   file it put in the library. Stop the temporary client and gateway, revoke
   test credentials and remove the test data.
