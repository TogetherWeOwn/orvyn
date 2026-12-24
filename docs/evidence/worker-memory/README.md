# Can an archive exceed the Worker's memory limit?

**Verdict: passed for the fuzzer, with one placement of the download lanes still open.** The worst archives that the fuzzer built need 116.9 MB with the fix, under its line of 118.8 MB. They needed 265.9 MB before. Cloudflare allows an isolate 128 MB.

**The open case.** When three download lanes run in the same isolate as the decoder, a job can need 149.0 MB. `main` needs 197.9 MB for that job. [Issue #334](https://github.com/TogetherWeOwn/orvyn/issues/334) has the details.

All archives are synthetic. Nothing was deployed.

## Result

| | Before | After | Limit |
|---|---|---|---|
| Worst archives of the fuzzer, decoder and storage buffers only | 265.9 MB | 116.9 MB | 118.8 MB |
| Worst of 20 jobs through the built Workers, one download lane in the isolate | 219.9 MB | 126.5 MB | 128 MB |
| The same with three download lanes in the isolate | 219.9 MB | **149.0 MB** | 128 MB |
| Jobs above 128 MB with one lane | 12 of 20 | 0 of 20 | 0 |
| Jobs above 128 MB with three lanes | 15 of 20 | **5 of 20** | 0 |

"Before" is `main` at `91f915e2`. "After" is the fix on top of #329 at `ef463c13`, which contains that commit. MB is 1,000,000 bytes, so the limit used here is the lower reading of Cloudflare's [128 MB for JavaScript and WebAssembly together](https://developers.cloudflare.com/workers/platform/limits/#memory).

### Fuzzer

Each family searches on its own. The second number is the worst archive of that family followed by the worst large archive in the same isolate.

| Family | Before, seed 1 | Before, seed 2 | After, seed 1 | After, seed 2 | After, seed 3 |
|---|---|---|---|---|---|
| 7z with LZMA | 168.9 / 185.7 | 163.6 / 209.8 | 108.5 / 108.5 | 110.0 / 110.0 | 110.1 / 110.1 |
| 7z with many coders | 225.2 / 257.7 | 159.5 / 192.0 | 77.4 / 105.8 | 79.0 / 106.4 | 78.5 / 107.0 |
| 7z with PPMd | 152.7 / 207.2 | 142.5 / 205.5 | 89.6 / 103.1 | 89.5 / 103.1 | 106.6 / 106.6 |
| 7z with large headers | 187.2 / 191.4 | 216.8 / 217.6 | 107.9 / 107.9 | 88.6 / 103.2 | 113.8 / 113.8 |
| RAR5 | 125.1 / 188.2 | 184.6 / 186.6 | 107.5 / 107.5 | 108.7 / 108.7 | 110.2 / 110.2 |
| RAR4 | 225.8 / 225.8 | 234.4 / 234.4 | 104.3 / 104.3 | 108.6 / 108.6 | 109.6 / 109.6 |
| RAR with many files and long paths | 168.6 / 214.8 | 160.6 / 206.8 | 108.8 / 108.8 | 111.4 / 111.4 | 113.2 / 113.2 |
| ZIP | 116.6 / 183.7 | 132.2 / 199.4 | 101.2 / 101.2 | 98.4 / 106.8 | 98.2 / 106.6 |
| TAR | 102.8 / 202.6 | 102.8 / 202.6 | 106.8 / 106.8 | 106.8 / 106.8 | 106.8 / 106.8 |
| NZB bundles at upload | 31.7 / 178.8 | 37.2 / 182.3 | 79.0 / 104.3 | 78.8 / 108.3 | 79.7 / 104.9 |
| Two or three archives in a row | 202.6 / 206.8 | 201.6 / 201.6 | 110.6 / 110.6 | 115.7 / 115.7 | 116.9 / 116.9 |
| RAR with growing windows | 247.1 / 265.9 | 237.8 / 265.1 | 107.2 / 107.2 | 108.5 / 108.5 | 110.4 / 110.4 |
| RAR5 in slices or during the download | 90.4 / 178.6 | 90.6 / 178.9 | 83.2 / 104.3 | 84.0 / 105.1 | 83.6 / 104.7 |
| The worst of all families in one isolate | 257.6 | 242.9 | 108.4 | 111.0 | 110.8 |
| Archives tried | 2,787 | 4,034 | 3,337 | 2,253 | 11,115 |

Seeds 1 and 2 ran for 75 seconds per family. Seed 3 ran for 240 seconds. The worst archives of both "before" runs need at most 109.0 MB on the fixed decoder.

Every search finished all 13 families one after another. A separate process looked every two seconds and never saw more than one family alive in 4,089 samples. The searches held at most 12.6 GB of the 17.2 GB they were allowed, and no process was killed. Most of that came from archives with several members of 300 MB, which the decoder refuses unread. The fuzzer now skips them, and the same family then holds 1.1 GB.

### Built Workers

Total MB in the isolate that unpacks. **Bold** is over 128 MB. Each job starts with a fresh isolate, and its archives run in order.

| Job | Archive | `main` | Fixed | `main`, one lane | Fixed, one lane |
|---|---|---|---|---|---|
| a stored zip | 1. ZIP | 69.4 | 94.9 | 69.4 | 94.9 |
| large archives to s3 | 1. 7z | **174.4** | 103.3 | **174.4** | 103.3 |
|  | 2. RAR | **178.7** | 116.0 | **178.7** | 116.0 |
| long paths to s3 | 1. RAR | **137.1** | 107.7 | **137.0** | 107.7 |
| large archives in a row | 1. 7z | **187.0** | 103.3 | **187.0** | 103.3 |
|  | 2. RAR | **174.5** | 103.5 | **174.5** | 103.4 |
|  | 3. RAR | **187.2** | 107.8 | **187.2** | 107.8 |
|  | 4. TAR | **187.2** | 120.3 | **187.2** | 120.3 |
| tar after a large archive | 1. 7z | **187.0** | 103.3 | **187.0** | 103.3 |
|  | 2. TAR | **187.1** | 116.0 | **187.1** | 116.0 |
|  | 3. 7z | **187.1** | 103.4 | **187.1** | 103.4 |
| stored after a large archive | 1. 7z | **187.0** | 103.3 | **187.0** | 103.3 |
|  | 2. RAR | **187.1** | 116.0 | **187.1** | 116.0 |
|  | 3. ZIP | **170.3** | 99.3 | **170.3** | 99.2 |
|  | 4. 7z | **187.2** | 116.1 | **187.2** | 116.1 |
| long paths in rar5 | 1. RAR | 124.3 | 107.6 | 124.3 | 107.6 |
| long paths in rar4 | 1. RAR | **219.9** | 112.7 | **219.9** | 112.7 |
| long paths in zip | 1. ZIP | 63.5 | 97.2 | 69.5 | 97.2 |
| long paths then a large archive | 1. RAR | 124.3 | 107.6 | 124.3 | 107.6 |
|  | 2. ZIP | 120.5 | 115.4 | 120.5 | 115.4 |
|  | 3. 7z | **137.2** | 115.3 | **187.7** | 115.4 |
| two ppmd arenas | 1. RAR | **185.9** | 103.9 | **185.9** | 103.9 |
| volumes | 1. RAR | 104.0 | 107.6 | 107.4 | 102.2 |
| a long job file | 1. 7z | **194.4** | 120.7 | **207.8** | 118.5 |
|  | 2. RAR | **194.5** | **129.8** | **208.0** | 117.1 |
| a long job file and long paths | 1. RAR | **182.1** | **129.2** | **153.4** | 119.8 |
| many volumes | 1. RAR | **162.5** | **136.7** | **145.4** | 114.2 |
| many volumes in slices | 1. RAR | **162.3** | **134.6** | 123.7 | 96.9 |
| a long job file and many volumes | 1. RAR | **197.9** | **149.0** | **174.8** | 126.5 |
| a long job file in slices | 1. RAR | 109.2 | 127.5 | 82.1 | 114.8 |
| large rar5 in slices | 1. RAR | **139.5** | 111.3 | 119.5 | 95.4 |
| large rar5 without a checksum | 1. RAR | **138.4** | 112.5 | 119.8 | 116.7 |

Every job finished on both versions with the same output.

With `V8_FLAGS=--wasm-max-mem-pages=1953`, V8 itself refuses WebAssembly memory past 128 MB. `main` then fails three archives: a RAR5 after two large archives, RAR4 with 4,000 long paths, and RAR4 with two PPMd arenas. The fix unpacks all of them.

### Speed

Median processor time for 100 MB in the decoder driver, with the range of 5 turns that alternate between the versions, and R2 reads.

| Archive | Before | After | Reads before | Reads after |
|---|---|---|---|---|
| 7z, 48 MiB window | 302 ms (271 to 316) | 279 ms (272 to 341) | 10 | 29 |
| 7z, 1 MiB window | 256 ms (231 to 313) | 255 ms (246 to 264) | 10 | 29 |
| RAR5, 64 KiB blocks | 258 ms (246 to 274) | 257 ms (251 to 262) | 10 | 29 |
| RAR5, 128 KiB blocks | 276 ms (258 to 311) | 263 ms (255 to 274) | 10 | 29 |
| RAR5, 1 MiB blocks | 313 ms (284 to 318) | 862 ms (821 to 939) | 10 | 29 |
| RAR5, 1 MiB window | 245 ms (239 to 255) | 260 ms (223 to 267) | 10 | 29 |
| RAR4 | 810 ms (770 to 834) | 794 ms (775 to 813) | 10 | 29 |
| ZIP, stored | 260 ms (249 to 280) | 246 ms (226 to 251) | 9 | 9 |
| RAR5, 2,000 small files | 278 ms (264 to 296) | 285 ms (273 to 309) | 618 | 625 |

## What went wrong

WebAssembly memory never shrinks. A new window doesn't fit in the space of the one before it when another buffer sits behind that space, so memory grew for both. These are the causes, by what they cost.

1. **Windows that grow.** LZMA doubled its window as it filled, and RAR allocated a larger window before it freed the old one. RAR4 did the same with PPMd arenas.
2. **Space that is split.** Upload parts and windows took each other's space. An isolate ended up with room for several of each.
3. **Reads and uploads that ignore how full the isolate is.** Up to two parts of 16 MiB sat in JavaScript next to a full window.
4. **Thousands of long paths.** Up to ten copies of each path were held at once.
5. **Lists and coders that declare more than they use.** A 7z header could declare 64 coders of 6 MiB each, or lists that take 200 times their size in the file.
6. **RAR5 in slices.** The unfinished part of an output, up to 32 MiB, was read back as one JavaScript buffer.

## What changed

- One region of 68 MiB holds every large buffer of the archive module. Windows fill it from the start, parts from the end.
- Reads of compressed RAR and 7z archives are 4 MiB. Other reads and uploads shrink only when the isolate is nearly full.
- Windows are allocated once, at their real size.
- Paths are held once per use instead of once per layer.
- The SFV check streams a file instead of holding 16 MiB of it. This came after the measurements above, and none of those jobs has an SFV file.

## What it costs

- An isolate reserves about 71 MB as soon as it needs one large buffer. A plain download now uses 95 MB instead of 69 MB.
- Compressed RAR and 7z archives take about three times as many R2 reads, 29 instead of 10 for 100 MB.
- After a large archive, the isolate stays nearly full. Stored archives and joined parts are then read 4 MiB at a time as well, up to four times as many R2 reads as before.
- RAR5 archives with blocks above 512 KiB decode about 2.8 times slower. Blocks up to 128 KiB, which RAR writes unless it is told otherwise, don't.
- RAR5 that is unpacked while it still downloads uploads parts of 16 MiB instead of 32 MiB, so twice as many.
- 7z archives that declare more than 16,384 files, streams or blocks are refused earlier. The Worker already refused archives with more than 4,096 files.

## What this doesn't prove

- **Three download lanes in the isolate that unpacks.** workerd runs every Durable Object in one isolate, so the columns with three lanes show the worst placement. Whether Cloudflare places lanes and the decoder together is not known. Five jobs still exceed the limit there.
- **Two large archives at the same moment.** Every number is for archives that follow each other. Two jobs that unpack in one isolate at once can still exceed the limit.
- **Production.** workerd doesn't enforce the limit, so the numbers are measured sizes. Cloudflare may count memory differently.

## How memory is counted

- **Fuzzer.** The decoder and storage crates run in a driver module. The number is the most WebAssembly memory and JavaScript buffers in flight at one moment. The rest of the Worker needs about 9 MB, so the line is 118.8 MB.
- **Built Workers.** The Workers run in local workerd as `build-workers.sh` built them. A small module around them sees every WebAssembly memory and every buffer in a request, a response or a storage call. V8's garbage collection trace gives the live JavaScript heap. The total adds both peaks, even when they happen at different times. Garbage that V8 hasn't collected yet isn't counted.
- **A real refusal.** `V8_FLAGS=--wasm-max-mem-pages=1953` makes V8 refuse WebAssembly memory past 128 MB.

## Run it again

Needs Linux with a systemd user session, `flock`, Node 24, wrangler 4.169.0 and worker-build 0.9.0.

The searches can take a lot of memory, so [`bounds.mjs`](harness/bounds.mjs) limits every script that decodes: `fuzz.mjs`, `job.mjs` and `speed.mjs`. Nothing runs when it can't.

- A script starts itself again with `systemd-run --user --scope -p MemoryMax=16G -p MemorySwapMax=0`. The limit covers all its processes, also for the final measurement in one isolate.
- One lock in the temporary folder covers all runs. Two versions, a retry and a Worker job take turns, so one family runs at a time.
- Each family is a new process. When one fails, is killed or has no complete result, the run ends without a result file.

```sh
git worktree add --detach /tmp/before 91f915e2   # the version to compare with
cp -r docs/evidence /tmp/before/docs/
cd docs/evidence/worker-memory/harness

# Fuzzer. Build one driver for each version, then search with the same seed and time.
/tmp/before/docs/evidence/worker-memory/harness/build.sh /tmp/driver-before
./build.sh /tmp/driver-after
DRIVER=/tmp/driver-before/driver node --experimental-wasm-jspi fuzz.mjs before.json 75 1
DRIVER=/tmp/driver-after/driver node --experimental-wasm-jspi fuzz.mjs after.json 75 1

# The archives of a saved result again.
DRIVER=/tmp/driver-after/driver node --experimental-wasm-jspi fuzz.mjs --replay ../results/before-1.json

# Built Workers. Run build-workers.sh in both checkouts first. LANES=1 gives the columns with one lane.
export WRANGLER=<path> SECONDS_LIMIT=500
CHECKOUT=/tmp/before node job.mjs ../cases.json "two ppmd arenas"
node job.mjs ../cases.json "two ppmd arenas"

# Speed.
node speed.mjs /tmp/driver-before/driver /tmp/driver-after/driver 5
```

`results/` holds the worst archives and numbers of every search and the rows of the Worker table. `cases.json` holds the jobs of that table. Archives are described as plans, and `build.mjs` turns a plan into bytes.

A search tries as many archives as the server allows in its time, so another run finds other ones. `--replay` always gives the same numbers. Node 24 can crash with `Check failed: jit_page_` during a long search. The fuzzer then starts that family again, at most four times.
