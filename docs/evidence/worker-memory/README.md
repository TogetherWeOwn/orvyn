# Can an archive exceed the Worker's memory limit?

**Verdict: none of these can, in local workerd.** The worst of 43 synthetic archives in 31 groups needs at most 120.0 MB in one isolate, repeats included, with three download lanes and two unpacks in it. Cloudflare allows an isolate 128 MB. The same jobs needed up to 233.3 MB before [#334](https://github.com/TogetherWeOwn/orvyn/issues/334) was fixed. The worst archives that the fuzzer built need 117.0 MB for the decoder and storage, under its line of 118.8 MB.

**These numbers are from before #329 and `main` were merged in.** Four of the 31 groups were measured again after that, and [none of them needs more than 119.2 MB](#after-329-and-main-were-merged-in). The other 27 groups and the fuzzer were not.

**Not measured.** Where Cloudflare places lanes and the decoder, and how it counts memory. See [what this doesn't prove](#what-this-doesnt-prove).

All archives are synthetic. Nothing was deployed.

## Result

| | Before | Now | Limit |
|---|---|---|---|
| Worst archives of the fuzzer, decoder and storage buffers only | 265.9 MB on `main` | 117.0 MB | 118.8 MB |
| Worst job through the built Workers, three download lanes | 233.3 MB | 119.4 MB | 128 MB |
| The same with one lane | 160.6 MB | 118.4 MB | 128 MB |
| Archives that can reach 128 MB, three lanes | 16 of 43 | 0 of 43 | 0 |
| Archives that can reach 128 MB, one lane | 8 of 43 | 0 of 43 | 0 |

For the built Workers, "before" is #335 at `25520248` and "now" is `a8669743`. `main` here is `91f915e2`. MB is 1,000,000 bytes, so the limit used here is the lower reading of Cloudflare's [128 MB for JavaScript and WebAssembly together](https://developers.cloudflare.com/workers/platform/limits/#memory).

## After #329 and `main` were merged in

The worst group of this change, the worst group of #335 and two more in which two archives unpack at once ran again on #329 at `b86a75e0` and `main` at `a840dbaa`. The most MB that the isolate can hold in each job:

| Job | #335, 3 lanes | This change, 3 lanes | #335, 1 lane | This change, 1 lane |
|---|---|---|---|---|
| a long job file and many volumes | **142.9** | 119.2 | 126.5 | 117.7 |
| two small windows at once | 126.0 | 69.1 | 119.2 | 69.7 |
| three sets of volumes at once | **214.3** | 83.1 | **136.9** | 74.9 |
| two small windows at once with an SFV file that has to read them | **151.1** | 69.2 | 119.5 | 69.5 |

Each number is one run. "Two small windows at once" went over 128 MB on #335 before the merge and stayed below it in this run. That job varies by steps of 16 MB, as [described below](#the-upload-peak-after-the-downloads). Both versions wrote the same files, which match what the archives were built from. All of it ran on one virtual machine with 4 cores.

The rows are in `merged-*.json`. "#335" is `4ca1c1ac`. Its rows name `1e629ecc`, a local commit with exactly the same files. "This change" is `b7929ad3`. Since then only tests, this folder and three source files with the lint changes of #355 have changed. #329 keeps the folder of a job in another column, so the test script first refused every job. It reads both columns now, which gives it another hash than the older results have.

## Two archives at the same moment

The Worker runs one job at a time. That job can unpack two archives at once, while it downloads and after. Every job in this section really did. `cases.json` says in which phase, and a run without that overlap is thrown away and tried again. With one lane it is during the download for all of them, because the first archive is usually done before the last download ends.

### The upload peak after the downloads

The independent review of `25520248` sent two RARs with 16 MiB dictionaries through three lanes. Memory peaked after the last download had ended, when both unpacks uploaded a part of 16 MiB. The review counted 130.3 MB of WebAssembly and upload buffers there, without the heap. Its 132.5 MB for the whole job adds the most heap, which is from another moment. This is the same case with an R2 that confirms each write after 250 ms.

| | Before | After |
|---|---|---|
| All downloads ended | 7,815 ms | 3,974 ms |
| The most memory after that | 10,130 ms | 4,174 ms |
| Steps that ran | direct unpack 0, direct unpack 1 | direct unpack 0, direct unpack 1 |
| WebAssembly | 111.0 MB | 62.0 MB |
| Uploads of the two unpacks | 2 uploads, 33.6 MB | 2 uploads, 0.0 MB, sent as streams |
| Reads from R2 and chunks of streams | 4.2 MB | 4.7 MB |
| JavaScript heap, measured at | 2.2 MB at 10,130 ms | 2.2 MB at 4,166 ms |
| **Together at that moment** | **150.9** MB | 68.9 MB |
| Most heap of the whole job, at | 2.3 MB at 17,609 ms | 2.4 MB at 16,751 ms |

In this run and 5 more, that moment took 117.4 to 150.9 MB before and 68.9 to 69.0 MB now. The steps of 16 MB between runs of the old version suggest that it depends on how many parts sat in WebAssembly at once earlier in the job.

The heap of the whole job peaks at another time. The tables below add it to the peak of everything else, so their numbers are upper bounds and not moments.

R2 now takes each part as a stream, so the two upload buffers don't exist anymore. Both versions wrote the same two files.

- `archive0/mmm0` `037f0f9b1f1a8495fbd86b1fe33a10270180e7106a9e8e8903cd7a8925f6b424`
- `archive1/mmm0` `362143fb5c80642d652d6a80a1375311a92f26c888f4885249e7c8448f03ff5f`

### All overlaps

Each cell is one moment, as WebAssembly + upload buffers of the unpacks + other buffers and chunks + heap, in MB. **Bold** is 128 MB or more.

| Job | Lanes | Two archives unpack | Before | After |
|---|---|---|---|---|
| two rar5 at once | 3 | during the download | 124.9 = 76.7 + 0.0 + 46.1 + 2.1 | 68.0 = 60.8 + 0.0 + 5.0 + 2.2 |
| two rar5 at once | 3 | after the download | **151.2** = 111.1 + 33.6 + 4.2 + 2.3 | 73.2 = 62.0 + 0.0 + 8.9 + 2.3 |
| two rar5 at once | 1 | during the download | 113.0 = 77.2 + 16.8 + 16.8 + 2.2 | 72.8 = 60.8 + 0.0 + 9.7 + 2.3 |
| two rar5 at once | 1 | after the download |  | 72.3 = 61.3 + 0.0 + 8.7 + 2.3 |
| two small windows at once | 3 | during the download | 124.9 = 76.7 + 0.0 + 46.1 + 2.1 | 67.2 = 60.8 + 0.0 + 4.2 + 2.2 |
| two small windows at once | 3 | after the download | **150.9** = 111.0 + 33.6 + 4.2 + 2.2 | 68.9 = 62.0 + 0.0 + 4.7 + 2.2 |
| two small windows at once | 1 | during the download | **133.9** = 93.9 + 16.8 + 21.0 + 2.2 | 68.8 = 60.9 + 0.0 + 5.5 + 2.3 |
| two ppmd arenas at once | 3 | during the download | 124.8 = 76.6 + 0.0 + 46.1 + 2.1 | 67.1 = 60.8 + 0.0 + 4.2 + 2.1 |
| two ppmd arenas at once | 3 | after the download | **134.1** = 94.1 + 33.6 + 4.2 + 2.2 | 68.9 = 62.0 + 0.0 + 4.7 + 2.2 |
| two ppmd arenas at once | 1 | during the download | **134.0** = 94.0 + 16.8 + 21.0 + 2.2 | 68.7 = 61.5 + 0.0 + 5.0 + 2.2 |
| two ppmd arenas at once | 1 | after the download |  | 68.1 = 61.5 + 0.0 + 4.5 + 2.2 |
| three sets of volumes at once | 3 | during the download | **233.1** = 161.5 + 0.0 + 69.2 + 2.3 | 82.7 = 65.9 + 0.0 + 14.4 + 2.3 |
| three sets of volumes at once | 3 | after the download | **184.8** = 161.5 + 16.8 + 4.2 + 2.3 | 77.3 = 65.9 + 0.0 + 8.9 + 2.4 |
| three sets of volumes at once | 1 | during the download | **136.1** = 102.4 + 8.4 + 23.1 + 2.3 | 74.9 = 62.7 + 0.0 + 10.0 + 2.3 |
| three sets of volumes at once | 1 | after the download | 113.1 = 102.4 + 8.4 + 0.0 + 2.3 | 64.6 = 62.1 + 0.0 + 0.3 + 2.3 |
| three sets with small windows at once | 3 | during the download | **219.8** = 148.2 + 0.0 + 69.2 + 2.3 | 77.5 = 65.6 + 0.0 + 9.4 + 2.4 |
| three sets with small windows at once | 3 | after the download | **171.5** = 148.2 + 16.8 + 4.2 + 2.3 | 72.6 = 65.6 + 0.0 + 4.7 + 2.3 |
| three sets with small windows at once | 1 | during the download | **150.9** = 110.8 + 16.8 + 21.0 + 2.3 | 70.2 = 62.4 + 0.0 + 5.5 + 2.3 |
| three sets with small windows at once | 1 | after the download | 121.4 = 110.8 + 8.4 + 0.0 + 2.2 | 69.2 = 62.4 + 0.0 + 4.5 + 2.3 |
| a long job file and two sets with long paths at once | 3 | during the download | **159.0** = 131.4 + 8.4 + 16.8 + 2.4 | 109.3 = 95.6 + 0.0 + 11.3 + 2.5 |
| a long job file and two sets with long paths at once | 3 | after the download | 97.8 = 95.6 + 0.0 + 0.0 + 2.2 |  |
| a long job file and two sets with long paths at once | 1 | during the download | **160.0** = 128.3 + 8.4 + 21.0 + 2.4 | 110.6 = 99.0 + 0.0 + 9.2 + 2.4 |
| a long job file and two sets with long paths at once | 1 | after the download | **134.6** = 132.2 + 0.0 + 0.0 + 2.4 | 80.9 = 78.8 + 0.0 + 0.0 + 2.1 |
| two small windows at once with an SFV file | 3 | during the download | 124.9 = 76.7 + 0.0 + 46.1 + 2.1 | 66.8 = 60.9 + 0.0 + 3.7 + 2.2 |
| two small windows at once with an SFV file | 3 | after the download | **150.9** = 111.0 + 33.6 + 4.2 + 2.2 | 69.0 = 62.1 + 0.0 + 4.7 + 2.2 |
| two small windows at once with an SFV file | 1 | during the download | 115.1 = 77.2 + 16.8 + 18.9 + 2.2 | 69.0 = 61.3 + 0.0 + 5.5 + 2.2 |
| two small windows at once with an SFV file that has to read them | 3 | during the download | 124.9 = 76.7 + 0.0 + 46.1 + 2.1 | 66.8 = 60.9 + 0.0 + 3.7 + 2.2 |
| two small windows at once with an SFV file that has to read them | 3 | after the download | **150.9** = 111.0 + 33.6 + 4.2 + 2.2 | 69.0 = 62.1 + 0.0 + 4.7 + 2.2 |
| two small windows at once with an SFV file that has to read them | 1 | during the download | 113.0 = 77.2 + 16.8 + 16.8 + 2.2 | 69.2 = 61.5 + 0.0 + 5.5 + 2.2 |
| two sets of volumes at once with an SFV file | 3 | during the download | **129.7** = 77.3 + 0.0 + 50.3 + 2.1 | 68.6 = 62.1 + 0.0 + 4.5 + 2.1 |
| two sets of volumes at once with an SFV file | 3 | after the download | 126.6 = 97.0 + 27.3 + 0.0 + 2.3 | 76.0 = 64.7 + 0.0 + 8.9 + 2.3 |
| two sets of volumes at once with an SFV file | 1 | during the download | 113.0 = 77.2 + 16.8 + 16.8 + 2.2 | 75.2 = 63.4 + 0.0 + 9.4 + 2.3 |
| two sets of volumes at once with an SFV file | 1 | after the download | **132.8** = 96.9 + 33.6 + 0.0 + 2.3 | 79.8 = 68.8 + 0.0 + 8.7 + 2.3 |
| two sets of volumes at once with an SFV file that has to read them | 3 | during the download | **129.7** = 77.3 + 0.0 + 50.3 + 2.1 | 69.4 = 61.5 + 0.0 + 5.8 + 2.2 |
| two sets of volumes at once with an SFV file that has to read them | 3 | after the download | **143.3** = 113.8 + 27.3 + 0.0 + 2.3 | 76.2 = 64.9 + 0.0 + 8.9 + 2.3 |
| two sets of volumes at once with an SFV file that has to read them | 1 | during the download | 113.0 = 77.2 + 16.8 + 16.8 + 2.2 | 75.8 = 64.0 + 0.0 + 9.4 + 2.3 |
| two sets of volumes at once with an SFV file that has to read them | 1 | after the download | **135.3** = 99.4 + 33.6 + 0.0 + 2.3 | 80.4 = 69.4 + 0.0 + 8.7 + 2.3 |
| a slow download with a long job file and two sets with long paths at once | 3 | during the download | **164.7** = 145.5 + 0.0 + 16.8 + 2.4 | 108.0 = 96.4 + 0.0 + 9.2 + 2.4 |
| a slow download with a long job file and two sets with long paths at once | 3 | after the download | **131.1** = 128.6 + 0.0 + 0.0 + 2.4 | 80.9 = 78.8 + 0.0 + 0.0 + 2.1 |
| a slow download with a long job file and two sets with long paths at once | 1 | during the download | **147.5** = 128.3 + 0.0 + 16.8 + 2.4 | 107.9 = 96.3 + 0.0 + 9.2 + 2.4 |
| a slow download with a long job file and two sets with long paths at once | 1 | after the download | **130.7** = 128.3 + 0.0 + 0.0 + 2.4 | 80.9 = 78.8 + 0.0 + 0.0 + 2.1 |

### With an SFV file

A saved checksum normally settles the SFV check without a read. The jobs that "have to read" drop those checksums, so the check falls back to reading every volume while the isolate is still full from two unpacks. It streams them.

| Job | Lanes | SFV check read | Most in that step | Most in the job |
|---|---|---|---|---|
| two small windows at once with an SFV file | 3 | 0.0 MB | 62.1 MB | 69.2 MB |
| two small windows at once with an SFV file that has to read them | 3 | 251.7 MB | 63.1 MB | 69.2 MB |
| two sets of volumes at once with an SFV file | 3 | 0.1 MB | 64.8 MB | 76.1 MB |
| two sets of volumes at once with an SFV file that has to read them | 3 | 188.9 MB | 66.0 MB | 76.4 MB |
| two small windows at once with an SFV file | 1 | 0.0 MB | 61.4 MB | 69.3 MB |
| two small windows at once with an SFV file that has to read them | 1 | 251.7 MB | 62.6 MB | 69.5 MB |
| two sets of volumes at once with an SFV file | 1 | 0.1 MB | 68.8 MB | 79.9 MB |
| two sets of volumes at once with an SFV file that has to read them | 1 | 188.9 MB | 70.5 MB | 80.5 MB |

## Every job

The most MB that the isolate can hold in each job, with R2 requests for three lanes. Each group starts with a fresh isolate, and its archives run in order. Before and now, every output had the same path and SHA-256 as the file the archive was built from.

| Job | Archive | Before, 3 lanes | After, 3 lanes | Before, 1 lane | After, 1 lane | R2 writes | R2 reads | MB read from R2 |
|---|---|---|---|---|---|---|---|---|
| a stored zip | 1. ZIP | 94.9 | 96.0 | 94.9 | 96.0 | 27 → 27 | 16 → 16 | 34 → 34 |
| large archives to s3 | 1. 7Z | 103.4 | 104.4 | 103.4 | 104.4 | 11 → 11 | 26 → 26 | 122 → 122 |
|  | 2. RAR | 116.1 | 108.7 | 116.1 | 108.7 | 19 → 19 | 15 → 15 | 126 → 126 |
| long paths to s3 | 1. RAR | 107.9 | 110.8 | 107.9 | 107.0 | 12027 → 12023 | 4398 → 4398 | 210 → 210 |
| large archives in a row | 1. 7Z | 103.3 | 95.9 | 103.3 | 95.9 | 17 → 17 | 26 → 26 | 122 → 122 |
|  | 2. RAR | 103.5 | 96.5 | 103.5 | 96.5 | 25 → 25 | 26 → 26 | 126 → 126 |
|  | 3. RAR | 107.9 | 92.3 | 107.9 | 92.3 | 26 → 27 | 33 → 33 | 130 → 130 |
|  | 4. TAR | 120.4 | 104.9 | 120.4 | 104.9 | 50 → 50 | 20 → 20 | 252 → 252 |
| tar after a large archive | 1. 7Z | 103.3 | 95.9 | 103.3 | 95.9 | 17 → 17 | 26 → 26 | 122 → 122 |
|  | 2. TAR | 116.0 | 104.8 | 116.0 | 104.8 | 50 → 50 | 20 → 20 | 252 → 252 |
|  | 3. 7Z | 103.5 | 104.5 | 103.5 | 104.5 | 17 → 17 | 26 → 26 | 122 → 122 |
| stored after a large archive | 1. 7Z | 103.3 | 95.9 | 103.3 | 95.9 | 17 → 17 | 26 → 26 | 122 → 122 |
|  | 2. RAR | 116.1 | 100.5 | 116.1 | 104.8 | 25 → 25 | 14 → 14 | 126 → 126 |
|  | 3. ZIP | 99.3 | 91.9 | 99.3 | 96.3 | 24 → 24 | 13 → 13 | 9 → 9 |
|  | 4. 7Z | 116.2 | 100.7 | 116.2 | 104.9 | 17 → 17 | 14 → 14 | 122 → 122 |
| long paths in rar5 | 1. RAR | 107.7 | 106.1 | 107.7 | 106.1 | 24037 → 24029 | 4397 → 4397 | 210 → 210 |
| long paths in rar4 | 1. RAR | 112.8 | 112.5 | 112.8 | 112.4 | 36038 → 36031 | 5144 → 5145 | 283 → 288 |
| long paths in zip | 1. Z01 | 97.3 | 97.4 | 97.3 | 97.4 | 8016 → 8016 | 1428 → 1428 | 100 → 100 |
| long paths then a large archive | 1. RAR | 107.7 | 106.2 | 107.7 | 106.1 | 24037 → 24029 | 4397 → 4397 | 210 → 210 |
|  | 2. Z01 | 115.5 | 102.9 | 115.4 | 102.8 | 8016 → 8016 | 1430 → 1430 | 104 → 104 |
|  | 3. 7Z | 115.5 | 103.2 | 115.4 | 103.2 | 21 → 17 | 26 → 26 | 71 → 71 |
| two ppmd arenas | 1. RAR | 104.0 | 71.7 | 104.0 | 75.9 | 26 → 27 | 33 → 33 | 130 → 130 |
| volumes | 1. RAR | 107.8 | 74.5 | 102.3 | 74.6 | 41 → 41 | 45 → 45 | 189 → 189 |
| a long job file | 1. 7Z | 127.1 | 114.5 | 119.1 | 114.4 | 225 → 225 | 177 → 177 | 158 → 158 |
|  | 2. RAR | 123.6 | 109.2 | 117.8 | 105.9 | 234 → 227 | 183 → 183 | 133 → 133 |
| a long job file and long paths | 1. RAR | **129.4** | 118.3 | 119.8 | 118.2 | 24237 → 24229 | 4549 → 4547 | 212 → 212 |
| many volumes | 1. RAR | **136.9** | 109.6 | 114.5 | 106.2 | 24109 → 24085 | 4474 → 4474 | 510 → 510 |
| many volumes in slices | 1. RAR | **140.8** | 68.8 | 96.9 | 65.7 | 120 → 120 | 113 → 113 | 465 → 465 |
| a long job file and many volumes | 1. RAR | **149.2** | 119.4 | 126.5 | 118.4 | 24309 → 24285 | 4625 → 4625 | 512 → 512 |
| a long job file in slices | 1. RAR | **138.0** | 86.0 | 115.4 | 83.3 | 314 → 314 | 247 → 247 | 681 → 681 |
| large rar5 in slices | 1. RAR | 115.7 | 67.3 | 95.5 | 65.2 | 79 → 79 | 50 → 50 | 358 → 358 |
| large rar5 without a checksum | 1. RAR | 118.3 | 88.9 | 116.9 | 88.9 | 153 → 115 | 148 → 148 | 907 → 907 |
| two rar5 at once | 1. RAR | **151.3** | 73.3 | 113.2 | 72.9 | 91 → 77 | 84 → 84 | 504 → 504 |
| two small windows at once | 1. RAR | **151.0** | 69.1 | **134.0** | 68.9 | 91 → 77 | 84 → 84 | 504 → 504 |
| two ppmd arenas at once | 1. RAR | **134.2** | 69.0 | **134.1** | 68.8 | 55 → 47 | 54 → 54 | 252 → 252 |
| three sets of volumes at once | 1. RAR | **233.3** | 82.9 | **136.2** | 75.1 | 257 → 213 | 203 → 203 | 1008 → 1008 |
| three sets with small windows at once | 1. RAR | **219.9** | 77.6 | **151.0** | 70.3 | 259 → 213 | 203 → 203 | 1008 → 1008 |
| a long job file and two sets with long paths at once | 1. RAR | **159.4** | 109.8 | **160.6** | 110.9 | 24389 → 24357 | 4676 → 4684 | 792 → 826 |
| two small windows at once with an SFV file | 1. RAR | **151.0** | 69.2 | 115.2 | 69.3 | 95 → 81 | 90 → 90 | 504 → 504 |
| two small windows at once with an SFV file that has to read them | 1. RAR | **151.1** | 69.2 | 113.2 | 69.5 | 95 → 81 | 104 → 104 | 755 → 755 |
| two sets of volumes at once with an SFV file | 1. RAR | **130.0** | 76.1 | **132.9** | 79.9 | 95 → 83 | 102 → 102 | 378 → 378 |
| two sets of volumes at once with an SFV file that has to read them | 1. RAR | **143.4** | 76.4 | **135.4** | 80.5 | 95 → 83 | 110 → 110 | 567 → 567 |
| a slow download with a long job file and two sets with long paths at once | 1. RAR | **173.6** | 108.8 | **147.9** | 108.2 | 24389 → 24357 | 4629 → 4636 | 792 → 826 |

**Variation.** The order in which uploads, reads and articles arrive differs from run to run, and so does the memory. The worst job now, "a long job file and many volumes", needed 117.7 to 120.0 MB in this run and 10 more. An earlier build of this change, `e0e6bb5a`, needed 119.6 to 123.7 MB in 10 runs. Its low and high ends are about one buffer of 4 MiB apart, which either finds room in memory that is already claimed or doesn't. All of these runs are in `repeats.json`.

The jobs "before" ran on a virtual machine with 4 cores, and those "now" on a server with 32. Repeats and speed were measured for both versions on that server.

RAR archives in these jobs now hold data that differs from block to block, so numbers of #335 were measured again and differ a little from the ones in its description.

## Speed

Seconds from submitting a job to its end, as the median and range of 5 turns that alternate between the versions. Processor time covers the whole run, with building and checking the files. R2 is local and answers at once unless the job says otherwise, so the processor is the limit. This shows what the change costs in work and not how fast Cloudflare is.

| Job | Before | After | Processor time before | After | R2 writes | R2 reads |
|---|---|---|---|---|---|---|
| 600 MB in six files, three lanes | 16.2 s (14.4 to 17.4) | 13.1 s (12.2 to 14.9) | 38.5 s (35.5 to 48.1) | 28.4 s (26.4 to 30.2) | 123 → 123 | 20 → 20 |
| 600 MB in six files, three lanes, R2 confirms after 250 ms | 25.4 s (23.9 to 30.2) | 21.9 s (21.5 to 28.5) | 43.1 s (37.6 to 50.0) | 29.5 s (27.7 to 42.1) | 123 → 123 | 20 → 20 |
| 600 MB in six files, one lane | 14.2 s (13.5 to 15.3) | 12.9 s (12.7 to 13.9) | 31.9 s (28.7 to 35.8) | 24.4 s (22.8 to 27.3) | 123 → 123 | 26 → 26 |
| two RAR5 archives at once, three lanes | 23.9 s (22.9 to 25.9) | 17.2 s (17.0 to 17.5) | 23.1 s (22.9 to 27.7) | 18.5 s (18.1 to 18.8) | 91 → 77 | 84 → 84 |
| three sets of volumes at once, three lanes | 50.1 s (48.9 to 56.6) | 40.0 s (38.6 to 49.3) | 46.2 s (44.4 to 50.1) | 37.6 s (36.5 to 42.0) | 257 → 213 | 203 → 203 |

## Fuzzer

MB for the decoder and storage buffers, for the worst archive of a family followed by the worst large one.

| Family | `main`, seed 1 | `main`, seed 2 | #335, worst of three searches | Now, the archives of all five | Now, a new search |
|---|---|---|---|---|---|
| 7z with LZMA | 185.7 | 209.8 | 110.1 | 110.2 | 109.2 |
| 7z with many coders | 257.7 | 192.0 | 107.0 | 106.4 | 105.0 |
| 7z with PPMd | 207.2 | 205.5 | 106.6 | 106.6 | 103.4 |
| 7z with large headers | 191.4 | 217.6 | 113.8 | 109.6 | 110.5 |
| RAR5 | 188.2 | 186.6 | 110.2 | 110.3 | 109.7 |
| RAR4 | 225.8 | 234.4 | 109.6 | 109.6 | 108.5 |
| RAR with many files and long paths | 214.8 | 206.8 | 113.2 | 113.3 | 113.7 |
| ZIP | 183.7 | 199.4 | 106.8 | 106.8 | 106.6 |
| TAR | 202.6 | 202.6 | 106.8 | 106.6 | 106.6 |
| NZB bundles at upload | 178.8 | 182.3 | 108.3 | 108.3 | 108.7 |
| Two or three archives in a row | 206.8 | 201.6 | 116.9 | 117.0 | 105.0 |
| RAR with growing windows | 265.9 | 265.1 | 110.4 | 106.2 | 109.4 |
| RAR5 in slices or during the download | 178.6 | 178.9 | 105.1 | 105.2 | 105.7 |
| The worst of all families in one isolate | 257.6 | 242.9 | 111.0 | 111.0 | 110.8 |
| Archives tried | 2,787 | 4,034 | 16,705 | | 4,947 |

Each family of a new search ran for 75 seconds, and those of the third #335 search for 240 seconds. One family ran at a time. Two tries of the new search ended without a result. Node crashed in one, and the other found a plan that the fuzzer couldn't check, which is fixed.

## What went wrong

WebAssembly memory never shrinks. A new window doesn't fit in the space of the one before it when another buffer sits behind that space, so memory grew for both.

#335 fixed these, by what they cost.

1. **Windows that grow.** LZMA doubled its window as it filled, and RAR allocated a larger window before it freed the old one. RAR4 did the same with PPMd arenas.
2. **Space that is split.** Upload parts and windows took each other's space. An isolate ended up with room for several of each.
3. **Reads and uploads that ignore how full the isolate is.** Up to two parts of 16 MiB sat in JavaScript next to a full window.
4. **Thousands of long paths.** Up to ten copies of each path were held at once.
5. **Lists and coders that declare more than they use.** A 7z header could declare 64 coders of 6 MiB each, or lists that take 200 times their size in the file.
6. **RAR5 in slices.** The unfinished part of an output, up to 32 MiB, was read back as one JavaScript buffer.

#334 had these.

7. **Every part was held twice while it was uploaded.** Once in WebAssembly and once in JavaScript, 16 MiB each. Three lanes and two unpacks each did that in the same isolate.
8. **Nine article reads with a buffer of 2 MiB each.**
9. **Room for a whole part that most isolates never use.** 16 MiB was set aside with the first window.

## What changed

- R2 gets each part as a stream of known length while it is produced. That covers unpacked files, joined parts, repaired blocks, published files and downloads. Chunks below 256 KiB are gathered first, because each one costs a trip through JavaScript. S3 needs whole parts and keeps its buffers.
- A lane sends each article on as it arrives. It never waits for another lane or for an unpack, and it reads the next part while R2 confirms the last one.
- A download that starts paused or with a limit below 1 MiB/s still collects a part before its upload begins, because R2 may give up an upload that waits. It holds one part and no copy.
- Lanes read articles through buffers of 256 KiB.
- Large buffers of the archive module live in two regions. Windows and reads have 52 MiB. Whole parts have 16 MiB, claimed when the first one comes.
- #335 also gave windows their real size at once, cut reads of compressed RAR and 7z archives to 4 MiB, held each path once and streamed the SFV check.

## What it costs

- No job here sends more than one additional write or eight additional reads to R2, and about half send fewer writes. Two jobs with thousands of long paths read 826 MB instead of 792 MB.
- The upload of a downloaded part now stays open for as long as its articles take to arrive. If it fails, the step reads that part again from Usenet, as it did before.
- An isolate still reserves about 55 MB with its first large buffer. A plain download of 600 MB needs at most 68.5 MB, instead of 118.8 MB.
- From #335, compressed RAR and 7z archives take about three times as many R2 reads as on `main`, 29 instead of 10 for 100 MB.
- From #335, RAR5 archives with blocks above 512 KiB decode about 2.8 times slower. Blocks up to 128 KiB, which RAR writes unless it is told otherwise, don't.
- From #335, 7z archives that declare more than 16,384 files, streams or blocks are refused earlier. The Worker already refused archives with more than 4,096 files.

## What this doesn't prove

- **Placement.** workerd runs every Durable Object in one isolate, so these numbers are for three lanes, the Workflow and the decoder together. Whether Cloudflare does that is not known. Fewer of them in one isolate need less.
- **Accounting.** workerd doesn't enforce the limit, so these are measured sizes. Cloudflare may count memory differently. A stream counts here with the chunk that is on its way. What the runtime keeps outside the isolate's heap is not visible.
- **How long R2 waits.** Cloudflare doesn't say when R2 gives up an upload that gets no bytes. A dropped one is read again, which the tests do by refusing a part.
- **Pausing during a download step.** The local Workflow engine fails such a job, before and after this change. That is [#336](https://github.com/TogetherWeOwn/orvyn/issues/336).
- **Every archive.** A search tries thousands of archives, not all of them.

## How memory is counted

- **Fuzzer.** The decoder and storage crates run in a driver module. The number is the most WebAssembly memory and JavaScript buffers in flight at one moment. The rest of the Worker needs about 9 MB, so the line is 118.8 MB.
- **Built Workers.** The Workers run in local workerd as `build-workers.sh` built them. A small module around them sees every WebAssembly memory and every buffer in a request, a response, a stream or a storage call, and counts each once. V8's garbage collection trace gives the live JavaScript heap and the time of each sample. Garbage that V8 hasn't collected yet isn't counted.
- **Upper bound and moment.** `total` in the results adds the most heap to the most of everything else, even when they happen at different times. The limit is checked against it. `atOnce` and `phases` hold one moment each, with the steps and storage calls that ran then and the heap sample nearest to it.
- **Outputs.** Each file below the output prefix of the job has to match its publication record, its expected path with the archive's folder, and the SHA-256 of what the archive was built from. The SFV file counts as an output. The Worker's own copy of the job file, `_indexes/<job>.nzb`, is listed as internal.

## Run it again

Needs Linux with a systemd user session, `flock`, `git`, Node 24, wrangler 4.169.0, worker-build 0.9.0 and the `7z` executable, here 7-Zip 23.01.

The searches can take a lot of memory, so [`bounds.mjs`](harness/bounds.mjs) limits every script that decodes: `fuzz.mjs`, `job.mjs` and `speed.mjs`. `matrix.mjs` and `throughput.mjs` run `job.mjs`. Nothing runs when the limits can't be set.

- A script starts itself again in a systemd scope with `MemoryMax=16G` and `MemorySwapMax=0`, which covers all its processes. All scopes share a slice with 24 GiB of memory and 1 GiB of swap.
- One lock in the temporary folder covers all runs, so one job or one family runs at a time.
- A result file of `matrix.mjs` belongs to one commit, its built Workers, one set of jobs, one harness and one group of settings. With anything else it refuses to go on, so take a new file. It writes a group only when every archive in it completed with the right files.

```sh
git worktree add --detach /tmp/before 25520248
git worktree add --detach /tmp/now a8669743
export WRANGLER=<path>
# Run .github/scripts/build-workers.sh in both, from a clean checkout.
cd docs/evidence/worker-memory/harness

# Every job, with three lanes and with one. A run that stopped goes on in its own file.
for lanes in 3 1; do
  CHECKOUT=/tmp/before node matrix.mjs ../cases.json before-$lanes.json $lanes
  CHECKOUT=/tmp/now node matrix.mjs ../cases.json now-$lanes.json $lanes
done
node compare.mjs ../cases.json before-3.json now-3.json before-1.json now-1.json

# One job, and the speed of both.
CHECKOUT=/tmp/now node job.mjs ../cases.json "two small windows at once"
node throughput.mjs /tmp/before /tmp/now ../cases.json throughput.json 5

# Fuzzer. A replay gives the same numbers each time. A search tries as many archives as fit in its time.
./build.sh /tmp/driver
export DRIVER=/tmp/driver/driver
node --experimental-wasm-jspi fuzz.mjs --replay ../results/before-1.json
node --experimental-wasm-jspi fuzz.mjs search.json 75 1
```

[`results/`](results) holds the rows of every table. `jobs-*.json` are the jobs of the tables with every job, `merged-*.json` are the four groups measured after the merge, `repeats.json` has more runs of the worst one, `throughput.json` is the speed table, `workers.json` is #335's own table with `main`, and `before-*.json` and `after-*.json` are the searches, of which `after-4.json` is the new one. `replay-*.txt` are the logs of the earlier searches' archives run again on this code. Archives are described as plans, and `build.mjs` turns a plan into bytes.

Node 24 can crash with `Check failed: jit_page_` during a long search. The fuzzer then starts that family again, at most four times. After any other crash it ends without a result file.
