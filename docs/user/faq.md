# FAQ

## How do I connect my client?

Point it at `https://<host>/downloads/api` with the API key the owner gives you. It must also pass Cloudflare Access, for example with an Access service token.

## Where do finished files go?

To the destination set in the dashboard: R2 or an external S3-compatible bucket.

## What happens when articles are missing?

Orvyn repairs with PAR2 when enough recovery data exists and it can identify each damaged download. Otherwise, the job fails and publishes no files as completed output. A webhook can notify you of the failure. If the owner enables manual recovery, only an Admin with the active full API key can use the failed-output API to retrieve any files Orvyn retains under `/failed/` in R2. For a file posted under a scrambled name, recovery of a missing article requires a matching whole-file checksum and surviving data that agrees with the repaired file.

If no article of a file listed in the NZB arrives, the job fails, even when PAR2 could rebuild that file. A damaged PAR2 volume can only be used if its articles carry a matching checksum of the whole volume. Some gaps in a volume are too large to verify even with that checksum.

## Can a completed file be damaged?

`Completed` means that Orvyn found nothing in the post that shows damage. It compares the files with:

- the checksum of each article, and the checksum of the whole file if the poster gave one
- PAR2 data
- SFV files (`.sfv`) and MD5 lists (`.md5`, `MD5SUMS` or `md5sum`, also with `.txt` after the name) that were posted beside the files

If one of these shows that a file is wrong, the job fails and nothing is published. It also fails if a list is wrong and the file is right, because Orvyn cannot tell which of them to trust.

Some damage leaves no sign in the post, and then the job can complete with it:

- A file without any checksum is published as it arrived.
- Parts of a download can be lost or have no checksum. If it has the name and size of a file in the PAR2 set, Orvyn publishes the PAR2 version. If the poster had used that name for another file that differs only in those parts, that file is left out without a message.
- A line in a list counts only if it has the name of a file in the post. Lists of more than 256 KiB, SHA lists, and what a list says about files inside an archive are not used. The archive's own checksums protect those files, but TAR archives have none.
- If post-processing is set to **Download only**, Orvyn does not use PAR2 data or lists.
