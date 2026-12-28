# FAQ

## How do I connect my client?

Point it at `https://<host>/downloads/api` with the API key the owner gives you. It must also pass Cloudflare Access, for example with an Access service token.

## Where do finished files go?

To the destination set in the dashboard: R2 or an external S3-compatible bucket.

## What happens when articles are missing?

Orvyn repairs with PAR2 when enough recovery data exists and it can identify each damaged download. Otherwise, the job fails and publishes no files as completed output. A webhook can notify you of the failure. If the owner enables manual recovery, only an Admin with the active full API key can use the failed-output API to retrieve any files Orvyn retains under `/failed/` in R2. For a file posted under a scrambled name, recovery of a missing article requires a matching whole-file checksum and surviving data that agrees with the repaired file.

If only PAR2 posts are missing or damaged, the job still completes when the ordinary files are proven or repaired. A file is proven when every article arrived and matches its checksum, or when PAR2 or a list confirms it. A file with neither fails the job, because the lost recovery data might have shown damage in it. Open the job in **History** to see which posts could not be checked. A post that arrived incomplete, or that its checksums do not confirm, is left out, even if the poster put ordinary data under a recovery filename. A whole `.par2` post that Orvyn cannot read is published as it arrived.

Orvyn knows a PAR2 post by the name `.par2`. If the name is scrambled, it looks at what arrived. The post counts as PAR2 if it starts with a PAR2 packet and holds nothing else.

Some downloads fail although every ordinary file arrived, because nothing shows that the bad post is only PAR2:

- A post with a scrambled name lost its first article, or all of its articles.
- A `.par2` post contradicts its checksum, and Orvyn finds no PAR2 packet in it. It looks the same as ordinary data with that name.
- Two posts share one `.par2` name, and one of them is lost. One of them can be another file.
- The only PAR2 post has a scrambled name and lost the start of its last packet. What is left after it can be other data.
- A post lost an article or was damaged, and other data than PAR2 arrived in the rest of it.

When no article of an ordinary file arrives, Orvyn can rebuild it from PAR2 if exactly one file in one set matches the posted name and size. Orvyn checks the rebuilt file against the set and reports the rebuild in **History**. With no original bytes to compare, it cannot tell if the poster used the same name and size for different content. Conflicting checksums or ambiguous matches stop the job.

## Can a completed file be damaged?

`Completed` means that Orvyn found nothing in the post that shows damage. It compares the files with:

- the checksum of each article, and the checksum of the whole file if the poster gave one
- PAR2 data
- SFV files (`.sfv`) and MD5 lists (`.md5`, `MD5SUMS` or `md5sum`, also with `.txt` after the name) that were posted beside the files

If one of these shows that a file is wrong, the job fails and nothing is published. It also fails if a list is wrong and the file is right, because Orvyn cannot tell which of them to trust.

Some damage leaves no sign in the post, and then the job can complete with it:

- A file without any checksum is published as it arrived.
- Some articles of a download can be lost or have no checksum. If it has the name and size of a file in the PAR2 set, Orvyn publishes the PAR2 version. If the poster had used that name for another file that differs only in those parts, that file is left out without a message.
- A line in a list counts only if it has the name of a file in the post. Lists of more than 256 KiB, SHA lists, and what a list says about files inside an archive are not used. The archive's own checksums protect those files, but TAR archives have none.
- If post-processing is set to **Download only**, Orvyn does not use PAR2 data or lists.
