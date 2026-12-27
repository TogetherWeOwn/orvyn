# FAQ

## How do I connect my client?

Point it at `https://<host>/downloads/api` with the API key the owner gives you. It must also pass Cloudflare Access, for example with an Access service token.

## Where do finished files go?

To the destination set in the dashboard: R2 or an external S3-compatible bucket.

## What happens when articles are missing?

Orvyn repairs with PAR2 when enough recovery data exists and it can identify each damaged download. Otherwise, the job fails and publishes no files as completed output. A webhook can notify you of the failure. If the owner enables manual recovery, only an Admin with the active full API key can use the failed-output API to retrieve any files Orvyn retains under `/failed/` in R2.
