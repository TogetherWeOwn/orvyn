# FAQ

## How do I connect my client?

Point it at `https://<host>/downloads/api` with the API key the owner gives you. It must also pass Cloudflare Access, for example with an Access service token.

## Where do finished files go?

To the destination set in the dashboard: R2 or an external S3-compatible bucket.

## What happens when articles are missing?

Orvyn repairs with PAR2 when enough recovery data exists and it can identify each damaged download. If it cannot, the job ends as failed without publishing any files, and a webhook can tell you.
