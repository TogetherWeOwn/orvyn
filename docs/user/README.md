# Orvyn guide

Orvyn is a private download service run by its owner. Open the dashboard on the host the owner gives you (under `/downloads/`), signed in through Cloudflare Access.

## Connecting a client

Point a `*arr`-compatible client at `https://<host>/downloads/api` with the API key the owner gives you. The client must also pass Cloudflare Access, for example with an Access service token.

## Where files go

Finished downloads go to the destination set in the dashboard: R2 or an external S3-compatible bucket.
