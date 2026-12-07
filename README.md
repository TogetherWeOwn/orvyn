# Orvyn

A private, pure-Rust Usenet download service on Cloudflare Workers. It fetches and decodes NNTP articles, repairs with PAR2, unpacks RAR, 7z and ZIP archives, and stores the result in R2 or an external S3 bucket. A web dashboard and a `*arr`-compatible API sit in front, behind Cloudflare Access and an API key.

The display name comes from `APP_NAME`. Code and payloads never hardcode it.


## Documentation

- [Guide](./docs/user/README.md)
- [Architecture](./docs/internals/01_architecture.md)
- [Control Worker runbook](./docs/operations/01_control-worker.md)
- [Release runbook](./docs/operations/03_release.md)

[All docs](./docs/README.md) has the full list.

## Contributing

We have limited review capacity. Small, focused fixes are the most likely to be merged. Features need an approved discussion first.

- Read [CONTRIBUTING.md](./CONTRIBUTING.md) before you report a bug or open a pull request.
- Put feature requests in [Ideas](https://github.com/TogetherWeOwn/orvyn/discussions/categories/ideas).
- Build from source with the [development runbook](./docs/operations/00_development.md#first-checkout). The [architecture overview](./docs/internals/01_architecture.md) explains how it works.

## Licence

Copyright (c) 2026 TWO Gaming LLC. All rights reserved. No licence is granted; see [LICENSE](./LICENSE).
