# Submit a paused NZB

A client can put a download in the queue for review before it starts.

## Sub-features

- `addfile` submits an NZB in the `tv` category.
- `paused` holds the new job until the client releases it.

## How to get to it (user POV)

Point the client at `/api` or `/fixture/downloads/api`. Send an NZB with priority `-2`.

## Driving it with workerd-smoke.sh

Preconditions:

- Both paths pass the doctor. The run supplies the `tv` category and fixture providers.

- **Submit.** Run `bash ops/workerd-smoke.sh --built client`. It posts `mode=addfile` with `cat=tv&priority=-2&pp=0` for `plain.nzb` at root and `feed-sized.nzb` under the base path.
- **Confirm.** Match the returned ID to the `mode=queue` readback. The `addfile` lines must show `plain Paused` and `feed-sized Paused`.

## Gotchas

Without priority `-2`, a small download can finish before the client reads the queue.
