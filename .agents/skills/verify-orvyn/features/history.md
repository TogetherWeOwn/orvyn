# Archive and restore history

A client can hide a finished job from ordinary history and bring it back without losing the download.

## Sub-features

- `archive` moves the record into archived history.
- `restore` returns the record to ordinary history with its file intact.

## How to get to it (user POV)

Open `mode=history` at `/api` or `/fixture/downloads/api`. Archive the completed job by ID. Open archived history with `archive=1` to restore it.

## Driving it with workerd-smoke.sh

Preconditions:

- [Resume](queue.md) produced a completed job and a verified file at each path.

- **Archive.** Run `bash ops/workerd-smoke.sh --built client`. After `mode=history&name=archive`, require `archived only` for each ID. The ordinary query must be empty for that ID.
- **Restore.** After `mode=history&name=restore`, require the ID only in ordinary history with status `Completed`. Match its path to the `resume` line and require `unchanged ETag` on the destination object.

## Gotchas

Use `archive` for a reversible move. `delete` removes the record and can also remove the file.
