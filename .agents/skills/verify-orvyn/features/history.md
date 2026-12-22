# Archive and restore history

A client can hide a finished job from ordinary history and bring it back without losing the download.

## Sub-features

- `archive` moves the record into archived history.
- `restore` returns the record to ordinary history with its file intact.
- An import acknowledgment archives a completed job and keeps its file. Client apps send it after each import, as a GET `delete` for one job with `archive=1`.

## How to get to it (user POV)

Open `mode=history` at `/api` or `/fixture/downloads/api`. Archive the completed job by ID. Open archived history with `archive=1` to restore it.

## Driving it with workerd-smoke.sh

Preconditions:

- [Resume](queue.md) produced a completed job and a verified file at each path.

- **Archive.** Run `bash ops/workerd-smoke.sh --built client`. After `mode=history&name=archive`, require `archived only` for each ID. The ordinary query must be empty for that ID.
- **Restore.** After `mode=history&name=restore`, require the ID only in ordinary history with status `Completed`. Match its path to the `resume` line and require `unchanged ETag` on the destination object.
- **Acknowledge an import.** After a GET `mode=history&name=delete&archive=1`, require `archived once, restored with unchanged ETag` for each ID. Check both `del_files=0` and `del_files=1`.
- **Delete.** Require `explicit deletion restricted to the completed job`. A POST `delete` with `archive=0&del_files=1` must remove the first job and its file and leave the second job intact.

## Gotchas

Use `archive` for a reversible move. Any `delete` other than an import acknowledgment removes the record, and `del_files=1` also removes the file. An import acknowledgment does not change a failed job.
