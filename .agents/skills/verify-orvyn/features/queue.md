# Edit and resume a job

A client can rename a held job and resume it. The new name determines its destination folder.

## Sub-features

- `rename` changes the name while the job stays paused.
- `resume` releases the job and delivers the file.

## How to get to it (user POV)

Select the paused job by ID in `mode=queue` at `/api` or `/fixture/downloads/api`. Rename it, then resume it.

## Driving it with workerd-smoke.sh

Preconditions:

- [Submission](submit.md) produced a paused job at each path.

- **Rename.** Run `bash ops/workerd-smoke.sh --built client`. After `mode=queue&name=rename`, the queue must show `Edited-plain` or `Edited-feed-sized` on the same paused ID.
- **Resume.** After `mode=queue&name=resume`, require the ID to leave the queue and reach `Completed` in history. Check the reported folder under `/media/incoming/tv` for the edited name and ID.
- **Check delivery.** Require `bytes verified` for `plain.txt` at root and `sized.txt` under the base path. The smoke compares each completed object with its source bytes.

## Gotchas

A successful resume response only acknowledges the command. A timeout, failed job or missing object fails the journey.
