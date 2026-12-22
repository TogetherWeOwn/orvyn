# Orvyn verification map

Use the [launch and doctor steps](../SKILL.md#launch) first. Run `bash ops/workerd-smoke.sh --built client` once for the whole map. Each command starts with empty storage, so keep the steps in one run.

| Feature | Evidence in `client.log` |
| --- | --- |
| [Submit a paused NZB](submit.md) | `addfile` returns a job that appears paused in the queue. A raw NZB body also works. |
| [Edit and resume a job](queue.md) | `rename` preserves the pause. `resume` publishes the expected bytes. |
| [Archive and restore history](history.md) | `archive`, `restore` and an import acknowledgment move the record without changing its file. |

Check both `/api` and `/fixture/downloads/api` for every row. The submissions must have distinct IDs. Follow each ID through its own queue and history results. Archiving the second job must leave the first in ordinary history with its file intact. If a prerequisite or entry point fails, record the command, path and missing state. Leave later steps unverified.
