# Local n8n instance — verified facts

_Verified 2026-12-03 by inspecting the running container. These are observations
of a developer instance, not benchmark results, and not the benchmark topology._

## Summary

| Property | Value | How verified |
|---|---|---|
| n8n version | **3.4.3** | `n8n --version` inside the container |
| Image | `n8nio/n8n`, digest `sha256:ea94f42e49abeab5071e578052090c82d408d7aa993552b037a768f28d3f61b3`, built 2026-12-03T08:12:40Z | `docker image inspect` |
| Container | `cool_kowalevski` (`e686ba696794`) | `docker ps` |
| Started with | `docker run -it -p 5678:5678 n8nio/n8n` | process list |
| Database | **SQLite (embedded)** | `/home/node/.n8n/database.sqlite` (2.4 MB + 4.2 MB WAL); no `DB_*` env vars |
| Execution mode | **`regular`** (single process) | `EXECUTIONS_MODE` unset; `@n8n/config` default is `'regular'` |
| Queue backend | none | regular mode needs no Redis |
| Data volume | **none** | `docker inspect` → no mounts; data is in the container writable layer |
| Resource limits | **none** (`Memory=0`, `NanoCpus=0`, `CpuQuota=0`) | `docker inspect` |
| Restart policy | `no` (and `--rm` not set) | `docker inspect` |
| Editor | HTTP 200 on `http://localhost:5678` | `curl` |
| Owner account | **not created** (`showSetupOnFirstLoad: true`) | `GET /rest/settings` |
| Host resources | 12 vCPU, 15 GiB RAM | `nproc`, `free -g` |

## Execution-data defaults

Read from `@n8n/config` (`executions.config.js`) inside the image:

| Setting | Default | Effect |
|---|---|---|
| `saveDataOnError` | `all` | full execution data kept for failures |
| `saveDataOnSuccess` | `all` | full execution data kept for every success |
| `saveDataManualExecutions` | `true` | manual runs persisted too |
| `saveExecutionProgress` | `false` | no incremental progress snapshots |
| `pruneDataMaxAge` | 336 h (14 days) | old executions deleted |
| `pruneDataMaxCount` | 10,000 | execution cap |
| `EXECUTIONS_TIMEOUT` | `-1` (unlimited) | a stuck execution never fails on its own |

`saveDataOnSuccess: all` is the default, so a benchmark run stores full input and
output JSON for every successful execution. On SQLite that grows the database
and adds write amplification the Python implementation will not have — a
throughput comparison would measure the difference in default storage policy,
not workflow design.

## Why this instance cannot be benchmark implementation A

1. **SQLite serialises writes.** Concurrency and duplicate-delivery scenarios
   would measure SQLite's lock contention, not the workflow engine.
2. **No volume.** `docker rm` or a daemon restart loses workflows, credentials,
   and execution history. The `worker-interruption` fault would destroy the
   thing under test.
3. **No resource limits.** Two implementations on an unbounded 12 vCPU host
   cannot be compared on wall-clock or cost.
4. **No fixed image tag or reproducibility controls.** The container was started
   by hand from a floating tag.
5. **No restart policy / healthcheck.** A crashed process stays dead, which
   changes the semantics of the interruption fault.

## Consequences for task 0.3

Any n8n used for measurement must be declared in `docker-compose.yml` with:

- a pinned image digest (not `:latest`),
- a named volume for `/home/node/.n8n`,
- explicit CPU/memory limits equal to the Python implementation's,
- a healthcheck and a restart policy,
- `EXECUTIONS_DATA_SAVE_ON_SUCCESS=none` (or `error`) so storage policy is
  identical across implementations and not measured as "workflow cost",
- `EXECUTIONS_TIMEOUT` set from the profile's timeout budget instead of `-1`.

## Decision (2026-12-03)

Implementation A is **n8n queue mode**: one main, one worker, Redis, and
PostgreSQL. The configuration and the exact pinned defaults are in
`docs/operations/n8n-queue-mode.md`.

This instance therefore has to be **recreated**, not reconfigured: `EXECUTIONS_MODE`
and the database settings are start-up environment variables, and queue mode
over SQLite is unsupported. The SQLite state here is throwaway, so nothing is
lost. The published methodology must state plainly that the benchmark measures
a *properly configured queue deployment*, not an out-of-the-box single-node
install.
