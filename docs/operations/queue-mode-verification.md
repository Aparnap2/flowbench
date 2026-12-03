# Queue-mode deployment proof

_Executed 2026-12-03 against the Compose stack on this machine. Commands and
observed output, not a summary of intent._

## Stack under test

| Service | Image | Version | Host port |
|---|---|---|---|
| `flowbench-n8n-main` | `n8nio/n8n:3.4.3` | 3.4.3 | `127.0.0.1:5678` |
| `flowbench-n8n-worker` | `n8nio/n8n:3.4.3` | 3.4.3 | none |
| `flowbench-postgres` | `postgres:17-alpine` | 17.12 | `127.0.0.1:5433` |
| `flowbench-redis` | `redis:7-alpine` | 7.4.8 | `127.0.0.1:6380` |

The previously hand-started `docker run -it n8nio/n8n` container (SQLite,
regular mode) was removed before this run. Nothing else was recreated.

## Required checks

| Check | Result | Evidence |
|---|---|---|
| PostgreSQL, not SQLite | **PASS** | `pg_stat_activity` shows two `n8n` clients (`10.0.2.4`, `10.0.2.5`), 196 tables in DB `n8n`; `/home/node/.n8n` contains no `database.sqlite` |
| `EXECUTIONS_MODE=queue` | **PASS** | `printenv EXECUTIONS_MODE` → `queue`; `DB_TYPE` → `postgresdb` |
| Redis connected (main + worker) | **PASS** | main log `Enqueued execution 4 (job 4)`; worker log `Queue: jobs`, `Worker started execution 4 (job 4)`; `bull:jobs:*` keys present |
| Worker readiness healthy | **PASS** | `/healthz/readiness` returns 200; Compose health `healthy` |
| Actual queued workflow completes | **PASS** | see "Execution proof" below |
| Execution state survives restart | **PASS** | see "Restart proof" below |
| Recovery configuration | **PASS** | `N8N_EXECUTIONS_QUEUE_RECOVERY_INTERVAL=1`, lock `60000`, renew `10000`, stalled `30000` visible in container env |
| Recovery behaviour | **VERIFIED — and not what was assumed** | execution marked `crashed`, never retried; see `n8n-queue-mode.md` |
| Resource limits | **PASS** | main/worker each `mem=1073741824`, `nanocpus=1000000000`; postgres 1 GiB/1 CPU; redis 256 MiB/0.5 CPU |

## Execution proof

Workflow `flowbench-queue-probe`: Webhook → NoOp, published via
`n8n publish:workflow`. POST to `/webhook/flowbench-queue-probe`.

```
execution 1 | webhook | success | finished=t | started 12:38:13.474 | stopped 12:38:13.511
```

Worker log:

```
Worker started execution 1 (job 1)
Worker finished execution 1 (job 1)
```

### The queue is real, not decorative

Worker stopped, webhook posted again:

```
execution 2 | webhook | new | finished=f
bull:jobs:wait = 1
bull:jobs:2    (payload present)
```

Worker started:

```
execution 2 | webhook | success | finished=t | 12:39:10.911 -> 12:39:10.941
bull:jobs:wait = 0
Worker started execution 2 (job 2)
Worker finished execution 2 (job 2)
```

This is the decisive evidence: with no worker, the execution exists and waits in
Redis; it only completes once a worker consumes it.

## Restart proof

`docker restart flowbench-n8n-main`, then:

- execution history intact: 2 rows, both `success`
- workflow still present and `active=t`
- no `database.sqlite` created in the new container
- post-restart webhook: `HTTP 200`, execution 3 `success` / `finished=t`

## What this proof does *not* claim

- It does not claim n8n retries crashed executions. It does not.
- It does not claim exactly-once side effects.
- It does not test CRM idempotency or enrichment faults — that is the fault
  matrix, deliberately deferred to the next iteration.
- The two probe workflows (`flowbench-queue-probe`, `flowbench-queue-slow`) are
  development fixtures in the n8n database, not benchmark scenarios.
