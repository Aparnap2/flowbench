# n8n queue mode — pinned configuration and guarantees

_Decision date: 2026-12-03. Applies to benchmark implementation A._

Source of every default below: n8n's own documentation, fetched 2026-12-03.

- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/scaling/enable-queue-mode.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/basic-configuration/use-environment-variables/queue-mode.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/basic-configuration/use-environment-variables/executions.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/choose-n8ns-database.md>

## Topology (MVP)

| Component | Count | Notes |
|---|---|---|
| n8n main | 1 | Editor, API, webhook intake, timers |
| n8n worker | 1 | Executes workflows, persists results |
| Redis | 1 | Bull queue, job coordination |
| PostgreSQL | 1 | n8n workflows, credentials, execution data |

No multi-main (`N8N_MULTI_MAIN_SETUP_ENABLED=false`), no autoscaling, no
Kubernetes, no additional workers. Multi-main requires an Enterprise licence
and is out of scope.

## Pinned values

| Variable | n8n default | FlowBench value | Why it differs |
|---|---|---|---|
| `EXECUTIONS_MODE` | `regular` | **`queue`** | The benchmark measures a durable async architecture. |
| `DB_TYPE` | SQLite | **`postgresdb`** | Queue mode over SQLite is not supported; SQLite would also serialise writes. |
| `QUEUE_WORKER_LOCK_DURATION` | 60000 ms | **60000** | Kept at default; recorded because recovery timing depends on it. |
| `QUEUE_WORKER_LOCK_RENEW_TIME` | 10000 ms | **10000** | Kept at default. |
| `QUEUE_WORKER_STALLED_INTERVAL` | 30000 ms | **30000** | Kept at default. |
| `N8N_EXECUTIONS_QUEUE_RECOVERY_INTERVAL` | **180 min** | **1 min** | **Deliberate deviation.** At the default, a crashed execution is not recovered for up to three hours — longer than any benchmark run, so recovery would never be observed. |
| `N8N_EXECUTIONS_QUEUE_RECOVERY_BATCH` | 100 | 100 | Kept at default. |
| `QUEUE_BULL_REDIS_TIMEOUT_THRESHOLD` | 10000 ms | 10000 | Kept at default. |
| `N8N_GRACEFUL_SHUTDOWN_TIMEOUT` | 30 s | 30 | Kept at default. |
| `EXECUTIONS_TIMEOUT` | `-1` (off) | **30 s** | A stuck execution must fail deterministically, not hang the run. |
| `EXECUTIONS_TIMEOUT_MAX` | 3600 s | **30 s** | Prevents a workflow from overriding the budget. |
| `EXECUTIONS_DATA_SAVE_ON_SUCCESS` | `all` | **`none`** | Storing full input/output for every success is a storage-policy cost the Python implementation does not have. Removing it isolates workflow cost. |
| `EXECUTIONS_DATA_SAVE_ON_ERROR` | `all` | `all` | Kept: failures must be inspectable. |
| `EXECUTIONS_DATA_SAVE_MANUAL_EXECUTIONS` | `true` | `false` | Manual editor runs are not benchmark data. |
| `N8N_CONCURRENCY_PRODUCTION_LIMIT` | `-1` | **5** | Fixed budget, matched by the worker flag. |
| worker `--concurrency` | 10 | **5** | Fixed and documented, not left at the image default. |
| `QUEUE_HEALTH_CHECK_ACTIVE` | `false` | **`true`** | Exposes `/healthz` and `/healthz/readiness` on the worker. |
| `N8N_REDIS_KEY_PREFIX` | `n8n` | `flowbench` | Isolates this deployment's keys from anything else sharing Redis. |
| `N8N_ENCRYPTION_KEY` | auto-generated | **fixed, shared** | Main and worker must decrypt the same credentials. |

## Redis durability

`redis:7-alpine` (7.4.8) with:

```
--appendonly yes --appendfsync everysec --save ""
```

AOF is the single persistence mechanism. **A hard Redis kill can lose up to one
second of acknowledged writes.** That is a property of the configuration, not a
bug, and the Redis-interruption fault must report it rather than assume zero
loss. RDB snapshots are disabled so there is only one durability story.

## What queue mode does *not* give you

Queue mode provides worker leases, lease renewal, stalled-job detection, and
recovery of queued executions. It does **not** provide exactly-once external
side effects.

The sequence that breaks naive assumptions:

1. Worker picks up execution `E`.
2. Workflow creates the CRM record and the CRM commits.
3. Worker dies before acknowledging the job to Redis.
4. The lease expires; the job is treated as stalled and re-run.
5. The retried workflow attempts the CRM write again.

Only the CRM's idempotency key and audit log can collapse steps 2 and 5 into one
business outcome. Therefore:

- The CRM service owns deduplication by business key, not the workflow engine.
- The verifier reads authoritative CRM state plus the audit log; it never
  trusts an execution status from n8n or the Python implementation.
- "Stalled job reprocessed" is recorded as a recovery event, not as a second
  outcome.

## Recreating the running instance

The hand-started container (`n8nio/n8n`, SQLite, `regular`) cannot be switched
in place: `EXECUTIONS_MODE` and the database settings are read at start-up.
Switching requires recreating it against the `n8n` database created by
`db/init/01-n8n-database.sh`. Its SQLite state is throwaway, so no benchmark
data is lost.

## Fairness requirement for implementation B

The Python implementation must have an equivalent separation between event
intake and asynchronous processing. The comparison is between business
guarantees (durable intake, bounded retry, idempotent side effects, verified
outcome), not between identical internal architectures. Its infrastructure
cost must include its own queue/broker and worker process, just as n8n's
includes Redis, main, and worker.
