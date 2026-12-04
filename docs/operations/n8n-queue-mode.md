# n8n queue mode — pinned configuration and guarantees

_Decision date: 2026-12-03. Applies to benchmark implementation A._

Source of every default below: n8n's own documentation, fetched 2026-12-03.

- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/scaling/enable-queue-mode.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/basic-configuration/use-environment-variables/queue-mode.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/basic-configuration/use-environment-variables/executions.md>
- <https://docs.n8n.io/deploy/host-n8n/configure-n8n/choose-n8ns-database.md>

## Frozen capability matrix

Verified 2026-12-03 against the deployed stack
(`docs/operations/queue-mode-verification.md`). This table is the contract the
benchmark reports against; do not upgrade a "not provided" row into a "verified"
one without a new experiment.

| Capability | n8n 3.4.3 queue mode |
|---|---|
| PostgreSQL persistence | **Verified** |
| Redis-backed dispatch | **Verified** |
| Queue waiting while worker stopped | **Verified** |
| Worker readiness | **Verified** |
| Active execution recovery | **Execution marked `crashed`** |
| Automatic stalled-job retry | **Not provided in observed configuration** (`maxStalledCount: 0`) |
| Exactly-once external side effects | **Not guaranteed** |
| Intake while Redis is down | **Fails closed** (`RemoteProtocolError`; no execution, no silent accept) |
| App tier during a Redis outage | **Main and worker exit after ~12 s and are restarted by policy** |
| Bull `active` entry after a worker kill | **Persists until the lock lease + stalled check (~80–110 s)** |

Evidence for the last three rows:
`docs/operations/fault-matrix.md` (2026-12-04).

Two concepts the reports must keep separate:

- **Durable dispatch** — an accepted event survives the worker being unavailable
  and is eventually handed to a worker. n8n provides this.
- **Durable completion** — an execution interrupted mid-flight is resumed or
  retried until it terminates. n8n does not provide this.

`N8N_EXECUTIONS_QUEUE_RECOVERY_INTERVAL` is a **recovery-check interval**, not a
retry interval. It controls how often n8n looks for executions to amend, not
whether a workflow is re-run. Never describe it as a retry setting.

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
4. The lease expires. **n8n does not re-run the job** (see below): the execution
   is marked `crashed` and the Bull job is failed and removed.
5. The event is lost unless something outside n8n redelivers it.

Only the CRM's idempotency key and audit log can collapse a *replayed* write
into one business outcome. Therefore:

- The CRM service owns deduplication by business key, not the workflow engine.
- The verifier reads authoritative CRM state plus the audit log; it never
  trusts an execution status from n8n or the Python implementation.
- A `crashed` execution is not a verified outcome and not a retry.

## Verified recovery behaviour (2026-12-03)

Probe: webhook workflow → Code node sleeping 20 s; worker hard-killed
(`SIGKILL`, exit 137) 3 s into the execution; worker restarted.

| Time (UTC) | Observation |
|---|---|
| 12:40:57 | worker killed; execution 4 `running`, `finished=false` |
| 12:41:07 | worker restarted; log `Marked executions as crashed`, `[Recovery] Logs available, amended execution` |
| 12:41:07 | main log `Execution 4 ended without a completion event, resolving the wait from the DB` |
| 12:41:51 | Redis `bull:jobs:active = 1` (dead worker's lock, 60 s TTL) |
| 12:42:02 | `active = 0`; `wait = 0` |
| 12:44:45 | execution 4 still `crashed`; total execution rows still 4 — **no retry was created** |

Redis after the lease expired: job key gone, `failed=0`, `completed=0`,
`wait=0`, `active=0`.

### Mechanism (read from the pinned image)

`/usr/local/lib/node_modules/n8n/dist/scaling/scaling.service.js`:

```js
const settings = { ...this.globalConfig.queue.bull.settings, maxStalledCount: 0 };
```

`maxStalledCount: 0` is hardcoded **after** the config spread, so it cannot be
overridden by `queue.bull.settings`. Bull fails a job on its first stall;
`workflow-runner.js` converts the error to `MaxStalledCountError`, emits
`job-stalled`, and `processError` marks the execution `crashed`.

### Consequence for the benchmark

- Queue mode gives durable **intake** and **dispatch**, not durable
  **completion**. A worker crash loses the in-flight execution.
- Do **not** describe n8n as recovering from worker interruption by retrying.
  Under the `worker-interruption` fault its expected terminal state is
  `crashed`, unless a compensating mechanism is added and documented as
  workflow-level logic.
- If such a compensator is added, it must be attributed to the implementation,
  not to n8n, and the Python implementation's receipt-based redelivery must be
  described as the equivalent guarantee it is.
- This asymmetry is a benchmark finding, not a defect to hide. It is exactly
  the kind of difference the cost-per-verified-outcome metric exists to expose.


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
