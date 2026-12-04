# Queue-mode fault matrix (native n8n 3.4.3)

_First run 2026-12-04. Sample report:
`reports/samples/queue-fault-matrix-2026-12-04.json`._

## Scope: mechanism probes, not the benchmark workload

These experiments inject faults into the **native** n8n queue deployment and
record what the stack does. They answer "what does the engine guarantee?", which
must be known before a benchmark can claim anything about cost per verified
outcome.

They are not benchmark runs:

- no benchmark dataset, no enrichment, no CRM contract;
- **no business outcome** is measured (the CRM simulator and independent
  verifier do not exist yet);
- no cost figures, no implementation comparison, no statistical claim.

Keeping the native baseline unmodified is deliberate (D54). A compensating
recovery workflow would hide the engine's actual guarantees, so it is a separate
future experiment (A native, B native + compensator, C Python), never a silent
replacement for A.

## Probe definitions

Four tiny workflows isolate one property each. `PROBE_VERSION` is part of every
name, so changing a definition cannot silently reuse a stale workflow.

| Probe | Shape | Isolates |
|---|---|---|
| `fbprobe-fast-v1` | Webhook → NoOp | intake only |
| `fbprobe-sink-v1` | Webhook → Postgres insert → NoOp | intake + durable write |
| `fbprobe-hold-v1` | Webhook → Code (20 s hold) → NoOp | in-flight execution |
| `fbprobe-sink-hold-v1` | Webhook → Postgres insert → Code (20 s hold) → NoOp | write committed, completion pending |

The "durable write" is a row in `probe.side_effect_attempt` in the n8n database.
It is a **stand-in** for the CRM, not the CRM contract. `exactly_once` in a
report means "one probe row", never "one CRM record".

## Observation model (D55)

Every observation records three dimensions, and a missing dimension is
`not_measured` rather than inferred:

| Dimension | Field | Meaning |
|---|---|---|
| Execution | `execution_outcome` | `success` / `failed` / `crashed` / `canceled` / `pending` / `unresolved` |
| Business | `business_outcome` | always `not_measured` here |
| Operational | `recovery_seconds`, `queue_settle_seconds`, `retry_attempts`, restart counts | time and intervention |

`recovery_seconds` is fault injection → terminal execution state, so it
includes whatever remained of the probe's 20 s hold. It is **not** a
service-recovery measure.

## Results

Environment at the time of the run: `n8nio/n8n:3.4.3` main + worker (queue mode,
concurrency 5), `postgres:17-alpine`, `redis:7-alpine` with AOF `everysec`,
`QUEUE_WORKER_LOCK_DURATION=60000`, `QUEUE_WORKER_STALLED_INTERVAL=30000`.

### 1. Worker interruption — `SIGKILL` during execution

Two repetitions, identical:

| Run | Execution | Retries | Terminal at | Queue settled at |
|---|---|---|---|---|
| 1 | `crashed` | 0 | 21.9 s | 79.7 s |
| 2 | `crashed` | 0 | 21.9 s | 79.6 s |

One execution row was created, one probe workflow had no side effect (the hold
probe writes nothing), and **no retry execution was ever created**.

### 2. Crash after durable write — `SIGKILL` after the row commits

| Execution | Probe writes | Retries | Terminal at | Queue settled at |
|---|---|---|---|---|
| `crashed` | 1 (`exactly_once`) | 0 | 21.9 s | 111.4 s |

The durable write survived. The execution did not. Because n8n never retried,
there was no duplicate attempt — but the engine also has no record that the
business work was done.

### 3. Main interruption — `SIGKILL` during a 100-request burst

Kill fires once at least 10 executions exist, i.e. while intake is in progress.

| Run | Acknowledged | Connection failures | Executions | Effects | Lost acks | Duplicates | Executions ended |
|---|---|---|---|---|---|---|---|
| 1 | 34 | 66 | 34 | 34 | 0 | 0 | 34 success |
| 2 | 45 | 55 | 46 | 45 | 0 | 0 | 45 success, 1 crashed |

Every acknowledged delivery reached its durable write. Every rejected delivery
failed visibly (`connection reset`), which is what allows the caller to retry.
In run 2 one execution was created but produced no write and ended `crashed`.

### 4. Redis interruption

**During enqueue** (Redis killed before the webhook is accepted):

| Delivery | Executions | Effects | Main restarts | Worker restarts |
|---|---|---|---|---|
| `RemoteProtocolError` (not acknowledged) | 0 | 0 | 1 | 1 |

n8n fails closed. There is no silent acceptance and no orphan execution, but
**main and worker exit when Redis disappears** (observed ~12 s after the kill)
and are restarted by the Compose restart policy.

**During execution** (Redis killed mid-hold, held down 15 s):

| Execution during outage | Final execution | Retries | Terminal at | Queue settled at | Restarts |
|---|---|---|---|---|---|
| `running` | `crashed` | 0 | 32.8 s | 63.2 s | main 1, worker 1 |

Related observation, earlier probe with a **3 s** outage: the same execution
completed `success` in 20.1 s and neither main nor worker restarted. The
difference is the outage length: short blips are ridden out, longer ones take the
app tier down. That observation predates the final harness revision and is not
in the sample JSON.

### 5. The Bull job does not disappear at terminal state

In every worker-kill run, `bull:jobs:active` was still `1` when the execution
became `crashed`, and only drained later — 79.6 s to 111.4 s after the kill.
The dead worker's lock is held for its 60 s lease and reaped by the 30 s stalled
check. Sampling "queue length" at terminal state would misreport a temporary
lock as a permanent leak.

## Findings

1. **Durable dispatch, not durable completion.** Once an event is accepted it
   survives the worker being unavailable. An execution interrupted mid-flight is
   marked `crashed` and is never re-run (0 retries in every observation).
2. **Execution status is not the business result.** In the crash-after-write
   run the durable write survived while the execution was reported `crashed`.
   A monitor that trusts execution status will under-report completed work; a
   reconciler that blindly replays it will double-write unless the sink
   deduplicates by business key.
3. **Main interruption is survivable at the intake boundary.** Acknowledged
   deliveries were all processed; unacknowledged ones failed visibly. The one
   `crashed` row in run 2 shows that an execution can exist without its
   business effect, so "execution row exists" is not proof of work either.
4. **Redis is a hard dependency, not a cache.** With Redis down, intake fails
   immediately and the app tier restarts. The good news is that failure is
   visible; the cost is a full app-tier restart.
5. **No silent loss, no exactly-once.** Nothing was silently lost in these
   runs, but nothing was exactly-once either. Idempotency and the audit log must
   live in the sink/CRM, not in the engine.
6. **Queue mode costs an app-tier restart on Redis loss.** Any cost model that
   prices Redis interruption as "queue pause" is wrong for this configuration.

## What this document does not claim

- It does **not** measure a business outcome. `business_outcome` is
  `not_measured` in every row.
- It does **not** claim n8n loses events. In these runs it either processed an
  acknowledged event or failed visibly.
- It does **not** compare implementations or report cost.
- It does **not** establish a rate: n = 1–2 per scenario. The two main
  interruption runs differ (34 vs 45 acknowledged), which is a race, not a
  distribution.
- It does **not** test the 100-event benchmark dataset, enrichment, or the CRM
  contract.
- It does **not** claim the probe sink is equivalent to the CRM.

## Reproduction

Prerequisites: `make up` has run and the n8n instance has an owner account
(`/rest/owner/setup`). The harness creates the `probe` schema (owned by the
`n8n` role) and `fbprobe-*` workflows on first use; it is idempotent.

```bash
make up
uv run python -m flowbench.faults list

uv run python -m flowbench.faults run --scenario worker-interruption --repetitions 2
uv run python -m flowbench.faults run --scenario crash-after-crm-write
uv run python -m flowbench.faults run --scenario main-interruption --repetitions 2
uv run python -m flowbench.faults run --scenario redis-interruption --phase enqueue
uv run python -m flowbench.faults run --scenario redis-interruption --phase execution
```

`--phase both` (the default) runs both Redis sub-probes in one invocation; it is
slower because the app tier restarts twice.

Reports are written to `reports/tmp/` by default. The committed sample was
produced by merging four separate invocations against the same stack; the merge
is noted in the file.

## Follow-ups (not done here)

- Fill `business_outcome` once the CRM simulator (3.2) and verifier (4.1) exist.
- Run the compensated-n8n variant (B) as a separate labelled experiment.
- Repeat at n ≥ 20 before quoting any recovery-time distribution.
- Automate n8n owner provisioning so a fresh volume needs no manual step.
