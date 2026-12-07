# Python ingestion API (task 5.1)

The Python implementation accepts lead events at `POST /webhook/lead`, writes a
durable receipt **before** acknowledging the delivery, and lets a bounded worker
pool process the receipt later. The HTTP route contains no business logic.

## HTTP contract

Required request header: `X-FlowBench-Run-Id`. Optional headers:
`X-FlowBench-Implementation`, `X-FlowBench-Correlation-Id`.

| Condition | Status | Body |
| --- | --- | --- |
| New valid event, receipt committed | `202` | `status: accepted`, `receipt_id`, `run_id`, `event_id`, `correlation_id` |
| Same `event_id` and same canonical hash | `202` | `status: duplicate`, the **same** `receipt_id` |
| Same `event_id`, different canonical hash | `409` | `reason: conflicting_duplicate` |
| Contract violation | `422` | `reason: <frozen error code>`, `errors: [...]` |
| Invalid JSON / non-object body | `422` | `reason: invalid_json` / `invalid_payload` |
| Missing run ID | `400` | `reason: missing_run_id` |
| Receipt persistence failure | `503` | `reason: receipt_persistence_failed` |

A `202` means "durably accepted", never "processed". A `503` means the receipt
was not stored; the caller must not treat the delivery as accepted.

## Durable receipt and payload

`app.ingest_receipts` is authoritative:

- primary key `(run_id, event_id)` makes duplicate delivery a no-op;
- `payload_hash` is the SHA-256 of the canonical `lead-crm/v1` JSON;
- `payload_json` stores that canonical JSON so a restart can reconstruct the
  work without the original HTTP request;
- `correlation_id` is stored verbatim; a duplicate returns the stored ID;
- `receipt_id` is a stable UUID returned for new and duplicate acceptance.

A repeat lead (same normalized email, different `event_id`) is a new receipt.
CRM convergence is a business-layer concern, not an ingestion dedupe.

## Claim, lease, and fencing

A worker claims one receipt in a short transaction and commits **before** the
handler runs. No database transaction is held open while processing.

`app.execution_state` records:

| Column | Meaning |
| --- | --- |
| `state` | `claimed`, `queued`, `completed`, `failed`, `escalated` |
| `attempt` | fencing generation, incremented on every claim |
| `worker_id` | owner of the current (or last) claim |
| `claimed_at` | when the claim was taken |
| `lease_expires_at` | after this instant the receipt is reclaimable |

Claim selection uses `FOR UPDATE ... SKIP LOCKED` on the receipt row, so
concurrent workers do not claim the same event. A receipt with an unexpired
lease is skipped; a crashed worker's lease expires and a new worker claims the
next generation.

Completion and release are fenced:

```sql
UPDATE app.execution_state
SET state = 'completed'
WHERE run_id = ? AND event_id = ?
  AND attempt = ? AND worker_id = ? AND state = 'claimed'
```

If a stale worker's `attempt` no longer matches, the update returns no row and
the worker cannot overwrite the newer result. The receipt terminal status is
updated in the same transaction as the execution state.

## Bounded dispatch

- `worker_count` execution permits are acquired **before** a claim, so at most
  `worker_count` receipts are marked `claimed` at once.
- The thread pool only receives work after a permit is held; there is no
  unbounded in-memory job queue.
- The signal queue is a bounded wake-up hint. If it fills, the hint is dropped
  and polling still finds the work.
- A worker that dies after a claim leaves a reclaimable lease; a worker that
  dies before completion cannot write a terminal state.

## Processor interface

5.1 does not wire a business processor. The worker takes an injected
`Processor`:

```python
def processor(claim: ClaimedReceipt) -> ProcessResult | None: ...
```

- `None` / `SUCCESS` → receipt `success`, execution `completed`
- `FAILED` → receipt `failed`, execution `failed`
- `ESCALATED` → receipt `escalated`, execution `escalated`
- `RETRY` → release to `queued`; on the last generation the receipt becomes
  `escalated` (`retry_exhausted`), never `success` and never `failed`
- an unexpected handler exception is treated as `RETRY` and logged with
  `error_class`

Task 5.3 supplies the real processor and a composed app:

```
uvicorn implementations.python.workflow.app:create_workflow_app_from_env --factory
```

See [`python-workflow.md`](./python-workflow.md) for the enrichment → qualify →
CRM flow, the frozen record projection, and the degraded/escalated path. The
composed app reuses this worker, receipt store, and pool unchanged.

`GET /metrics` exposes the Prometheus tree described in
[`python-metrics.md`](./python-metrics.md).

Tests inject an idempotent handler that writes a business-effect row with
`ON CONFLICT DO NOTHING`, which is the same guarantee the CRM simulator
provides.

## Structured events

Every record carries `run_id`, `event_id`, `execution_id`, `correlation_id`,
`implementation`, and `attempt` where applicable.

| Event | When |
| --- | --- |
| `ingest.accepted` | receipt committed, before `202` |
| `ingest.duplicate` | same event and hash |
| `ingest.conflict` | same event, different hash |
| `ingest.rejected` | contract/request validation failure |
| `ingest.persistence_failed` | receipt write failed → `503` |
| `worker.started` / `worker.stopped` | worker lifecycle |
| `worker.claimed` | claim committed |
| `worker.dispatched` | task submitted under a capacity permit |
| `worker.completed` | terminal state written |
| `worker.failed` | terminal `failed` (also counted by `worker.completed`) |
| `worker.escalated` | terminal `escalated` (degraded enrichment or exhausted retries) |
| `recovery.swept` | startup sweep counts |
| `worker.released` | retryable claim returned to the queue |
| `worker.fenced` | a stale generation tried to finish or release |

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `FLOWBENCH_APP_DSN` | app role DSN | database connection |
| `FLOWBENCH_INGEST_WORKERS` | `4` | bounded worker count |
| `FLOWBENCH_INGEST_LEASE_SECONDS` | `30` | claim lease |
| `FLOWBENCH_INGEST_POLL_SECONDS` | `0.25` | polling interval |
| `FLOWBENCH_INGEST_MAX_ATTEMPTS` | `3` | retry cap |
| `FLOWBENCH_INGEST_SIGNAL_QUEUE` | `64` | wake-up hint capacity |
| `FLOWBENCH_INGEST_POOL` | `8` | HTTP/worker pool ceiling |

## Evidence (2026-12-07)

- Unit: 10 tests covering HTTP status/reason mapping, duplicate/conflict,
  structured accepted logs, capacity-before-claim, retry release/exhaustion,
  and correlation binding.
- Integration: 6 tests on a scratch PostgreSQL 17 database:
  - new/duplicate/conflict/invalid semantics and stored canonical payload;
  - worker processes a durable receipt after the API is gone;
  - a stale claim's completion is fenced;
  - a stale worker's late business effect is idempotent and does not overwrite
    the newer attempt;
  - real `SIGKILL` after receipt commit, then a new process drains it exactly
    once;
  - real `SIGKILL` after a claim but before the effect, then lease expiry
    reclaims the receipt as attempt 2 with one effect.

The subprocess tests use `tests/helpers/ingestion_process.py` and a scratch
`app.test_business_effects` table created by the test fixture.
