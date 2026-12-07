# Python workflow pipeline (task 5.3)

_Code: `implementations/python/workflow/`. Tests:
`tests/test_workflow_unit.py` (8) and `tests/test_workflow_integration.py` (10)._

The pipeline turns a durably claimed receipt into one CRM business effect. It
is the callable the bounded ingestion worker from task 5.1 invokes; it owns
business orchestration and nothing else.

```text
receipt (5.1 claim)
   -> parse frozen lead-crm/v1 contract
   -> enrich company domain   (5.2 HttpEnrichmentAdapter)
   -> qualify(enrichment)     (flowbench.contract — frozen rule)
   -> POST /crm/upsert        (5.2 HttpCrmAdapter, stateful CRM)
   -> app.execution_records   (durable attempt evidence)
   -> ProcessResult           (SUCCESS | ESCALATED | FAILED | RETRY)
```

## Modules

| Module | Responsibility |
|---|---|
| `record.py` | Frozen CRM record projection; the implementation's independent production of the verifier's expected row |
| `runtime.py` | One private asyncio loop + shared `httpx.AsyncClient`, callable from the sync worker threads |
| `store.py` | `app.execution_records` evidence writer |
| `processor.py` | Orchestration, outcome classification, attempt-window arithmetic |
| `app.py` | Composed FastAPI app: ingestion + processor + one PostgreSQL pool |

## Outcome mapping

| Condition | CRM write | `ProcessResult` | Receipt terminal |
|---|---|---|---|
| Enrichment succeeds; `qualify()` true | `qualified` row | `SUCCESS` | `success` |
| Enrichment succeeds; `qualify()` false | `not_qualified` row | `SUCCESS` | `success` |
| Enrichment unavailable after bounded retry / malformed exhausted / deadline | degraded `needs_review` row (`enrichment_status=unavailable`, null enrichment fields) | `ESCALATED` | `escalated` |
| Enrichment `401`/`403`/`4xx` permanent | degraded row (no retry) | `ESCALATED` | `escalated` |
| CRM accepts (`created`/`updated`/`duplicate`) | — | `SUCCESS` or `ESCALATED` per enrichment | `success` / `escalated` |
| CRM `409 stale_write` | — | `SUCCESS` | `success` (CRM is authoritative) |
| CRM `409 conflicting_duplicate` | — | `FAILED` | `failed` |
| CRM transport/transient failure after its own retries | none | `RETRY` | worker retries; `escalated` once generations are spent |
| Stored payload no longer parses | none | `FAILED` | `failed` |

A degraded event still produces the frozen CRM row — the verifier expects it —
but it is **never** reported as a verified outcome. Persistent CRM failure
returns `RETRY`; once the worker's generations are spent the receipt becomes
`escalated` (task 5.4), never `success`. `failed` stays reserved for
non-retryable business outcomes such as an invalid stored payload or a
conflicting duplicate.

## Frozen CRM record

`build_crm_record(event, enrichment, qualification_status)` produces exactly
the fields the independent verifier compares:

```
email, first_name, last_name, company_name, company_domain, country,
job_title, source, industry, company_size, confidence,
enrichment_status, qualification_status
```

`enrichment_status` is `enriched` or `unavailable`; `qualification_status` is
`qualified`, `not_qualified`, or `needs_review`. The projection lives in the
implementation (not the oracle) so the oracle stays independent; a unit test
asserts equality with `ExpectedCrmRecord` for enriched, not-qualified, and
degraded inputs. `business_key` and `received_at` travel outside the record
body, in the CRM request.

## Attempt window across worker generations

Both adapters send `X-FlowBench-Attempt`. The first attempt number of a claim
generation is:

```python
attempt_start = (claim.attempt - 1) * max_attempts + 1  # max_attempts = 3
```

Generation 1 uses 1–3, generation 2 uses 4–6, and so on. A reclaimed receipt
therefore continues the frozen attempt window instead of replaying attempt 1
faults forever. `attempt_window_start()` implements this and is unit-tested.

## Timeouts and retries

One `Deadline` from the profile's `timeouts.total_ms` is created per processing
attempt and passed to **both** adapters. Enrichment consumes part of it; the
CRM call receives the remainder, and a backoff that cannot fit ends the call as
`DEADLINE_EXCEEDED`. Retry classification, deterministic jitter, and
`Retry-After` handling are the 5.2 rules (see `python-adapters.md`).

## Durable evidence

One row per processed claim generation:

```
app.execution_records
  execution_id    "<run_id>:<event_id>:<attempt>"
  attempt_number  worker claim generation
  started_at, completed_at   client-side attempt window
  status          success | escalated | failed | retry
  error_class     e.g. "enrichment:retries_exhausted:http_status",
                        "crm:retries_exhausted:connection_error",
                        "crm:conflicting_duplicate",
                        "invalid_stored_payload"
  recovery_action CRM decision (created/updated/duplicate/stale_write)
```

`(run_id, event_id, attempt_number)` is unique, so a generation never
overwrites another generation's evidence. An interrupted attempt leaves
`completed_at` null until a later generation writes its own row.

## Recovery and escalation (task 5.4)

Two rules make an interrupted run converge without inventing outcomes.

**Startup sweep.** Before the worker claims anything, `RecoverySweeper` asks the
store for a `RecoverySweep`:

| Bucket | Meaning | Action |
|---|---|---|
| `escalated` | open receipt, no live claim, `attempt >= max_attempts` | receipt and execution state become `escalated` in one transaction |
| `claimable` | open receipt with no active claim (no state row, `queued`, or expired lease) | left for the normal claim path |
| `active_claims` | `claimed` with an unexpired lease | untouched, even on the last generation |
| `stale_claims` | `claimed` with an expired lease | reclaimable; also counted in `claimable` |

The sweep is idempotent and never touches a terminal receipt. It is
deliberately not a log analysis: exhaustion is read from the durable
generation counter, so a restart reaches the same decision every time.

**Retry exhaustion.** When the processor returns `RETRY` on the last allowed
generation, the worker completes the receipt as `escalated` with reason
`retry_exhausted`. That is an operational escalation, not a verified success and
not a business rejection. A `FAILED` outcome (invalid payload, conflicting
duplicate) still completes as `failed`.

Events: `recovery.swept` (counts), `recovery.escalated_exhausted` (warning when
the sweep escalated anything), `worker.escalated` (per receipt), and
`recovery.sweep_failed` (the sweep could not run; intake continues, because a
recovery problem must not block new work).

## Configuration

| Source | Meaning |
|---|---|
| `FLOWBENCH_PROFILE` | Profile whose timeouts/retry budgets both implementations use (default `small`) |
| `ENRICHMENT_BASE_URL` / `CRM_BASE_URL` | Deployment endpoints; Compose defaults `127.0.0.1:18080` and `127.0.0.1:18100` |
| `FLOWBENCH_SCENARIO` | Optional `X-FlowBench-Scenario` value for the Mockoon spike rules |
| `FLOWBENCH_APP_DSN` | App-role database connection |
| `FLOWBENCH_INGEST_*` | Worker limits from task 5.1 |

`GET /metrics` on this app reports ingest, worker, adapter, and recovery
metrics — see [`python-metrics.md`](./python-metrics.md).

Run the composed app with:

```bash
uvicorn implementations.python.workflow.app:create_workflow_app_from_env --factory
```

## Explicit non-goals

- No startup sweep of incomplete states (5.4).
- No Prometheus metrics (5.5).
- No CRM read-back verification from the implementation (5.6) — the verifier
  reads simulator state independently.
- No controller integration or benchmark orchestration (7.x).

## Evidence (2026-12-07)

Unit (8):

- record projection equals the oracle for enriched, not-qualified, degraded;
- exact 13-field key set and JSON serializability;
- an invalid stored payload fails without starting the runtime or calling an
  adapter;
- the attempt-window formula for generations 1–3.

Integration (10, real PostgreSQL + real CRM app + frozen-contract enrichment
double):

- worker end to end: receipt `success`, one verified CRM row, execution
  evidence, one enrichment call with the derived correlation ID;
- transient enrichment failure recovers on attempt 2 (attempt headers 1, 2);
- exhausted budget and permanent `401` both write the degraded row; receipt
  terminal is `escalated` through the real worker;
- CRM transport failure returns `RETRY` with no row and no terminal success;
- competitor industry yields `not_qualified` but a verified row;
- repeat lead converges on the later business time (`stale_write` recorded);
- a conflicting duplicate is `FAILED`, not success;
- two concurrent deliveries produce one CRM row and a `created`+`duplicate`
  audit pair.
