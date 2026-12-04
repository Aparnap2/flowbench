# Structured logging and correlation

_Implemented 2026-12-04 (task 0.5). Unit-tested; no network required._

Every FlowBench component writes **one JSON object per line** to stdout. The
schema is stable so a report generator can parse controller, implementation,
simulator, and CRM logs without special-casing any of them.

## Log schema

Always present:

| Field | Type | Meaning |
|---|---|---|
| `timestamp` | ISO 8601 string | UTC, e.g. `2026-12-04T10:30:00.123456Z` |
| `level` | string | `debug`, `info`, `warning`, `error`, `critical` |
| `event` | string | dotted event name, e.g. `crm.write` |
| `component` | string | `benchmark`, `controller`, `python`, `crm-simulator`, ... |

Always present, `null` when they do not apply:

| Field | Type | Meaning |
|---|---|---|
| `run_id` | string | benchmark run |
| `event_id` | string | workload event |
| `execution_id` | string | one attempt at one event |
| `correlation_id` | string | trace key for the whole event |
| `implementation` | string | `python`, `n8n`, ... |
| `attempt` | integer | attempt number, starting at 1 |
| `scenario` | string | fault scenario, or `none` |
| `outcome` | string | terminal result when known |
| `duration_ms` | float | elapsed milliseconds when measured |

Example:

```json
{"timestamp":"2026-12-04T10:30:00.123456Z","level":"info","event":"crm.write","component":"python","run_id":"run-1","event_id":"event-1","execution_id":"exec-7","correlation_id":"run-1:event-1","implementation":"python","attempt":1,"scenario":"none","outcome":"success","duration_ms":42.5}
```

## Correlation contract

**A correlation ID is minted once and only propagated afterwards.**

| Situation | Correlation ID |
|---|---|
| Inbound request already has `X-FlowBench-Correlation-Id` | reused unchanged |
| Inbound request has `run_id` + `event_id` but no correlation ID | derived as `<run_id>:<event_id>` |
| Nothing is supplied | a random UUID4 hex string |
| Worker picks up a durable receipt | derived from `(run_id, event_id)` again |

The second and fourth rules are what make correlation survive a retry, a
redelivery, or a **worker restart**. No in-memory state is required: the durable
`(run_id, event_id)` pair recomputes the same ID. Where a receipt is available,
do not pass an empty correlation ID and let a new random one be minted.

Never generate a correlation ID inside a downstream service. If an implementation
receives no `X-FlowBench-*` headers, that is a propagation bug, not a reason to
start a new trace.

## Explicit correlation IDs are durable

Reusing an inbound ID only for the in-flight request is not enough: after a
worker crash, the redelivering process has no memory of it. The receipt stores
the accepted ID, and redelivery reads it back.

`app.ingest_receipts.correlation_id` is `NOT NULL` (migration `0006`). On
ingress, write the value from `current()["correlation_id"]`; on redelivery,
rebuild the context with `from_receipt(row)`.

The sequence is:

1. Inbound request supplies `X-FlowBench-Correlation-Id: caller-trace-abc`.
2. The implementation persists a receipt with `correlation_id = caller-trace-abc`.
3. The worker binds that value and processes the event.
4. The worker crashes; no in-memory context survives.
5. Another worker reads the durable receipt.
6. `from_receipt()` returns `caller-trace-abc` verbatim, even though it differs
   from `<run_id>:<event_id>`.

Derived IDs are stored too, so changing the derivation rule later does not
silently rewrite existing traces. Only a legacy receipt with no stored ID falls
back to derivation.

```python
from flowbench.logging import correlate, current, from_receipt

# ingress: persist what the caller supplied (or what was derived)
receipt = {
    "run_id": run_id,
    "event_id": event_id,
    "correlation_id": current()["correlation_id"],
    "implementation": "python",
}

# redelivery after a restart
with correlate(**from_receipt(receipt)):
    log.info("event.redelivered")
```

Evidence: `test_explicit_correlation_id_survives_a_receipt_round_trip` (unit) and
`test_explicit_correlation_id_is_durable_across_worker_restart` (PostgreSQL,
real `flowbench_app` → `flowbench_controller` connections). A NOT NULL test
guards against a future writer forgetting the field.

## Headers

Both directions use the contract from D39 plus the attempt-level fields:

| Field | Header |
|---|---|
| `run_id` | `X-FlowBench-Run-Id` |
| `event_id` | `X-FlowBench-Event-Id` |
| `execution_id` | `X-FlowBench-Execution-Id` |
| `correlation_id` | `X-FlowBench-Correlation-Id` |
| `implementation` | `X-FlowBench-Implementation` |
| `attempt` | `X-FlowBench-Attempt` |
| `scenario` | `X-FlowBench-Scenario` |

`outbound_headers()` reads the current context and returns the headers for an
HTTP call. `from_headers()` parses them case-insensitively.

## Usage

### Configure once at process start

```python
from flowbench.logging import configure_logging, get_logger

configure_logging(component="python")
log = get_logger("python")
log.info("worker.started", run_id="run-1")
```

`configure_logging(json=False)` renders a human-readable line for local
debugging. JSON stays the default because it is what the benchmark records.

### Bind an event scope

```python
from flowbench.logging import correlate, outbound_headers

with correlate(run_id=run_id, event_id=event_id, implementation="python", attempt=1):
    log.info("event.received")
    headers = outbound_headers()  # pass these to the CRM / enrichment call
```

If `correlation_id` is omitted, it is derived from `run_id` + `event_id`. An
explicit correlation ID is never replaced.

### FastAPI / ASGI

```python
from fastapi import FastAPI
from flowbench.logging import CorrelationMiddleware

app = FastAPI()
app.add_middleware(CorrelationMiddleware)
```

The middleware binds the inbound context for the request, adds
`X-FlowBench-Correlation-Id` to the response, and clears the context afterwards.
It does not regenerate an inbound ID.

### Rebuild context from a durable receipt

```python
with correlate(**from_headers(headers)):  # inbound HTTP
    ...

with correlate(run_id=receipt.run_id, event_id=receipt.event_id, attempt=2):
    ...  # redelivery after a restart
```

## Redaction

The logger redacts recursively, including nested `payload` and `headers`:

- **Credentials:** keys containing `password`, `passwd`, `secret`, `token`,
  `authorization`, `api_key`/`apikey`/`api-key`, `cookie`, `credential`,
  `private_key`, `access_key`, `session_id`.
- **Lead PII:** keys containing `email`, `phone`, `full_name`, `first_name`,
  `last_name`, `surname`, `address`, `date_of_birth`/`birthdate`.
- **Values:** DSN passwords (`postgresql://user:...@host`) and `Bearer` tokens are
  scrubbed even when they appear inside a free-text string.

Redaction replaces the value with `[REDACTED]`; it does not drop the key, so the
shape of the record stays predictable.

Do not log raw lead records. Log identifiers (`run_id`, `event_id`) and outcomes,
not the payload that produced them. Redaction is a safety net, not a licence to
log sensitive data.

## CLI output is not logging

`flowbench/console.py` provides `out()` and `err()` for human-facing command-line
output. Library, application, simulator, and implementation code must use the
structured logger. Ruff rule `T20` fails the build on a bare `print(`, and
`tests/test_logging.py` scans the source tree to keep it that way.

## Verifying it

```bash
uv run pytest tests/test_logging.py -q
```

The tests cover: JSON schema and UTC timestamps, deterministic correlation,
reuse of inbound IDs, durable explicit IDs across a receipt round-trip and a
simulated worker restart, derivation for legacy receipts,
response-header propagation, recursive credential/PII redaction, and one event
traced across controller, Python, and CRM component loggers using propagated
headers. That trace is an in-process check of the contract; the live
multi-service trace becomes possible once the CRM simulator (3.x) and Python
implementation (5.x) exist.
