# CRM simulator (task 3.2)

_Custom FastAPI + PostgreSQL. Code: `simulator/crm/`. Compose service
`crm` (loopback `${CRM_PORT:-18100}` → 8100), built from
`simulator/Dockerfile`, connects only as `flowbench_sim`._

## API

| Endpoint | Contract |
|---|---|
| `POST /crm/upsert` | Headers `X-FlowBench-Run-Id`, `X-FlowBench-Event-Id` required; `X-FlowBench-Attempt` optional (default 1). Body `{business_key, event_id, received_at, record}` (extra fields rejected; `received_at` must carry an offset; `record` is opaque JSON stored verbatim). |
| `GET /crm/{business_key}?run_id=…` | Implementation read-back. 404 when absent in that run. |
| `GET /health` | 200 only when the database answers; 503 otherwise. |

`business_key` is trimmed + casefolded (defensive normalization only —
full email validity is the event contract's job; wrong keys simply form
their own row, which the verifier catches).

## Last-write-wins (D27, frozen)

Winner decided by **business time**, never arrival order:
`(received_at, event_id)` greater wins; `event_id` compared
lexicographically. Applied transactionally per business key
(`SELECT … FOR UPDATE` on `(run_id, business_key)`), so concurrent
upserts serialize deterministically.

| Incoming vs accepted | Result | HTTP | Audit |
|---|---|---|---|
| no accepted row | insert | 200 `created` | `create/created` |
| greater `(received_at, event_id)` | replace row | 200 `updated` | `update/updated` |
| equal identity, identical record | no change (idempotent duplicate delivery) | 200 `duplicate` | `duplicate/duplicate` |
| equal identity, different record | no change (conflicting duplicate, 1.1) | 409 `conflicting_duplicate` | `reject/conflicting_duplicate` |
| smaller `(received_at, event_id)` | no change (stale) | 409 `stale_write` | `reject/stale_write` |

Every attempt writes exactly one `sim.crm_audit_log` row in the same
transaction as the decision, including rejected stale attempts, with the
request payload and the post-decision authoritative state. Audit and
record rows are PostgreSQL data: they survive simulator container
restarts (only an explicit per-run reset removes them).

**Run isolation:** every read and write is scoped by `run_id`;
`UNIQUE(run_id, business_key)` is the database backstop (D10). Fault
injection (3.5) never bypasses these constraints — faults change
responses/latency, not integrity rules.

## Logging

Structured JSON via the 0.5 logging contract with correlation fields from
`X-FlowBench-*` headers. Raw business keys and record payloads are never
logged (only a SHA-256 prefix hash of the key); audit persistence is in
the database, not the log stream.

## Evidence

- `tests/test_crm_decision.py` — pure decision branches incl. tie-breaks.
- `tests/test_crm_simulator.py` — real PostgreSQL + sim role: create/read-back,
  stale-first ordering, duplicate idempotence, conflict rejection, tie-break,
  wrong-key separation, run isolation, header/timestamp validation, audit trail.
- Live container probe 2026-12-05: health ok → created → stale 409 → read-back
  correct; zero raw business keys in container logs.
