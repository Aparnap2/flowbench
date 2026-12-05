# Call logging & log ingestion (task 3.4)

_Code: `simulator/ingest.py`, CRM middleware in `simulator/crm/app.py`,
migration `0007_request_log_evidence.sql`._

Two independent evidence sources write `sim.simulator_request_log` rows;
neither is authoritative alone, and the verifier (4.x) reconciles both:

| Source | Writer | Rows |
|---|---|---|
| `enrichment` | Controller pages Mockoon `/mockoon-admin/logs` (token auth) and ingests via `simulator.ingest` | one row per Mockoon transaction carrying `X-FlowBench-Run-Id` + `X-FlowBench-Event-Id` |
| `crm` | CRM middleware self-logs after each `/crm/*` call | one row per CRM HTTP call with correlation headers; observed duration measured server-side |

Implementation-reported logs are **never** an ingestion source: API cost
and attempt history derive from these simulator-side records (D37/D39).

## Idempotency & completeness

- Mockoon's transaction UUID is stored in `source_uuid` under a partial
  unique index on `(run_id, source_uuid)` (migration 0007). Re-paging the
  admin log inserts nothing twice (`ON CONFLICT DO NOTHING`); ingestion
  returns inserted/duplicate/skipped counts.
- Transactions without run/event correlation headers (healthchecks) are
  skipped and counted — never stored with fabricated identity.
- Attempts are distinguishable by the `X-FlowBench-Attempt` header;
  correlation defaults to the derived `<run_id>:<event_id>` when the
  caller did not supply one (0.5 rules).
- Even unmatched requests (404) appear as Mockoon transactions and are
  ingested with `fault=http_404` — completeness was verified against a
  known set of 7 probe requests (200/429/404 mix), then proven idempotent
  on re-ingestion (`tests/test_log_ingestion_integration.py`).

## Latency: configured vs observed

- `configured_latency_ms` comes from the matched Mockoon response
  definition (`routeResponseUUID` → env file latency), loaded by
  `load_configured_latencies`. Kept separate from duration.
- `duration_ms` for enrichment rows is NULL: Mockoon does not expose
  per-call duration (known limitation from the 3.1 spike).
- CRM rows carry middleware-observed durations and NULL configured
  latency (the CRM has no artificial latency until fault hooks in 3.5).

## Fault classification (server-side only)

| Value | Meaning |
|---|---|
| `http_<status>` | Mockoon/CRM responded with that error status |
| `malformed_response` | enrichment 200 whose body is not valid JSON |
| `malformed_request` | CRM 422 validation rejection |
| NULL | success, or business rejection (CRM 409 stale/duplicate is not a fault) |

Client-observed timeouts and connection failures are **not** inferable
from Mockoon logs (the server may complete the transaction anyway); the
verifier assembles attempt history from all evidence sources instead of
any single log.

## Bodies

No response bodies are stored in the log table (schema has no body
column), so the "bodies capped" requirement is satisfied by construction;
full payloads live only in the audit log's `request_payload` /
`observed_state` for CRM writes.
