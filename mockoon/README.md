# Mockoon — enrichment simulator

Mockoon simulates the **enrichment provider only**. It is intentionally not the CRM.

## Boundary

| Concern | Owner |
|---|---|
| Enrichment responses, latency, 429/500/malformed faults | Mockoon |
| CRM unique-key state, audit trail, last-write-wins | `simulator/` (FastAPI + PostgreSQL) |
| Duplicate delivery, worker interruption | Benchmark controller |
| Verified outcomes | Independent verifier (read-only PostgreSQL) |

## Planned layout

```text
mockoon/
├── catalog/
│   └── domains.json                  # fixed domain -> industry/size/confidence
├── environments/
│   ├── none.json
│   ├── temp-outage.json
│   ├── rate-limit.json
│   ├── timeout.json
│   ├── malformed.json
│   └── persistent-outage.json
└── README.md
```

## Determinism rules (non-negotiable)

1. **No `faker`, `oneOf`, or random latency.** Mockoon's random helpers are not seedable.
2. Enrichment data comes from the fixed catalogue in a data bucket; the same domain always yields the same response.
3. Fault responses are selected by stable request attributes: `event_id` and `X-FlowBench-Attempt`.
4. One environment file per scenario. Switching scenarios restarts Mockoon; setup is excluded from the measurement window.
5. The environment file hash is recorded in run metadata.

## API contract

```http
GET /enrich/{domain}
200 {"domain": "...", "industry": "...", "company_size": "smb|mid|enterprise", "confidence": 0.0-1.0}
```

Fault scenarios may return `429` (with `Retry-After`), `500`, a delayed response, or a malformed body.

## Logging

Run Mockoon with `--log-transactions`. The controller pages
`GET /mockoon-admin/logs?page=N&limit=M` and writes each transaction to
`sim.simulator_request_log`, using the `X-FlowBench-*` correlation headers.
Mockoon logs do not include a duration; configured latency and authoritative
end-to-end latency cover performance measurement.

## Spike requirement

Before any dependent task, prove on the pinned image
(`mockoon/cli:9.11.0`) that a data-bucket CRUD route plus additional rule
responses and latency behave as documented. Fallback if rules cannot be layered
on the CRUD route: generate one regular route per catalogue domain.
