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

## Spike requirement — RESOLVED 2026-12-05 (fallback adopted)

Proved on the pinned image (`mockoon/cli:9.11.0`): deterministic catalogue
responses (identical across restarts), header-rule 429 targeting
event+attempt, malformed bodies, observable configured latency, honest
404s, and ingestible transaction logs with distinguishable attempts.

Data-bucket CRUD serving did **not** engage from hand-authored environment
files (7 variants probed, all empty 200s), so the documented fallback is
in production shape: **one regular route per catalogue domain** generated
from `catalog/domains.json` by `scripts/build_mockoon_env.py`, with rule
responses layered per route. Full evidence: `docs/operations/mockoon-spike.md`.
