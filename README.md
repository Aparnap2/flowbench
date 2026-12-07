# FlowBench

FlowBench is an open-source benchmark that compares the real operating economics,
reliability, and maintenance burden of visual workflow automation (n8n) against
custom-coded automation (Python) on the same business workflow.

It measures **cost per independently verified business outcome** — not workflow
execution counts, not HTTP 200 responses, and not estimated hours saved.

> Status: **pre-alpha scaffolding.** The measurement engine is under construction.
> This repository does not yet contain benchmark results, and no comparative
> claims should be made until the release gate in
> [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md) is passed.

## The benchmark workflow

Lead enrichment and CRM synchronization:

1. Receive a lead event.
2. Validate and normalize it.
3. Detect duplicates.
4. Enrich via a simulated external API.
5. Apply deterministic qualification rules.
6. Create or update the CRM record.
7. Independently verify the final CRM state.
8. Record execution metrics and costs.

A lead counts as a verified outcome only when validation passes, exactly one
correct CRM record exists, no duplicate record was created, required fields are
correct or explicitly marked unavailable, and independent verification passes.

## Implementations

| Implementation | Stack | Location |
|---|---|---|
| A | Self-hosted n8n, version-controlled workflow JSON | `implementations/n8n/` |
| B | Python 3.12 + FastAPI, durable state in PostgreSQL | `implementations/python/` |

Both implementations use the same generated dataset, the same simulated
enrichment/CRM services, the same business rules, and the same fault scenarios.

## Requirements

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/)
- Docker + Docker Compose
- `make`, `jq`

## Quickstart (scaffold)

```bash
make env          # creates .env and fills every secret without printing it
make install
make hooks
make ci           # lint + typecheck + unit tests
make up           # PostgreSQL, Redis, n8n main + worker
make migrate      # schemas, roles, and grants
```

Benchmark commands (`make bench`) become available in later phases. See the task
board in [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md).

## Repository layout

```text
docs/                 architecture, methodology, metrics, cost model, guides
configs/              workload profiles (small/medium/large) and cost assumptions
benchmark/            controller, workload generator, verifier, ledger, metrics, reports
mockoon/              enrichment environments (per fault scenario) + domain catalogue
simulator/            thin stateful CRM API + call logging
implementations/      python/ and n8n/ implementations
flowbench/            contract, config, database, logging, and fault tooling
scripts/              migration and per-run reset CLIs
db/migrations/        PostgreSQL schema migrations
tests/                unit, integration, and end-to-end tests
reports/              generated JSON/Markdown reports (samples committed)
```

## Documents

- [`PRD.md`](./PRD.md) — product requirements
- [`IMPLEMENTATION_PLAN.md`](./IMPLEMENTATION_PLAN.md) — tasks, decisions, acceptance criteria
- [`docs/operations/database.md`](./docs/operations/database.md) — schemas, roles, migrations, run reset
- [`docs/operations/observability.md`](./docs/operations/observability.md) — JSON log schema, correlation IDs, redaction
- [`docs/operations/ci.md`](./docs/operations/ci.md) — CI jobs, local parity, required checks
- [`docs/contract.md`](./docs/contract.md) — frozen `lead-crm/v1` event contract, taxonomy, canonical hashing
- [`docs/operations/workload.md`](./docs/operations/workload.md) — deterministic dataset generation and manifest semantics
- [`docs/operations/crm-simulator.md`](./docs/operations/crm-simulator.md) — CRM upsert/read-back contract, last-write-wins, audit semantics
- [`docs/operations/call-logging.md`](./docs/operations/call-logging.md) — simulator request-log ingestion, idempotency, fault taxonomy
- [`docs/operations/fault-engine.md`](./docs/operations/fault-engine.md) — scenario registry, deterministic selection, fault lifecycle, reconciliation and Phase 3 exit gate

## Data and security

Synthetic data only. No real customer PII, no production credentials, and no
secrets committed to source control. Fault injection is isolated to the local
benchmark environment.

## Limitations

Results apply only to the tested workloads and documented assumptions. Monetary
figures are modeled from explicit cost assumptions, not observed invoices, and
must not be presented as realized customer savings.
