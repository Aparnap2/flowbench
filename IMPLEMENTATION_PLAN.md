# IMPLEMENTATION_PLAN.md — FlowBench MVP

_Last updated: 2026-12-03 by coding agent_
_Source of truth: this file (no external task tracker configured)_
_Input spec: [`prd,md`](./prd,md) + Coding Agent Master Prompt_

## Goal

Build a reproducible benchmark that compares a self-hosted **n8n** workflow and a **custom Python/FastAPI** workflow on the same lead-enrichment + CRM-sync workload, and reports **cost per independently verified business outcome**, reliability, performance, and operational burden — without rigging the result for either implementation.

## Classification

**ARCHITECTURAL** — new multi-service system, schema, external simulators, and experimental methodology. Full Pre-Flight + Ralph Loop (one task per iteration, gates green before commit).

---

## Status

| Metric | Value |
|---|---|
| Total tasks | 63 |
| Completed | 1 |
| In progress | 0 |
| Remaining | 62 |
| Current milestone | **M0 — Foundation** |
| Next task | **0.2 — Configuration & profiles** |

> **Plan review in progress:** see [`docs/plan-review.md`](./docs/plan-review.md). The task board below is being revised for the blocking findings (run isolation, DB privilege separation, scenario-aware expectations, self-verification, interruption receipts).

Milestones:

| ID | Milestone | Tasks |
|---|---|---|
| M0 | Foundation (scaffold, config, compose, DB) | 0.1 – 0.5 |
| M1 | Contract, workload, simulator, verifier | 1.1 – 4.3 |
| M2 | Python implementation | 5.1 – 5.7 |
| M3 | n8n implementation | 6.1 – 6.6 |
| M4 | Controller, cost ledger, metrics, reports | 7.1 – 9.4 |
| M5 | End-to-end validation & evidence | 10.1 – 10.6 |
| M6 | Documentation & final summary | 11.1 – 11.8 |

**MVP release gate:** M0–M5 complete with recorded evidence. M6 documentation can run in parallel but must be finished before publication.

---

## Decisions & Assumptions (resolved)

These resolve ambiguities in the PRD. Defaults are chosen for defensibility and are documented in `docs/limitations.md`.

| # | Ambiguity | Decision | Why |
|---|---|---|---|
| D1 | PRD allows Python **or Go**; master prompt says Python | **Python 3.12 + FastAPI** | Master prompt is more specific; one runtime for simulators + implementation. |
| D2 | PRD §12 describes a dashboard; master prompt says no frontend until engine works | **No dashboard in MVP.** JSON + Markdown reports are the interface. Dashboard is post-MVP. | Credits the benchmark before the UI; PRD §14 "Included" omits dashboard. |
| D3 | n8n license / execution cost | **Self-hosted n8n = $0 license** (Sustainable Use License, internal use). Only infrastructure is charged. | Do not fabricate SaaS plan pricing. |
| D4 | How to price self-hosted infrastructure | Explicit **per-container $/hour** in `configs/cost-model.yaml`, allocated by measured wall-clock. | Deterministic, auditable, clearly labeled as an assumption. |
| D5 | Human intervention & maintenance are not machine-measurable | Store **manual log entries** (`maintenance_records`) via a documented procedure; report `null` + "not measured" when absent. Never invent values. | PRD §8.4 and master prompt §6. |
| D6 | "Worker/process interruption" is platform-specific | Canonical test = **restart the implementation container mid-run + controller re-delivers unacknowledged events**. Python must recover from durable Postgres state; n8n uses its execution persistence + redelivery. Difference documented. | Deterministic and fair across platforms. |
| D7 | "Timeout" simulation | Simulator **delays past the client timeout** and still records the call. | Makes timeout observable and cost-accountable. |
| D8 | Duplicate definition | Two kinds: (a) **duplicate delivery** = same `event_id` sent twice; (b) **duplicate business lead** = different `event_id`, same normalized email. | Idempotency must cover both. |
| D9 | Business key | Normalized email (trim + lowercase). One CRM record per business key. | Natural CRM dedupe key. |
| D10 | CRM duplicate detection vs DB uniqueness | CRM enforces `UNIQUE(business_key)` (realistic), **and** every create/update attempt is written to `crm_audit_log`. Verifier inspects both row counts and audit side effects. | Prevents duplicate rows but still exposes duplicate-create behavior. |
| D11 | LLM usage | **Excluded from the MVP workflow.** Ledger has an LLM category that stays zero. | Master prompt §16.11. |
| D12 | Invalid inputs | Correctly rejected invalid inputs are reported separately (`invalid_handled_rate`) and are **not** counted as verified outcomes. | PRD outcome definition requires validation to pass. |
| D13 | Verification responsibility | Each implementation may self-verify, but the **authoritative verdict comes only from the external verifier** reading CRM state. | PRD FR-04. |
| D14 | P99 latency | Report P95 when `n ≥ 100`; report P99 only when `n ≥ 1000`, otherwise `insufficient_sample`. | Avoid noisy statistics. |
| D15 | Equivalent infrastructure | Both implementation containers get identical CPU/memory limits in Compose; n8n's extra Node overhead is documented, not hidden. | Fairness with transparency. |
| D16 | Notification service | Included as an **optional stub** (disabled by default); when enabled it is a counted side effect. | PRD FR-02 optional service. |
| D17 | Host port 5432 | Postgres published on **5433** (5432 already used on this machine). Internal compose networking still uses 5432. | Environment check. |
| D18 | PRD filename typo | Rename `prd,md` → `PRD.md` in task 0.1; content preserved. | Repo hygiene. |
| D19 | Reporting scope | Comparison reports **never declare a winner from one metric**; they state trade-offs and conditions. | PRD §12, master prompt §12. |
| D20 | Git | Initialize a git repo in 0.1; every task ends in an atomic conventional commit once gates pass. | Reports need commit hashes; AGENTS.md §6. |

### Open questions (non-blocking — defaults above apply)

1. **Cost rate values** ($/API call, $/container-hour, $/human-hour) are placeholders until confirmed. They are configurable; changing them re-prices a run without re-running the workload (raw usage is stored separately). Confirm real assumptions before publishing.
2. **n8n image tag** must be pinned to a concrete version during task 6.1 (no `latest`). Exact tag chosen after checking availability.
3. **Dashboard** is explicitly deferred. Confirm if it must be added before publication.

---

## Outcome Contract (frozen in task 1.1)

### Inputs

`LeadEvent`:

| Field | Required | Rules |
|---|---|---|
| `event_id` | yes | UUID; idempotency key for delivery |
| `source` | yes | non-empty string, max 64 |
| `received_at` | yes | ISO-8601 UTC |
| `email` | yes | valid email; normalized trim+lowercase; business key |
| `first_name` | yes | non-empty after trim |
| `last_name` | yes | non-empty after trim |
| `company` | no | trimmed; `null` allowed |
| `job_title` | no | trimmed; `null` allowed |
| `country` | no | ISO-3166 alpha-2, uppercased; invalid → validation error |

### Normalization

Trim all strings; lowercase email and company; uppercase country; collapse internal whitespace; null/empty optional fields become `null`.

### Enrichment (simulated, deterministic per email domain)

Returns `industry`, `company_size`, `confidence` (0–1), `domain`. May be `unavailable` after retries — then the CRM record must carry `enrichment_status = "unavailable"` and still be verifiable.

### Qualification (deterministic)

```
qualified = enrichment_status == "enriched"
            and company_size in {"smb", "mid"}
            and industry != "competitor"
            and confidence >= 0.5
```

### Verified outcome (per valid event)

All must hold:

1. Exactly **one** CRM row for the business key.
2. Row fields match the expected normalized + enriched values (or explicit `unavailable`).
3. `qualification_status` matches the reference rule.
4. No duplicate-create audit entries for the key.
5. No unexpected side effects (notifications/audit rows beyond the allowed set).
6. The implementation's own success claim agrees with the verifier (false-success detection).

Invalid event → expected behavior: **rejected, no CRM row, no side effect**; reported separately.

---

## Data Model (task 0.4)

| Table | Purpose |
|---|---|
| `benchmark_runs` | run metadata, config, seed, versions, timestamps, status |
| `workload_events` | generated dataset (immutable per run; includes `event_id`, payload, expected outcome) |
| `crm_records` | **authoritative CRM state** (`UNIQUE(business_key)`) |
| `crm_audit_log` | every create/update attempt + notification side effects |
| `execution_state` | durable per-event state for idempotency/recovery (`UNIQUE(event_id)`) |
| `execution_records` | start/end/status/error/recovery/attempt per event |
| `simulator_request_log` | authoritative API call log (service, status, latency, fault, attempt) |
| `cost_records` | ledger rows derived from usage + cost assumptions |
| `fault_events` | injected fault metadata + observed behavior |
| `maintenance_records` | manual intervention/maintenance log |

`workload_events.expected_outcome` is computed once by the reference evaluator and frozen, so the verifier never shares mutable state with an implementation.

---

## Cost Model (defaults, task 8.1 — illustrative only)

| Category | Default | Notes |
|---|---|---|
| Enrichment API call | $0.002 | per request, including retries |
| CRM API call | $0.001 | per request, including retries |
| Notification call | $0.0005 | only when enabled |
| Infrastructure | $0.05 / container-hour | app containers |
| Postgres | $0.03 / hour | shared |
| Human intervention | $60 / hour | manual log only |
| Maintenance | $75 / hour | manual log only |
| LLM | $0 | unused in MVP |

Rules: retries are counted as separate calls; **measured usage is stored separately from estimated dollars**; `cost_per_verified_outcome` returns `null` (not infinity/NaN) when verified outcomes = 0.

---

## Task Board

Legend: `[ ]` TODO · `[~]` in progress · `[x]` done. Every task must end with gates green + atomic commit + Section 13 (AGENTS.md learnings) appended.

### M0 — Foundation

- [x] **0.1 Repository scaffold & tooling** — ✅ DONE (commit pending)
  - Scope: git init; rename `prd,md` → `PRD.md`; create directory tree from master prompt §9; `pyproject.toml` (uv) with FastAPI/httpx/pydantic/pydantic-settings/psycopg/structlog/pytest/pytest-asyncio/respx; `Makefile` (`help`, `install`, `lint`, `typecheck`, `test`, `up`, `down`, `bench`); `.gitignore`; `.env.example`; `README.md` stub.
  - Acceptance: `make install` succeeds; `uv run ruff check .` and `uv run mypy` run; `make help` lists targets; no secrets committed.
  - Test phase: UNIT (tooling smoke).
  - Depends: none.

- [ ] **0.2 Configuration & profiles**
  - Scope: `configs/small.yaml`, `medium.yaml`, `large.yaml` (events/concurrency/duplicates/invalid/latency/failure), `configs/cost-model.yaml`, `configs/faults/*.yaml`; pydantic-settings loader with env overrides; config validation.
  - Acceptance: profiles load and validate; invalid config yields actionable error; CLI overrides win over profile.
  - Test phase: UNIT.
  - Depends: 0.1.

- [ ] **0.3 Docker Compose topology**
  - Scope: `docker-compose.yml` with Postgres (host 5433), simulator (:8000), Python impl (:8001), n8n (:5678), optional Prometheus; shared network; equal CPU/mem limits for both implementations; healthchecks; volumes.
  - Acceptance: `make up` brings all healthy; `docker compose config` valid; Postgres reachable on 5433; container limits visible in `docker inspect`.
  - Test phase: INTEGRATION (container health only).
  - Depends: 0.2.

- [ ] **0.4 Database schema & migrations**
  - Scope: numbered SQL migrations in `db/migrations/`; `scripts/migrate.py` (idempotent, tracks applied versions); all tables from Data Model; indexes (`crm_records.business_key UNIQUE`, `execution_state.event_id UNIQUE`, run/time indexes).
  - Acceptance: migrate on empty DB creates schema; re-running is a no-op; `\d` shows constraints/indexes.
  - Test phase: INTEGRATION.
  - Depends: 0.3.

- [ ] **0.5 Structured logging & correlation-ID base**
  - Scope: shared logging helper (JSON, run_id/execution_id/event_id/implementation/attempt/scenario/outcome/duration); request middleware pattern; no bare `print`.
  - Acceptance: sample log lines parse as JSON and carry all required fields; lint forbids `print(`.
  - Test phase: UNIT.
  - Depends: 0.1.

### M1 — Contract, workload, simulator, verifier

- [ ] **1.1 Lead event contract & validation**
  - Scope: `flowbench/contract/models.py` Pydantic v2 models, normalization, validation errors; business-key function; frozen contract documented.
  - Acceptance: table-driven tests cover valid, missing, malformed email, bad country, whitespace, unicode; normalization deterministic.
  - Test phase: UNIT.
  - Depends: 0.2.

- [ ] **1.2 Qualification rules**
  - Scope: pure `qualify(enrichment)` with the frozen rule; boundary tests (confidence 0.49/0.50, competitor, unavailable, sizes).
  - Acceptance: 100% branch coverage on rule; no I/O.
  - Test phase: UNIT.
  - Depends: 1.1.

- [ ] **1.3 Reference expected-outcome evaluator**
  - Scope: pure `expected_outcome(event, enrichment)` producing the target CRM row or `rejected`; used to freeze dataset expectations and by the verifier.
  - Acceptance: same inputs → identical output; invalid events → rejected with reason.
  - Test phase: UNIT.
  - Depends: 1.1, 1.2.

- [ ] **1.4 Contract test suite**
  - Scope: consolidate 1.1–1.3 tests; golden fixtures in `tests/fixtures/contract/`.
  - Acceptance: `pytest tests/test_contract.py` green; mutation of a golden fixture fails.
  - Test phase: UNIT.
  - Depends: 1.3.

- [ ] **2.1 Deterministic workload generator**
  - Scope: `benchmark/workload.py` — count, duplicate %, invalid %, seed; stable ordering; emits both `event_id` and duplicate deliveries; writes dataset to DB + JSON snapshot.
  - Acceptance: same seed → byte-identical manifest; different seed differs; duplicate/invalid proportions within ±1 event of target; generated emails unique except duplicates.
  - Test phase: UNIT.
  - Depends: 1.1.

- [ ] **2.2 Dataset manifest & hash**
  - Scope: canonical JSON manifest (sorted keys) + SHA-256; stored on `benchmark_runs`; both implementations consume the exact same manifest.
  - Acceptance: hash stable across runs/machines; tampering detected.
  - Test phase: UNIT.
  - Depends: 2.1.

- [ ] **2.3 Workload tests**
  - Scope: determinism, percentages, manifest hash, invalid-event shape, duplicate-delivery semantics.
  - Acceptance: suite green; no randomness without seed.
  - Test phase: UNIT.
  - Depends: 2.2.

- [ ] **3.1 Enrichment logic + API**
  - Scope: `simulator/enrichment_logic.py` (deterministic per domain); `simulator/enrichment_api.py` `POST /enrich` with configurable latency distribution; response schema.
  - Acceptance: same email → same enrichment; latency config honored within tolerance; `/health` works.
  - Test phase: UNIT (logic) + INTEGRATION (endpoint).
  - Depends: 0.3, 1.3.

- [ ] **3.2 CRM API**
  - Scope: `POST /crm/upsert` by business key; `GET /crm/{key}`; writes `crm_records` + `crm_audit_log`; idempotent upsert; 409/conflict semantics documented.
  - Acceptance: two upserts → one row, two audit entries; wrong key → separate row (verifier catches); health works.
  - Test phase: INTEGRATION.
  - Depends: 0.4.

- [ ] **3.3 Optional notification stub**
  - Scope: `POST /notify`; disabled by default; when enabled writes audit side effect and counts a call.
  - Acceptance: disabled → no side effects; enabled → exactly one audit row per send.
  - Test phase: INTEGRATION.
  - Depends: 0.4.

- [ ] **3.4 Simulator request logging middleware**
  - Scope: every request → `simulator_request_log` (run_id, impl, event_id, attempt, service, status, latency_ms, fault, timestamp); headers `X-FlowBench-*`.
  - Acceptance: every call (success, 429, 500, timeout, malformed) is logged exactly once; missing headers rejected/annotated.
  - Test phase: INTEGRATION.
  - Depends: 3.1–3.3.

- [ ] **3.5 Deterministic fault engine**
  - Scope: `simulator/faults.py` — latency, failure probability, 429, 500, timeout-delay, malformed payload, outage windows, persistent outage; seeded + scenario-driven; per-service.
  - Acceptance: same seed/scenario → identical fault sequence (test by replaying 1,000 requests); each fault mode reproducible.
  - Test phase: UNIT.
  - Depends: 3.4.

- [ ] **3.6 Simulator test suite**
  - Scope: endpoint + fault-mode tests; assert request log completeness; assert no real external calls.
  - Acceptance: suite green; fault coverage table shows all seven scenario primitives.
  - Test phase: INTEGRATION.
  - Depends: 3.5.

- [ ] **4.1 Independent verifier core**
  - Scope: `benchmark/verifier.py` reads `workload_events.expected_outcome` + authoritative `crm_records`/`crm_audit_log`; emits per-event `OutcomeRecord` and violations; never reads implementation success flags as truth.
  - Acceptance: valid run → all verified; report includes counts + violation details.
  - Test phase: INTEGRATION.
  - Depends: 1.3, 3.2.

- [ ] **4.2 Verifier detection tests (adversarial)**
  - Scope: deliberately corrupt DB state and assert detection: missing row, duplicate row, wrong field, incomplete enrichment, wrong qualification, unexpected side effect, false success.
  - Acceptance: one test per failure class; every corruption flips verdict to failed; no false negatives.
  - Test phase: INTEGRATION.
  - Depends: 4.1.

- [ ] **4.3 Verifier CLI + JSON output**
  - Scope: `python -m benchmark.verifier --run-id`; JSON schema `verification/v1`.
  - Acceptance: deterministic output; exit code non-zero on violations; schema validated.
  - Test phase: INTEGRATION.
  - Depends: 4.2.

### M2 — Python implementation

- [ ] **5.1 Ingestion API**
  - Scope: `implementations/python/api.py` `POST /webhook/lead`; validate/normalize; 202 accept; reject invalid with 422 + reason; structured logs; bind event to run_id.
  - Acceptance: valid event accepted; invalid rejected; duplicate delivery accepted idempotently; no business logic in route.
  - Test phase: UNIT.
  - Depends: 1.4, 0.5.

- [ ] **5.2 Adapters + bounded retry/timeout**
  - Scope: `services.py` protocols for enrichment/CRM; httpx async clients with explicit connect/read timeouts; max 3 attempts; exponential backoff + jitter; retry only transient classes (429/5xx/timeout), never 4xx validation.
  - Acceptance: mocked respx tests prove attempt counts, backoff bounds, permanent-failure stop; no unbounded retry.
  - Test phase: UNIT.
  - Depends: 5.1.

- [ ] **5.3 Idempotency & durable state**
  - Scope: `execution_state` upsert with `UNIQUE(event_id)`; state machine (`received → enriching → crm_syncing → verified/failed/escalated`); DB transaction boundaries; duplicate delivery returns prior result.
  - Acceptance: concurrent duplicate deliveries → one CRM write; crash between steps resumes correctly; no in-memory-only state.
  - Test phase: INTEGRATION.
  - Depends: 5.2, 0.4.

- [ ] **5.4 Recovery & escalation**
  - Scope: startup sweep of incomplete states; `recovery.py` policy; persistent failure → dead-letter/escalated state, never false success; metrics for recovery.
  - Acceptance: injected crash resumes; exhausted retries → escalated; verifier still sees correct/absent state.
  - Test phase: INTEGRATION.
  - Depends: 5.3.

- [ ] **5.5 Prometheus metrics**
  - Scope: `/metrics` — counters (requests, retries, failures by class), histograms (latency), gauges (in-flight); run_id labels.
  - Acceptance: metrics scrape works; values reconcile with DB counts.
  - Test phase: INTEGRATION.
  - Depends: 5.4.

- [ ] **5.6 Python unit + integration suite**
  - Scope: complete tests for 5.1–5.5; mocked HTTP at boundary; integration against real simulator + Postgres.
  - Acceptance: suite green in < 60s (unit) and via compose gate (integration).
  - Test phase: UNIT + INTEGRATION.
  - Depends: 5.5.

- [ ] **5.7 Python fault-scenario tests**
  - Scope: all seven scenarios against Python impl; assert safe outcome + escalation + no duplicate CRM rows.
  - Acceptance: scenario matrix green; evidence logs per scenario.
  - Test phase: INTEGRATION.
  - Depends: 5.6, 3.5.

### M3 — n8n implementation

- [ ] **6.1 n8n service + pinned version**
  - Scope: pinned image tag (no `latest`); Postgres-backed n8n DB (separate database); env vars; import script; health check.
  - Acceptance: n8n UI/API healthy; version recorded in run metadata; imports workflow.
  - Test phase: INTEGRATION.
  - Depends: 0.3.

- [ ] **6.2 Workflow JSON (functional path)**
  - Scope: Webhook → Code(validate/normalize) → Postgres(dedup/state) → HTTP(enrich, timeout+retry) → Code(qualify) → HTTP(CRM upsert) → Postgres(execution log) → Respond; exported JSON version-controlled.
  - Acceptance: same 100-event dataset produces identical verified CRM state as Python; JSON valid and re-importable.
  - Test phase: INTEGRATION.
  - Depends: 6.1, 4.1.

- [ ] **6.3 Idempotency for duplicate deliveries**
  - Scope: dedupe by `event_id` in `execution_state`; CRM upsert by business key; behavior on concurrent duplicates.
  - Acceptance: duplicate delivery → one record; audit shows no duplicate create.
  - Test phase: INTEGRATION.
  - Depends: 6.2.

- [ ] **6.4 Retry, timeout & error workflow**
  - Scope: node-level retry (bounded), HTTP timeout, error workflow → log + escalate; no infinite retry; persistent failure visible.
  - Acceptance: 429/5xx/timeout recovered per policy; persistent outage escalates; execution log matches.
  - Test phase: INTEGRATION.
  - Depends: 6.3.

- [ ] **6.5 n8n fault-scenario tests**
  - Scope: seven scenarios against n8n; parity assertions vs documented expectations.
  - Acceptance: scenario matrix green; no duplicate rows; false success absent.
  - Test phase: INTEGRATION.
  - Depends: 6.4, 3.5.

- [ ] **6.6 n8n configuration documentation**
  - Scope: `implementations/n8n/README.md` — credentials, env, import, assumptions, license, Node/PG overhead, recovery semantics.
  - Acceptance: fresh reader can import/run; differences from Python enumerated.
  - Test phase: DOCS.
  - Depends: 6.5.

### M4 — Controller, ledger, metrics, reports

- [ ] **7.1 Fault injector**
  - Scope: `benchmark/fault_injector.py` — scenario registry (7), deterministic scheduling, configures simulator, triggers duplicate delivery, performs container restart for interruption, records `fault_events`.
  - Acceptance: each scenario reproducible by `(scenario, seed)`; observed vs expected behavior recorded.
  - Test phase: INTEGRATION.
  - Depends: 3.5, 0.3.

- [ ] **7.2 Benchmark controller**
  - Scope: `benchmark/controller.py` — reset run → generate dataset → apply scenario → drive load with concurrency → wait/drain → verify → persist results; target `python|n8n|both`.
  - Acceptance: one command runs a full benchmark; partial failures reported; controller never trusts impl success.
  - Test phase: INTEGRATION.
  - Depends: 2.2, 4.3, 7.1.

- [ ] **7.3 Run metadata & reproducibility**
  - Scope: capture git commit, image digests, python/node/n8n versions, host info, config, seed, dataset hash, timestamps, cold-start vs steady-state marker.
  - Acceptance: JSON report contains all fields; two runs on same seed share dataset hash.
  - Test phase: INTEGRATION.
  - Depends: 7.2.

- [ ] **7.4 CLI**
  - Scope: `flowbench run --impl ... --profile ... --scenario ... [--seed] [--events]`; `flowbench verify --run-id`; exit codes.
  - Acceptance: `--help` complete; override flags win; zero-outcome run exits non-zero but still writes report.
  - Test phase: UNIT.
  - Depends: 7.3.

- [ ] **7.5 Controller tests**
  - Scope: fake implementation server; concurrency, timeout, partial delivery, cancellation, zero-outcome path.
  - Acceptance: deterministic tests; no hangs; cleanup guaranteed.
  - Test phase: UNIT.
  - Depends: 7.4.

- [ ] **8.1 Cost ledger**
  - Scope: derive `cost_records` from `simulator_request_log` + measured infra wall-clock + optional manual labor; explicit assumptions version; usage vs dollars separated.
  - Acceptance: ledger totals reconcile with raw call counts; re-pricing does not require re-running workload; no double counting.
  - Test phase: UNIT.
  - Depends: 7.2, 0.4.

- [ ] **8.2 Economic metrics**
  - Scope: total/API/infra/retry/failure/human/maintenance cost; cost per verified outcome; cost per attempted event; null-safe division; failure cost.
  - Acceptance: table-driven math tests incl. 0 verified, 0 attempted, all-failed; formulas documented.
  - Test phase: UNIT.
  - Depends: 8.1.

- [ ] **8.3 Reliability metrics**
  - Scope: verified completion, failure, duplicate side-effect, data correctness, recovery success, escalation, unresolved count, MTTR.
  - Acceptance: metrics reconcile with verifier output; definitions in `docs/metrics.md`.
  - Test phase: UNIT.
  - Depends: 4.1, 8.1.

- [ ] **8.4 Performance metrics**
  - Scope: median/P95/P99 (sample-gated), throughput, queue wait, recovery latency; cold vs steady state.
  - Acceptance: quantile tests on known distributions; insufficient sample returns labeled value.
  - Test phase: UNIT.
  - Depends: 7.3.

- [ ] **8.5 Operational metrics**
  - Scope: manual intervention minutes, maintenance hours, incident count, deployment/diagnosis effort from `maintenance_records`; measurement procedure doc.
  - Acceptance: missing data renders `not_measured`; no fabricated values.
  - Test phase: UNIT.
  - Depends: 8.1.

- [ ] **8.6 Metrics test suite**
  - Scope: consolidate 8.2–8.5 edge cases + reconciliation.
  - Acceptance: suite green; property-style checks for monotonicity.
  - Test phase: UNIT.
  - Depends: 8.5.

- [ ] **9.1 JSON report**
  - Scope: `reports/run-<id>.json` schema `flowbench/report/v1`: metadata, workload, outcomes, reliability, performance, costs, limitations.
  - Acceptance: schema-validated; deterministic ordering; includes assumptions + seed.
  - Test phase: UNIT.
  - Depends: 8.6.

- [ ] **9.2 Markdown report**
  - Scope: human-readable single-run report from JSON; tables, assumptions, limitations.
  - Acceptance: generated file matches golden structure; numbers match JSON.
  - Test phase: UNIT.
  - Depends: 9.1.

- [ ] **9.3 Comparison report**
  - Scope: side-by-side both implementations; trade-offs; conditions where each wins; no single-metric winner; warns on differing datasets.
  - Acceptance: rejects comparison when dataset hashes differ; includes variability/sample sizes.
  - Test phase: UNIT.
  - Depends: 9.2.

- [ ] **9.4 Report tests**
  - Scope: golden fixtures; zero-outcome; mismatched datasets; missing manual data.
  - Acceptance: suite green; no fabricated numbers.
  - Test phase: UNIT.
  - Depends: 9.3.

### M5 — End-to-end validation & evidence

- [ ] **10.1 E2E functional parity (100 events)**
  - Scope: both implementations, same manifest, scenario `none`; independent verifier confirms equivalent CRM state.
  - Acceptance: verified outcomes equal; zero duplicates; zero false success; evidence saved to `reports/`.
  - Test phase: INTEGRATION.
  - Depends: 5.7, 6.5, 9.4.

- [ ] **10.2 E2E fault matrix (both implementations)**
  - Scope: seven scenarios × both implementations; record observed behavior + unresolved failures.
  - Acceptance: each scenario matches documented expected behavior; persistent failure escalates, never false success.
  - Test phase: INTEGRATION.
  - Depends: 10.1, 7.1.

- [ ] **10.3 Repeatability check**
  - Scope: same seed twice per implementation; compare dataset hash, outcome counts, cost usage (allow timing tolerance only).
  - Acceptance: dataset + outcomes identical; latency reported with variability, not claimed identical.
  - Test phase: INTEGRATION.
  - Depends: 10.2.

- [ ] **10.4 Cost reconciliation**
  - Scope: assert ledger totals == sum of logged calls × unit prices + infra allocation; flag any mismatch.
  - Acceptance: reconciliation report green; unmatched calls = 0.
  - Test phase: INTEGRATION.
  - Depends: 8.6, 10.3.

- [ ] **10.5 Generate sample reports**
  - Scope: run small + medium profiles, `none` + selected faults; store JSON+MD in `reports/samples/`; record environment.
  - Acceptance: real generated artifacts (not hand-written); commands reproducible.
  - Test phase: INTEGRATION.
  - Depends: 10.4.

- [ ] **10.6 Full gate run**
  - Scope: `make lint && make typecheck && make test-unit && make test-integration && make e2e`.
  - Acceptance: all green from clean checkout; logs archived.
  - Test phase: ALL.
  - Depends: 10.5.

### M6 — Documentation

- [ ] **11.1 README** — overview, quickstart, one-command benchmark, acceptance evidence, limitations. Depends: 10.6.
- [ ] **11.2 `docs/architecture.md`** — components, data flow, independence of verifier, deployment topology. Depends: 10.6.
- [ ] **11.3 `docs/methodology.md`** — workload profiles, phases, statistical discipline, fairness rules, reproducibility. Depends: 10.6.
- [ ] **11.4 `docs/metrics.md`** — every metric definition + formula + edge cases. Depends: 8.6.
- [ ] **11.5 `docs/cost-model.md`** — assumptions, usage vs dollars, re-pricing, no savings claims. Depends: 8.6.
- [ ] **11.6 `docs/running-benchmarks.md`** — exact commands per profile/scenario, troubleshooting. Depends: 10.6.
- [ ] **11.7 `docs/limitations.md`** — platform differences, manual-measurement procedure, sample-size caveats, validity threats. Depends: 10.6.
- [ ] **11.8 Final engineering summary** — implemented/tested/results/limitations/unfinished/exact repro commands. Depends: 11.1–11.7.

---

## MVP Definition of Done (evidence required)

Every item below must have a command + saved output, not a claim:

- [ ] Both implementations process the **same 100-event manifest** (hash match).
- [ ] Independent verifier confirms **equivalent CRM state**; intentionally corrupted state is detected.
- [ ] Duplicate delivery and duplicate business lead create **no duplicate CRM rows**.
- [ ] Invalid inputs are **consistently rejected** by both.
- [ ] 429/500/timeout handled with **bounded retry + timeout**; persistent outage **escalates**.
- [ ] Container interruption **does not corrupt state**; recovery succeeds or escalates.
- [ ] Every API call + retry is in `simulator_request_log`; ledger reconciles.
- [ ] `cost_per_verified_outcome` reported, null-safe, with assumptions disclosed.
- [ ] Human intervention is **manual-logged or marked not measured**.
- [ ] Re-running with the same config + seed reproduces dataset/outcomes.
- [ ] JSON **and** Markdown reports generated by an actual run.
- [ ] `docker compose up` + documented commands start the whole MVP.
- [ ] `make test` passes locally and in CI.

---

## Known Risks / Gotchas

1. **Port 5432 occupied** — use 5433 on the host (already decided).
2. **n8n fairness** — n8n runs Node + its own DB; document overhead instead of hiding it. Pin image; never `latest`.
3. **Worker interruption determinism** — container restart timing is inherently racy. Mitigate with controller-side redelivery + durable state, and record observed timing.
4. **Simulator determinism vs concurrency** — fault selection must be keyed by `(run, event, attempt, request_seq)`, not wall-clock alone, or runs won't reproduce.
5. **Verifier independence** — it may share the *world definition* (enrichment logic) with the simulator, but never the implementation's code or success flags. Document this boundary.
6. **DB uniqueness can mask bugs** — keep `crm_audit_log` so duplicate-create attempts are still observable.
7. **Cost model is illustrative** — never publish savings claims; label every dollar as modeled.
8. **P99 with small samples** — gate at n ≥ 1000; small profile must show `insufficient_sample`.
9. **Docker image pulls** — n8n/Postgres images require network on first run; report exact digests.
10. **Time-based metrics** — record cold-start separately; do not mix with steady-state.

---

## Target Reproduction Commands (to be made real by task 10.6)

```bash
make up                                              # start stack
make bench IMPL=both PROFILE=small SCENARIO=none      # functional parity
make bench IMPL=both PROFILE=small SCENARIO=fault-matrix
make bench IMPL=python PROFILE=medium SCENARIO=rate-limit
make report RUN_ID=<id>                              # regenerate report
make test                                            # unit + integration
```

---

## Change Log

| Date | Change |
|---|---|
| 2026-12-03 | Initial plan derived from `prd,md` + master prompt; 63 tasks across 7 milestones; ambiguities resolved in Decisions table. |
