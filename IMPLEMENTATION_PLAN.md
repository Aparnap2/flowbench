# IMPLEMENTATION_PLAN.md — FlowBench MVP

_Last updated: 2026-12-03 by coding agent_
_Source of truth: this file (no external task tracker configured)_
_Input spec: [`PRD.md`](./PRD.md) + Coding Agent Master Prompt + plan review in [`docs/plan-review.md`](./docs/plan-review.md)_

## Goal

Build a reproducible benchmark that compares a self-hosted **n8n** workflow and a **custom Python/FastAPI** workflow on the same lead-enrichment + CRM-sync workload, and reports **cost per independently verified business outcome**, reliability, performance, and operational burden — without rigging the result for either implementation.

## Classification

**ARCHITECTURAL** — new multi-service system, schema, external simulators, and experimental methodology. Full Pre-Flight + Ralph Loop (one task per iteration, gates green before commit).

---

## Status

| Metric | Value |
|---|---|
| Total tasks | 69 |
| Completed | 26 |
| In progress | 0 |
| Remaining | 43 |
| Current milestone | **M2 — Python implementation** |
| Next task | **5.6 Self-verification read-back** (Phase 2) |
| Last commit | task 5.5 — Prometheus metrics |

Milestones:

| ID | Milestone | Tasks |
|---|---|---|
| M0 | Foundation (scaffold, config, compose, DB, CI) | 0.1 – 0.7 |
| M1 | Contract, workload, simulator, verifier | 1.1 – 4.4 |
| M2 | Python implementation | 5.1 – 5.7 |
| M3 | n8n implementation | 6.1 – 6.7 |
| M4 | Controller, cost ledger, metrics, reports | 7.1 – 9.3 |
| M5 | End-to-end validation & evidence | 10.1 – 10.8 |
| M6 | Documentation & final summary | 11.1 – 11.5 |

**MVP release gate:** M0–M5 complete with recorded evidence. M6 documentation can run in parallel but must be finished before publication.

---

## Plan review corrections (applied)

The first draft of this plan had 8 blocking defects. They are now encoded in the tasks below. Full analysis: [`docs/plan-review.md`](./docs/plan-review.md).

| ID | Defect | Correction in this plan |
|---|---|---|
| B1 | Shared CRM state across runs | Per-run reset + `run_id` scoping; comparison refuses mismatched dataset/contract (D21) |
| B2 | Implementations could write CRM state directly | Three schemas + roles; implementations get `app` only (D22) |
| B3 | Frozen expected outcome cannot model faults | Scenario-aware expectations derived from observed enrichment (D23) |
| B4 | No implementation-side read-back verification | `GET /crm/{key}` + compare before `verified` (D24) |
| B5 | Interruption test had no ack protocol | Synchronous `ingest_receipts` before 202; redeliver non-terminal (D25) |
| B6 | Cost categories double-counted | Explicit ledger algebra; retry/failure are subsets (D26) |
| B7 | Duplicate delivery vs repeat lead conflated | Separate modes + deterministic last-write-wins (D27) |
| B8 | Intake parity (sync vs async) | Both persist receipt and return 202, then process async (D33) |

---

## Decisions & Assumptions (resolved)

| # | Ambiguity | Decision | Why |
|---|---|---|---|
| D1 | PRD allows Python **or Go**; master prompt says Python | **Python 3.12 + FastAPI** | Master prompt is more specific; one runtime for controller + CRM simulator. |
| D2 | PRD §12 describes a dashboard; master prompt says no frontend until engine works | **No dashboard in MVP.** JSON + Markdown reports are the interface. | Credits the benchmark before the UI; PRD §14 "Included" omits dashboard. |
| D3 | n8n license / execution cost | **Self-hosted n8n = $0 license** (Sustainable Use License, internal use). Only infrastructure is charged. | Do not fabricate SaaS plan pricing. |
| D4 | How to price self-hosted infrastructure | Explicit **per-container $/hour** in `configs/cost-model.yaml`, allocated by measured wall-clock. | Deterministic, auditable, clearly labeled as an assumption. |
| D5 | Human intervention & maintenance are not machine-measurable | Store **manual log entries** (`maintenance_records`) via a documented procedure; report `null` + "not measured" when absent. Never invent values. | PRD §8.4 and master prompt §6. |
| D6 | "Worker/process interruption" is platform-specific | Canonical test = **restart the implementation container mid-run + controller re-delivers non-terminal events** using receipts. Python recovers from durable Postgres state; n8n uses execution persistence + redelivery. | Deterministic and fair; at-least-once semantics documented. |
| D7 | "Timeout" simulation | Simulator **delays past the client timeout** and still records the call. | Makes timeout observable and cost-accountable. |
| D8 | Duplicate definition | Two kinds: **duplicate delivery** (same `event_id`) and **repeat lead** (new `event_id`, same normalized email). | Idempotency must cover both. |
| D9 | Business key | Normalized email (trim + lowercase). One CRM record per business key. | Natural CRM dedupe key. |
| D10 | CRM duplicate detection vs DB uniqueness | CRM enforces `UNIQUE(run_id, business_key)` **and** every create/update attempt is written to `sim.crm_audit_log`. Verifier inspects both. | Prevents duplicate rows but still exposes duplicate-create behavior. |
| D11 | LLM usage | **Excluded from the MVP workflow.** Ledger has an LLM category that stays zero. | Master prompt §16.11. |
| D12 | Invalid inputs | Correctly rejected invalid inputs are reported separately and are **not** counted as verified outcomes. | PRD outcome definition requires validation to pass. |
| D13 | Verification responsibility | Each implementation performs a read-back self-check, but the **authoritative verdict comes only from the external verifier** reading CRM state. | PRD FR-04. |
| D14 | P99 latency | Report P95 when `n ≥ 100`; P99 only when `n ≥ 1000`; otherwise `insufficient_sample`. | Avoid noisy statistics. |
| D15 | Equivalent infrastructure | Both implementation containers get identical CPU/memory limits in Compose; n8n's Node overhead is documented, not hidden. | Fairness with transparency. |
| D16 | Notification service | Optional stub, **disabled by default**; when enabled it writes a counted audit side effect. | PRD FR-02. |
| D17 | Host port 5432 | Postgres published on **5433** (5432 already used on this machine); internal Compose networking still uses 5432. | Environment check. |
| D18 | PRD filename typo | `prd,md` renamed to `PRD.md`; content preserved. | Repo hygiene (done). |
| D19 | Reporting scope | Comparison reports **never declare a winner from one metric**. | PRD §12, master prompt §12. |
| D20 | Git | Git repo initialized; atomic conventional commits once local gates pass. | Reports need commit hashes; AGENTS.md §6. |
| D21 | Run isolation | Each run resets `sim` + `app` state and uses a unique `run_id`; dataset (event IDs) is reused across implementations. Verifier and comparison are scoped by run/contract/dataset. | Prevents the second implementation from measuring update paths. |
| D22 | DB privilege separation | Schemas `bench`, `sim`, `app` with separate roles. Implementations can only access `app`. Verifier is read-only on `bench` + `sim`. | Implementations must not bypass the CRM API. |
| D23 | Fault expectations | `base_expected_outcome` + scenario policy + observed enrichment responses determine the expected terminal state. | One frozen success row is wrong under faults. |
| D24 | Self-verification | Both implementations read the CRM back and compare before marking `verified`; mismatch → retry once → `escalated`. | PRD workflow step 7. |
| D25 | Interruption receipts | `app.ingest_receipts` written before 202; controller redelivers receipts without a terminal state. | Makes recovery measurable. |
| D26 | Cost algebra | `total = api + infra + human + maintenance`; retry/failed are **subsets**, never added. | Avoid inflating the headline metric. |
| D27 | Repeat-lead convergence | CRM enforces last-write-wins by `received_at`, tie-break by `event_id`; stale writes return `409`. | Deterministic outcome under concurrency. |
| D28 | Contract version | `contract_version` stored on every run; reports refuse mismatched contract or dataset hash. | Reproducibility. |
| D29 | n8n implementation style | Standard nodes preferred; Code nodes only where necessary, kept small and documented. n8n's fixed retry interval is documented, not faked into exponential backoff. | PRD fairness rule. |
| D30 | Statistics | Repetitions: 3 for small/medium, 1 for large (configurable). Report median + min/max (or IQR), sample size, cold vs steady state. | PRD §9 statistical discipline. |
| D31 | Denominators | Report completion over all attempted and over valid attempted; invalid handling separately. | Avoid misleading rates. |
| D32 | License | **MIT** default (pending confirmation) + `LICENSE` file. | Repo claims open-source but had no license. |
| D33 | Intake parity | Both implementations persist a receipt, return 202, then process asynchronously. Python uses a bounded worker pool; n8n uses early "Respond to Webhook". | Makes latency/interruption comparable. |
| D34 | Error taxonomy | Transient (timeout/429/5xx/reset) → bounded retry; malformed → one retry then degrade; 401/403 → immediate escalation; 429 honors `Retry-After`. | Explicit recovery policy. |
| D35 | **External API simulation** | **Mockoon 9.11.0 (pinned) simulates the enrichment API.** The CRM simulator stays a thin custom FastAPI service backed by PostgreSQL. | User directive: remove custom enrichment mock code, keep stateful CRM semantics. |
| D36 | Mockoon determinism | Fixed committed domain catalogue in a data bucket; **no faker/random helpers**; rules keyed on `event_id` + `X-FlowBench-Attempt`; one environment file per fault scenario; restart resets bucket state. | Mockoon's random helpers are not seedable. |
| D37 | Mockoon call logging | Enable `--log-transactions`; controller ingests `/mockoon-admin/logs` into `sim.simulator_request_log`. No custom tap/proxy. Per-call duration is not in Mockoon logs, so configured latency + end-to-end latency are used and labeled. | Simplification without losing call/status/attempt accounting. |
| D38 | Fault ownership | Enrichment faults → Mockoon responses/latency; CRM faults → CRM service admin hooks; duplicate delivery + interruption → controller. | Clear boundary and reproducible scenario setup. |
| D39 | Correlation contract | Both implementations send `X-FlowBench-Run-Id`, `Event-Id`, `Implementation`, `Attempt` on every external call. | Lets Mockoon logs be attributed without trusting implementation cost claims. |
| D44 | Implementation A topology | n8n **queue mode**: 1 main, 1 worker, Redis, PostgreSQL. No multi-main (Enterprise-only), no autoscaling, no extra workers. | Reliability and fault recovery are core benchmark dimensions; regular mode has no queue-based recovery to measure. |
| D45 | Queue-mode pinning | Lock 60 000 ms, renewal 10 000 ms, stalled check 30 000 ms kept at documented defaults; `N8N_EXECUTIONS_QUEUE_RECOVERY_INTERVAL` lowered **180 min → 1 min**. | The default check interval exceeds any run, so a crashed execution would never even be amended. It is a **recovery-check** interval, not a retry interval, and must never be described as one. |
| D46 | Redis durability | AOF `everysec`, RDB disabled. A hard kill may lose ≤1 s of queued jobs. | One persistence mechanism, one documented loss window, measured by the Redis-interruption fault. |
| D47 | No exactly-once claim, no auto-retry | Queue mode marks a crashed execution `crashed` and does not re-run it (`maxStalledCount: 0` is hardcoded in `scaling.service.js`). CRM idempotency + audit log remain the only source of truth for side effects. | A worker can commit a CRM write then die before acknowledging the job; a replayed write must still collapse to one outcome. |
| D48 | Expanded fault matrix | Add **worker interruption**, **main interruption**, **crash-after-CRM-write**, and **Redis interruption** as separate faults; keep duplicate delivery distinct. | Each fails a different component of the async architecture; collapsing them hides the interesting result. |
| D49 | Infrastructure cost parity | n8n's cost includes Redis + main + worker; Python's includes its broker + worker. Shared Postgres is allocated by a single documented rule. | Hiding Redis or charging shared DB inconsistently would bias the comparison. |
| D50 | Async parity for B | The Python implementation must separate event intake from processing with durable receipts. | Compare equivalent business guarantees, not identical internal architecture. |
| D51 | Worker-crash expectation | Under `worker-interruption`, n8n's expected terminal state is `crashed` — no verified outcome — unless an implementation-level compensator is added. The Python receipt-based redelivery is the equivalent guarantee and must be described as such. | Verified by a kill probe; hiding the asymmetry would overstate n8n's reliability. |
| D52 | Queue findings are published | The methodology states that implementation A is a properly configured queue deployment and that queue mode does not retry crashed executions. | Prevents a reader from inferring guarantees the measurement never tested. |
| D53 | Durable dispatch ≠ durable completion | Reports separate whether an event was **dispatched** (accepted, queued, eventually handed to a worker) from whether it reached a **verified business outcome**. n8n has the former; it does not have the latter. | This distinction is the benchmark's central claim, and the kill probe proved the two differ. |
| D54 | Native baseline preserved | Implementation A is unmodified n8n queue mode. Any compensating recovery mechanism is a separate labelled experiment (A native, B native + compensator, C Python), never a silent replacement for A. | Adding a compensator would hide the engine's native guarantees and flatter n8n. |
| D55 | Three outcomes per fault | Every fault run records **execution outcome** (success / crashed / failed / pending), **business outcome** (independently verified CRM state), and **operational outcome** (recovery time, intervention, retry attempts, extra cost). Missing dimensions are reported as `not_measured`, never inferred. | A crashed execution may already have produced the correct CRM row, and a successful execution may not have; execution status alone is not the result. |
| D56 | Mechanism probes precede benchmark faults | The four queue faults are first measured with tiny probe workflows and a durable sink; business outcome stays `not_measured` until the CRM simulator (3.2) and verifier (4.1) exist. The sink is never reported as a CRM result. | Measuring engine mechanics before the business contract keeps the two claims separable. |
| D57 | Redis is a hard dependency | With Redis down, n8n intake fails closed (`RemoteProtocolError`) and main + worker exit after ~12 s, restarted by policy. Short outages (3 s) are ridden out. Reported as "no silent loss, full app-tier restart", never as "queue pause". | The cost and recovery model changes completely if Redis loss is priced as a cache blip. |
| D58 | Sample queue state after settle | A killed worker's Bull `active` entry persists for the lock lease plus stalled check (~80–110 s). Queue length is read after `wait` and `active` reach zero, and time-to-settle is recorded. | Sampling at terminal state reports a temporary lock as a permanent leak. |
| D59 | Schema and role separation | `bench` (controller), `sim` (CRM simulator), `app` (implementation) in the `flowbench` database; `n8n` keeps its own database and has CONNECT revoked. The controller may read CRM state and delete run rows for reset, but cannot insert or update CRM state. | Implementations must not bypass the CRM API, and a reset must not be able to fabricate a business outcome. |
| D60 | Migration integrity | Numbered, contiguous, forward-only SQL files. Applied versions and SHA-256 checksums live in `bench.schema_migrations`; editing an applied file, a version gap, or a missing file fails loudly. One transaction per file, guarded by an advisory lock. | Reproducible schema evolution without silently dropping or recreating data. |
| D61 | Role credentials | Migration `0001` creates roles `NOLOGIN`; `make env` generates passwords into `.env`; `make migrate` runs `ALTER ROLE ... LOGIN PASSWORD` with a bound value. No password literal appears in SQL, source, logs, or reports. | A fresh checkout cannot accidentally ship a known password, and missing secrets fail visibly. |
| D62 | Verifier writes nothing | The verifier role has `SELECT` only on `bench` + `sim`. The controller persists the verdict into `bench.verification_results`. | Independence is about reading authoritative state, not about owning the evidence table. |
| D63 | Reset is explicit and per-run | Reset deletes rows for one `run_id` in one transaction, requires `--yes`, and supports `--dry-run`. It never drops tables or touches another run. | Clean repetitions without a destructive global reset or cross-run contamination. |
| D64 | Logical run isolation, not RLS | Isolation uses `run_id`-scoped primary keys plus role grants. Row-level security is deferred until a same-schema multi-tenant requirement exists. | RLS now would add policy complexity without removing a current threat; the role boundary is the primary control. |
| D65 | Stable log schema | Every JSON record carries `timestamp`, `level`, `event`, `component`; correlation fields are present as `null` when absent. Timestamps are ISO 8601 UTC, durations are `duration_ms`. | A report parser never has to special-case a component or guess a missing key. |
| D66 | Correlation minted once | A correlation ID is reused from `X-FlowBench-Correlation-Id` when present, otherwise derived as `<run_id>:<event_id>`, otherwise minted randomly. Downstream services only propagate it. | A restarted or retrying worker recomputes the same ID from the durable pair, so one event stays traceable across components and attempts. |
| D69 | Receipt preserves the explicit ID | `app.ingest_receipts.correlation_id` is NOT NULL and stores the accepted ID verbatim. Redelivery rebuilds context with `from_receipt()`; derivation is only a fallback for legacy rows. | Reusing an inbound ID only in memory loses it on a crash. Persisting it keeps an explicit trace across worker restarts instead of silently switching to the derived value. |
| D70 | Four required CI checks | `lint`, `typecheck`, `unit`, and `integration` run as separate jobs; integration needs the first three. Integration uses a `postgres:17` service and the real migrations, not a schema dump. | Regressions in contracts, schemas, and role boundaries fail automatically before they spread across components. |
| D71 | CI credentials are per-run | The ephemeral Postgres service uses a fixed throwaway admin password; every application-role and n8n password is generated with `openssl rand` into `$GITHUB_ENV`. No `secrets.` reference and no committed role password. | CI needs no repository secrets, and a leaked workflow file grants nothing against a real environment. |
| D72 | Contract v1 frozen before implementations | `lead-crm/v1` defines fields, normalization, taxonomy, canonical JSON/SHA-256, and four duplicate modes; both implementations consume the same fixtures (`tests/fixtures/contract/cases.json`) and the committed JSON Schema. Any normalization/serialization change bumps `contract_version`. | Freezing identity and normalization first prevents the two implementations from drifting into non-comparable business inputs. |
| D73 | Qualification rule frozen plan-verbatim | Tokens are exactly `company_size in {"smb", "mid"}`, `industry != "competitor"` (literal; `software` passes), `confidence >= 0.5`; unavailable enrichment is `None` input. Rule constants live in `flowbench/contract/enrichment.py`, independent of Mockoon catalogue data (3.1). | The plan pseudocode is the business definition; freezing it verbatim — including its surprising literal-competitor semantics — prevents simulator changes from silently redefining "qualified". Any token/threshold change is a rule change measured by the maintenance drill (H2). |
| D74 | Oracle derives from observed attempts, not claims | `scenario_expected_outcome` reduces controller-observed `EnrichmentAttempt` history under a frozen `RetryBudget` (max_attempts=3, malformed_max_retries=1 from profiles); inconclusive histories raise instead of a default degraded verdict. | Observed responses are evidence, expected outcomes are policy (D23/B3). Deriving expectations from simulator logs keeps implementations from grading themselves, while an explicit raise beats a silent wrong expectation when logs are incomplete. |
| D75 | Golden fixtures are hand-authored, never regenerated | Mutation evidence mutates in-memory copies or monkeypatched constants only; regenerating expectations from the code under test is forbidden. Cross-process `PYTHONHASHSEED` runs pin serialization determinism. | A golden file produced by the implementation it tests proves nothing; independent expectations are what make 1.1–1.3 a contract rather than a snapshot. |
| D76 | Distinct events + delivery flags; event-level base outcomes | `bench.workload_events` PK `(run_id, event_id)` forbids duplicate rows, so `duplicate_delivery_pct` flags valid distinct events with `deliveries=2` in the manifest. Base outcomes freeze validity + normalized event (`base-outcome/v1`); enriched expectations finalize under D23 with observed enrichment (3.1 catalogue pending). SplitMix64 sampling replaces `random` for cross-version byte stability. | The schema made the original "duplicate rows" reading impossible; delivery flags preserve the experiment without corrupting identity, and event-level base outcomes avoid inventing catalogue data the generator does not own. |
| D77 | Mockoon fallback: regular routes per domain | CRUD bucket serving did not engage from hand-authored env files on mockoon/cli:9.11.0 (7 variants, empty 200s, buckets parsed). Production shape: generated regular route per catalogue domain (exact frozen payloads) + header-rule responses for faults. | The spike gate existed to decide this empirically; regular routes use only core documented features (rules, latency, logs) all proven live, and exact payloads avoid the CRUD `id`-field contract friction entirely. |
| D78 | CRM winner by business time, applied transactionally | `(received_at, event_id)` decides; `SELECT … FOR UPDATE` per (run_id, business_key) serializes races; audit row written in the same transaction for every decision incl. rejections. | Arrival-order wins would make outcomes scheduling-dependent and unreproducible; business-time LWW plus atomic audit gives deterministic convergence with a complete evidence trail. |
| D79 | Ingestion dedupe by Mockoon transaction UUID | Migration 0007 adds `source_uuid` + partial unique index `(run_id, source_uuid)`; headerless transactions are skipped/counted; configured and observed latency stay in separate columns. | Idempotent paging makes completeness provable (known-count tests) without trusting implementation logs for cost or attempt history. |
| D80 | Verifier dimensions + catalogue-paired expectations | Business/audit/telemetry reported separately; successful enrichment attempts pair with fixed-catalogue payloads by domain (request logs store no bodies); audit replayed through shared `decide()` mapping. | Keeps the oracle independent of the state it checks and prevents missing telemetry from masquerading as full verification. |
| D81 | Fault selection is attempt-window deterministic | Enrichment/CRM faults key on (scenario, attempt) windows from frozen configs; seed stamps fault IDs/lifecycle provenance. Lifecycle evidence is controller-recorded in `bench.fault_events`. | Window rules make injected conditions identical under any scheduling/concurrency, which seed-only randomness over events would not guarantee; separating injection from recovery keeps both implementations measured against the same external conditions. |
| D82 | Fault state is reconciled, expiring, and fail-closed | `reconcile_crm_faults` compares armed rules to expectations and clears stale/expired ones; read/delete failures raise `FaultStateUnavailableError`. Hooks carry optional `expires_at`; re-activation with conflicting content raises; the scenario matrix freezes expected verifier classification for all twelve scenarios. | Seed-only determinism does not protect later runs from a stale hook left by a crashed controller. Expiry plus reconciliation makes cleanup observable and bounds contamination; rejecting contradictory lifecycle transitions prevents idempotency from masking a changed condition. |
| D83 | Python is validated end to end before n8n workflow logic starts | Gates P1/P2 in the sequencing section: Python must pass 5.8, n8n must pass 6.8, before comparative execution. Only infrastructure (6.1) and analysis (8.1) may run in parallel. Contract/oracle/budget/fault changes are methodology changes, never implementation conveniences. | A reference implementation exercised against the frozen contracts gives the harness a known-good subject, but validating it before building the second implementation prevents the first from silently becoming the de facto rulebook. Serial gates keep benchmark bias out of the measurement path. |
| D84 | Adapter timeout and retry composition | A required event-level `Deadline` (profile `total_ms`) is shared by enrichment and CRM; per-phase connect/read and the per-attempt cap are reduced by the remaining budget, and no attempt or backoff starts after it. Backoff jitter is deterministic (SHA-256 of adapter/correlation/retry number). HTTP attempt numbers increment and may be offset by the worker claim generation so a redelivery does not replay attempt 1 faults. CRM `409` is a business outcome, never a transport retry. | Prevents each adapter/attempt from receiving a fresh budget that exceeds the frozen event budget; making the deadline required prevents a caller from silently resetting it; makes backoff reproducible across processes; lets the frozen attempt-window faults apply identically to both implementations; and preserves the single-business-effect guarantee when a response is lost. |
| D85 | Pipeline outcome semantics | Enrichment success → frozen `qualify()` → `qualified`/`not_qualified` row, `SUCCESS`. Unavailable/permanently rejected enrichment → degraded `needs_review` row **and** `ESCALATED`; never a verified outcome. CRM `stale_write` → `SUCCESS` (CRM business time is authoritative). CRM `conflicting_duplicate` → `FAILED`. CRM transport failure → `RETRY` within the worker's bounded generations. The CRM record projection is produced by the implementation and pinned to the independent oracle by tests; the oracle is never imported by production code. One `app.execution_records` row per claim generation records status, window, error class, and recovery action. | Makes the degraded path observable and non-verifiable instead of silently successful; keeps the oracle independent while preventing record drift; gives crash/latency evidence a durable home; and leaves persistent-failure escalation to 5.4 rather than conflating a transport error with a business outcome. |
| D86 | Recovery and escalation boundary | The startup sweep escalates only an **open** receipt with **no live claim** whose durable generation counter already reached `max_attempts`; an unexpired claim is untouched even on its last generation. Retry exhaustion maps to `escalated` (`retry_exhausted`), while non-retryable business outcomes stay `failed`. Escalation writes execution state and the terminal receipt in one transaction. | Exhaustion is a durable fact, not an inference from logs, so a restart reaches the same decision; a live claim may still converge and must not be pre-empted; and conflating an operational escalation with a business rejection would break the verifier's classification and hide work that needs a human. |
| D87 | Metrics are implementation-side and reconcilable | The Python implementation owns its Prometheus tree (`implementations/python/metrics.py`); the harness never counts implementation-internal work. Each `Metrics` instance has its own `CollectorRegistry` so tests cannot collide, and assertions read the rendered exposition text rather than collector internals. Every work series carries `run_id`; a delivery without one is counted under `""` rather than being dropped. Adapter attempt counters increment by the number of HTTP attempts so they reconcile with stored attempt telemetry. | Metrics that merely exist prove nothing; the acceptance is that a scrape agrees with durable state. Registry isolation prevents order-dependent tests, and exposition-text assertions make a rename fail the test that claims to check it. Attribution rules keep unattributable deliveries visible instead of silently lost. |
| D67 | Log redaction | Recursive key denylist for credentials and lead PII, plus DSN-password and `Bearer` token scrubbing in free text. Values become `[REDACTED]`; keys remain. | Prevents a credential or lead record reaching a report, log file, or agent transcript, without changing the record shape. |
| D68 | CLI output is not logging | `flowbench/console.py` provides `out()`/`err()` for human CLI text; libraries and services use structlog. Ruff `T20` fails a bare `print(`. | Keeps one rule enforceable instead of a per-file exception list. |
| D40 | Two-layer economics | Layer A (`cost-model.yaml`) is the deterministic measured ledger; Layer B (`real-world.yaml`) applies researched vendor prices and is always labelled modelled. | Keeps reproducibility and real-world relevance without mixing them. |
| D41 | Cost provenance | Every Layer A price requires `kind` (published / calculated / estimated / not_applicable), source, currency, and units; unknown fees are `not_applicable`, not invented. | Prevents "0.001 because it looks plausible". |
| D42 | Failure economics | Layer B models retry amplification (geometric series) and rate-limit queueing from published limits; retry cost stays a subset of API cost. | Failures and throttling change cost and latency; both must be visible. |
| D43 | CRM per-call cost | `crm_per_call = 0` with `kind: not_applicable`; seat cost is modelled in Layer B. | No published per-call CRM fee was found; a proxy number would be fabricated. |

### Open questions (non-blocking — defaults above apply)

1. **Cost rate values** ($/API call, $/container-hour, $/human-hour) are placeholders until confirmed. They are configurable; re-pricing reuses stored raw usage.
2. **License**: MIT is the default; confirm before publishing.
3. **Dashboard** is deferred. Confirm if it must be added before publication.

---

## Outcome Contract (frozen in task 1.1)

### Contract version

`lead-crm/v1` — stored on every run; comparisons refuse a mismatch.

### Inputs

`LeadEvent`:

| Field | Required | Rules |
|---|---|---|
| `event_id` | yes | UUID; delivery idempotency key |
| `source` | yes | non-empty string, max 64 |
| `received_at` | yes | ISO-8601 UTC; drives last-write-wins |
| `email` | yes | valid email; normalized trim+lowercase; business key |
| `first_name` | yes | non-empty after trim |
| `last_name` | yes | non-empty after trim |
| `company` | no | trimmed; `null` allowed |
| `job_title` | no | trimmed; `null` allowed |
| `country` | no | ISO-3166 alpha-2, uppercased; invalid → validation error |

### Normalization

Trim strings; lowercase email and company; uppercase country; collapse internal whitespace; empty optional fields → `null`.

### Enrichment (Mockoon, deterministic per domain)

`GET /enrich/{domain}` returns `{domain, industry, company_size, confidence}` from a fixed catalogue. No random values. Fault scenarios alter status/latency/body deterministically.

### Qualification (deterministic)

```
qualified = enrichment_status == "enriched"
            and company_size in {"smb", "mid"}
            and industry != "competitor"
            and confidence >= 0.5
```

### Verified outcome (per valid event)

1. Exactly **one** CRM row for `(run_id, business_key)`.
2. Row fields match expected normalized + enriched values (or explicit `unavailable`).
3. `qualification_status` matches the reference rule.
4. No duplicate-create audit entries for the key.
5. No unexpected side effects.
6. The implementation's self-verification agrees with the external verifier (false-success detection).

Invalid event → expected behavior: **rejected, no CRM row, no side effect**; reported separately.

### Duplicate modes

| Mode | Shape | Expected |
|---|---|---|
| `duplicate_delivery` | same `event_id`, identical payload, delivered 2+ times | one row; all deliveries converge |
| `repeat_lead` | new `event_id`, same normalized email, possibly changed fields | one row; deterministic winner by `received_at` (tie: `event_id`) |

### Fault expectation matrix

| Scenario | Expected terminal behavior | Verified? |
|---|---|---|
| Temporary enrichment outage | retries recover; enriched + rule qualification | yes |
| Enrichment rate limit (429) | honors `Retry-After`; recovers within budget | yes |
| CRM timeout | idempotent retry; one correct row | yes |
| Duplicate webhook delivery | one row; both deliveries converge | yes |
| Worker interruption | receipts + redelivery; recover or escalate | per event |
| Malformed enrichment | one retry, then `unavailable` + `needs_review` + `escalated` | no |
| Persistent enrichment outage | bounded stop; `unavailable` + `escalated`; never false success | no |

---

## Architecture

```text
                        Benchmark Controller
                     /          |            \
            Workload Generator  |        Fault Injector
                                |         /           \
                                |   Mockoon env     CRM admin
                                |   (restart)       (fault config)
                                v
                    Event Distribution (202 + receipt)
                       /                        \
                n8n main -> Redis -> worker    Python Flow
                       \                        /
                        \                      /
                  HTTP (correlation headers)
                    /                      \
           Mockoon enrichment          CRM simulator
           (stateless catalogue)      (stateful, sim schema)
                    |                      |
             admin transaction log    request log
                    \                      /
                     sim.simulator_request_log
                                |
                    Independent Verifier (read-only)
                                |
                 Cost + Metrics Collector
                                |
                        JSON / Markdown reports
```

### Service boundaries

| Component | Implementation | Port (host) |
|---|---|---|
| Mockoon enrichment | `mockoon/cli:9.11.0`, environment JSON + data bucket | 8002 |
| CRM simulator | Thin FastAPI + PostgreSQL, stateful, fault hooks | 8000 |
| Python implementation | FastAPI + worker pool | 8001 |
| n8n main | Self-hosted Docker, pinned 3.4.3, `EXECUTIONS_MODE=queue` | 5678 |
| n8n worker | Same image, `worker --concurrency=5` | — |
| Redis | `redis:7-alpine`, Bull queue, AOF `everysec` | 6380 |
| PostgreSQL | Schemas `bench`, `sim`, `app` + `n8n` DB | 5433 |
| Controller / verifier | Python CLI | — |

**Mockoon is not the CRM.** It has no authoritative unique-key semantics, audit trail, or durable state suitable for verification. It simulates the enrichment dependency only.

### Mockoon design (tasks 3.1, 3.5)

- `mockoon/catalog/domains.json`: fixed domain catalogue (domain → industry, company_size, confidence).
- `mockoon/environments/{none,temp-outage,rate-limit,timeout,malformed,persistent-outage}.json`: one environment per scenario.
- Data bucket `enrichment-catalog`; CRUD route `/enrich` exposes `GET /enrich/:domain`.
- Additional rule responses on the CRUD route (the bucket-linked default remains the success response):
  - temporary outage: `X-FlowBench-Attempt ≤ 2` → 500;
  - rate limit: attempt 1 → 429 + `Retry-After: 1`;
  - timeout: response latency 5000 ms;
  - malformed: 200 with invalid JSON;
  - persistent: always 500.
- No `faker`, `oneOf`, or random latency. Scenario files are hashed and recorded in run metadata.
- Scenario selection = restart Mockoon with the chosen env (state resets, setup outside the measurement window).
- Transaction logging enabled; controller ingests `/mockoon-admin/logs` after/during the run.

### Interruption and correlation

- Implementations return 202 only after writing `app.ingest_receipts`.
- Every external call carries `X-FlowBench-Run-Id`, `X-FlowBench-Event-Id`, `X-FlowBench-Implementation`, `X-FlowBench-Attempt`.
- Mockoon logs the headers; the CRM service logs its own requests with the same fields.
- Cost counts come from these independent logs, never from implementation success claims.

---

## Data Model (task 0.4)

| Schema.Table | Purpose |
|---|---|
| `bench.benchmark_runs` | run metadata, config, seed, contract version, versions, timestamps, status |
| `bench.workload_events` | generated dataset; `base_expected_outcome`, duplicate mode, fault class |
| `bench.verification_results` | per-event verifier verdict + violations |
| `sim.crm_records` | **authoritative CRM state** (`UNIQUE(run_id, business_key)`) |
| `sim.crm_audit_log` | every create/update attempt + notification side effects |
| `sim.simulator_request_log` | every enrichment/CRM call: source, correlation IDs, status, timestamp, duration (nullable), fault |
| `app.ingest_receipts` | accepted events (written before 202) |
| `app.execution_state` | durable per-event state (`UNIQUE(run_id, event_id)`) |
| `app.execution_records` | start/end/status/error/recovery/attempt per event |
| `bench.cost_records` | ledger rows derived from usage + assumptions |
| `bench.fault_events` | injected fault metadata + observed behavior |
| `bench.maintenance_records` | manual intervention/maintenance log |

**Roles:** `flowbench_bench` (own `bench`), `flowbench_sim` (own `sim`), `flowbench_app` (own `app`), `flowbench_verifier` (read-only on `bench` + `sim`). Implementations never receive `sim` credentials.

---

## Cost Model (defaults, task 8.1 — illustrative only)

| Category | Default | Notes |
|---|---|---|
| Enrichment API call | $0.002 | per call, including retries |
| CRM API call | $0.001 | per call, including retries |
| Notification call | $0.0005 | only when enabled |
| Infrastructure | $0.05 / container-hour | app containers |
| Postgres | $0.03 / hour | shared |
| Human intervention | $60 / hour | manual log only |
| Maintenance | $75 / hour | manual log only |
| LLM | $0 | unused in MVP |

**Ledger algebra (no double counting):**

```
total_cost       = api_cost + infrastructure_cost + human_cost + maintenance_cost
retry_cost       = subset of api_cost where attempt > 1        (reported, NOT added)
failed_exec_cost = api_cost of failed/escalated events
                   + (execution_duration × infra_rate)         (reported, NOT added)
llm_cost         = 0
```

`cost_per_verified_outcome` returns `null` when verified outcomes = 0. Measured usage is stored separately from estimated dollars.

---

## Task Board

Legend: `[ ]` TODO · `[~]` in progress · `[x]` done. Every task ends with gates green + atomic commit + Section 13 (AGENTS.md learnings) appended.

### M0 — Foundation

- [x] **0.1 Repository scaffold & tooling** — ✅ DONE (`66ba2f3`)
  - Git init, `PRD.md` rename, package tree, `pyproject.toml` (uv), Makefile, `.gitignore`, `.env.example`, hooks, README, smoke test.
  - Evidence: `ruff format --check`, `ruff check`, `mypy` strict, `pytest` green.

- [x] **0.2 Configuration, profiles & real-world evidence** — ✅ DONE
  - Scope: `flowbench/config/` (Pydantic v2 models, strict loader, env overrides,
    `python -m flowbench.config` CLI); `configs/{small,medium,large}.yaml`;
    `configs/cost-model.yaml` with per-value provenance; `configs/faults/*.yaml`
    (9 scenarios); `configs/real-world.yaml` (Layer B); `flowbench/research/`;
    `docs/research/real-world-pricing-and-limits.md`.
  - Evidence: 50 unit tests green; Ruff clean; mypy strict clean; `validate`
    reports 3 profiles / 9 faults / 25 researched prices / 13 rate-limit
    profiles / 3 economics scenarios. Every Layer A price has provenance and
    every cited URL appears in the research document (enforced by tests).
  - Research gate: prices and limits fetched from vendor pages on 2026-12-03
    (two pages required a headless render); unknowns recorded as `null` /
    `not_applicable`, never guessed. Layer A (measured) and Layer B (modelled)
    are separate files and separate CLIs.
  - Test phase: UNIT.
  - Depends: 0.1.

- [x] **0.3 Docker Compose topology** — ✅ DONE
  - Scope: Postgres (5433), Redis (6380), Mockoon (9.11.0), CRM sim (:8000),
    Python impl (:8001), n8n main (:5678) + worker, simulator log ingestion;
    shared network; resource limits; healthchecks; volumes.
  - Delivered: benchmark-owned `postgres:17-alpine` (17.12) and `redis:7-alpine`
    (7.4.8); n8n 3.4.3 main + worker in queue mode against the dedicated `n8n`
    database; loopback-only ports; 1 GiB/1 CPU for n8n main and worker,
    1 GiB/1 CPU Postgres, 256 MiB/0.5 CPU Redis; named volumes; healthchecks;
    `make up` creates `.env` with a generated `N8N_ENCRYPTION_KEY` and starts
    the stack without recreating healthy services.
  - Evidence (`docs/operations/queue-mode-verification.md`): Postgres shows two
    n8n clients and no SQLite file; `EXECUTIONS_MODE=queue`; a webhook execution
    stays `new` in `bull:jobs:wait` while the worker is stopped and completes
    when it returns; history and published workflow survive a main restart.
  - Recovery finding: a hard-killed worker leaves the execution `crashed` and
    the job is never retried (`maxStalledCount: 0`, hardcoded in
    `scaling.service.js`). Recorded as D47/D51, not smoothed over.
  - Test phase: INTEGRATION.
  - Depends: 0.2.

- [x] **0.3b Queue-mode fault matrix (native baseline)** — ✅ DONE
  - Scope: four mechanism probes against unmodified n8n queue mode — worker
    interruption, main interruption, crash after durable write, Redis
    interruption — recording execution, business and operational outcomes.
  - Delivered: `flowbench/faults/` (`model`, `docker`, `workflows`, `harness`,
    `scenarios`, CLI), four probe workflows, `probe.side_effect_attempt` sink,
    unit tests for outcome classification, and
    `docs/operations/fault-matrix.md`.
  - Evidence (`reports/samples/queue-fault-matrix-2026-12-04.json`): worker
    kill → `crashed`, 0 retries, 2/2 runs; crash after write → `crashed` with
    the write surviving exactly once; main kill mid-intake → 34/100 and 45/100
    acknowledged, 0 acknowledged deliveries lost, 0 duplicates; Redis down →
    intake fails closed (`RemoteProtocolError`) and main + worker restart.
  - Findings: execution status is not the business result; Redis is a hard
    dependency, not a cache; a killed worker's Bull `active` entry survives
    ~80–110 s (lock lease + stalled check), so queue length must be sampled
    after settle.
  - **Business outcome is `not_measured` for every observation** (D56). The
    probe sink is not the CRM contract.
  - Test phase: INTEGRATION.
  - Depends: 0.3.

- [x] **0.4 Database schema, roles & migrations** — ✅ DONE
  - Scope: numbered SQL migrations; `scripts/migrate.py`; schemas `bench`/`sim`/`app`;
    roles + grants; all tables from Data Model; `UNIQUE(run_id, business_key)`,
    `UNIQUE(run_id, event_id)`; privilege tests.
  - Delivered: `db/migrations/0001`–`0005` (schemas/roles, bench, sim, app, grants);
    `flowbench/db/{env,migrate,reset}.py`; `scripts/migrate.py`;
    `scripts/reset_run.py`; `docs/operations/database.md`.
  - Evidence (2026-12-04, PostgreSQL 17.12): **12 integration tests green**.
    Clean database initialises with 13 tables; re-run is a no-op; a changed
    checksum and a missing applied file both fail clearly; real-role connections
    prove `flowbench_app` cannot read/write `sim` or `bench`, the verifier is
    read-only, and `n8n` cannot connect to the `flowbench` database at all.
    Two runs share event/business keys; duplicates inside one run fail; a reset
    removes only the target run.
  - Isolation: `n8n` keeps its own database and credentials. After migration it
    still had 6 workflows, 159 executions, and `probe.side_effect_attempt`; all
    containers healthy.
  - Test phase: INTEGRATION.
  - Depends: 0.3.

- [x] **0.5 Structured logging & correlation IDs** — ✅ DONE
  - Scope: shared JSON logger (run_id, execution_id, event_id, implementation,
    attempt, scenario, outcome, duration); middleware pattern; no bare `print`.
  - Delivered: `flowbench/logging/` (`context`, `config`, `middleware`,
    `redaction`); `flowbench/console.py`; `docs/operations/observability.md`;
    `tests/test_logging.py`.
  - Evidence (2026-12-04): **18 unit tests and 14 PostgreSQL integration tests green**. Records parse as JSON and
    carry the base fields plus every correlation field (null when absent).
    Timestamps are UTC. An inbound correlation ID is reused; a missing one is
    derived as `<run_id>:<event_id>`; a redelivery after a simulated worker
    restart recomputes the same value. Credentials, DSN passwords, bearer
    tokens, and lead PII are redacted recursively. Explicit inbound IDs survive
    a durable receipt round-trip and a simulated worker restart; migration
    `0006` makes `app.ingest_receipts.correlation_id` NOT NULL. One event was
    traced across controller → Python → CRM component loggers (in-process
    simulation of the propagation contract) with a single correlation ID and
    distinct components. Ruff `T20` is enabled and the source tree contains no
    bare `print(`.
  - Test phase: UNIT.
  - Depends: 0.1.

- [ ] **0.6 License & repository hygiene**
  - Scope: `LICENSE` (MIT pending confirmation), README license note.
  - Acceptance: license file present; README links it.
  - Test phase: DOCS.
  - Depends: 0.1.

- [x] **0.7 CI pipeline** — ✅ DONE
  - Scope: `.github/workflows/ci.yml` — lint, typecheck, unit tests; integration
    job with Postgres service; no secrets; artifacts on failure.
  - Delivered: `.github/workflows/ci.yml` (four jobs), `scripts/ci_bootstrap_postgres.py`,
    `tests/test_ci_workflow.py`, `docs/operations/ci.md`, `make ci`.
  - Evidence (2026-12-04): workflow parses and the structural tests assert the
    four jobs, pull-request/main triggers, `make lint` / `make typecheck` /
    unit pytest, PostgreSQL 17 service, migration + bootstrap steps, JUnit
    upload on failure, and **no `secrets.` reference**. `make ci` passes locally
    (lint + mypy + unit). The CI bootstrap script was exercised against a
    throwaway role/database and cleaned up; the guard refuses to run outside CI
    without `--force`, so the real n8n role is untouched.
  - Test phase: CI.
  - Depends: 0.5.

### M1 — Contract, workload, simulator, verifier

- [x] **1.1 Lead event contract & validation** — ✅ DONE
  - Scope: `flowbench/contract/models.py` (Pydantic v2), normalization, validation errors, business-key function, `contract_version`, duplicate modes.
  - Delivered: `flowbench/contract/models.py` (`LeadEvent`, taxonomy, canonical JSON + SHA-256 `payload_hash`, `classify_duplicate_modes`); `flowbench/contract/lead_event.schema.json` (committed artifact, test-enforced equality); `tests/fixtures/contract/cases.json` (3 valid, 20 invalid, 1 four-mode duplicate sequence); `tests/test_contract.py`; `docs/contract.md` (freeze spec both implementations mirror).
  - Semantics frozen: business key = normalized email; email domains keep `www.` while `company_domain` strips it; `country` must be one of 249 assigned ISO alpha-2 codes; `received_at` requires an offset and normalizes to UTC; same `event_id` with different content is `conflicting_duplicate`, never a silent redelivery. Flagship messy input hashes to `7aa18db7…bf310`.
  - Evidence (2026-12-05): **45 contract tests green** (valid/missing/bad-email/bad-country/whitespace/unicode + boundaries); 170 unit + 14 integration overall; lint/mypy clean.
  - Test phase: UNIT.
  - Depends: 0.2.

- [x] **1.2 Qualification rules** — ✅ DONE
  - Scope: pure `qualify(enrichment)` with frozen rule; boundary tests (0.49/0.50, competitor, unavailable, sizes).
  - Delivered: `flowbench/contract/enrichment.py` (`EnrichmentResult`, `qualify()`, frozen constants, parse taxonomy); `flowbench/contract/enrichment.schema.json` (committed artifact, equality-tested); `tests/fixtures/contract/qualification_cases.json` (14 decision cases + 10 malformed cases); `tests/test_qualification.py`; qualification section in `docs/contract.md`.
  - Rule (plan pseudocode verbatim): enriched and `company_size in {"smb", "mid"}` and `industry != "competitor"` and `confidence >= 0.5`. Only the literal industry `competitor` fails — `software` is a prospect industry. Unavailable/malformed-after-retry passes `None` → `enrichment_unavailable`; 1.3 maps that to the degraded `needs_review` row. All failing reasons are reported in frozen order.
  - Evidence (2026-12-05): **31 qualification tests green**; 201 unit + 14 integration overall; lint/mypy clean; every rule branch covered.
  - Test phase: UNIT.
  - Depends: 1.1.

- [x] **1.3 Reference expected-outcome evaluator** — ✅ DONE
  - Scope: `base_expected_outcome(event, enrichment)` + scenario-aware expectation function (D23); used to freeze dataset expectations and by the verifier.
  - Delivered: `flowbench/contract/outcomes.py` (`base_expected_outcome`, `scenario_expected_outcome`, `EnrichmentAttempt`, `RetryBudget`, `ScenarioKind` mirroring the 12 fault configs, `ExpectedOutcome`/`ExpectedCrmRecord`); `tests/fixtures/contract/expected_outcome_cases.json`; `tests/test_outcomes.py`; evaluator section in `docs/contract.md`.
  - Semantics: expectations derive only from frozen contracts + scenario + controller-observed attempts (never implementation claims). Any success → enriched; malformed/transient budget exhaustion or persistent-outage all-fail → degraded (`unavailable` + `needs_review` + `escalated`); invalid event → `rejected` with no row; inconclusive histories and unknown scenarios raise explicitly. `superseded`/winner selection stays dataset-level (2.1/4.1).
  - Evidence (2026-12-05): **32 evaluator tests green** (19 scenario + 1 invalid + 6 error fixtures, purity, custom budgets, enum↔config mirroring); 233 unit + 14 integration overall; lint/mypy clean.
  - Test phase: UNIT.
  - Depends: 1.1, 1.2.

- [x] **1.4 Contract test suite** — ✅ DONE
  - Scope: consolidate 1.1–1.3; golden fixtures; duplicate modes; contract version.
  - Delivered: `tests/test_contract_suite.py` (15 tests); consolidation section in `docs/contract.md`.
  - Evidence: golden inventory agrees with all frozen constants across the three fixture files; schema-required fields are behaviorally equivalent to parser `missing_field` failures; full event→enrichment→qualification→outcome chain agrees on shared fixtures; mutation tests (input/hash/schema copies + monkeypatched threshold, eligible sizes, country set, retry budget) prove goldens catch rule changes — committed fixtures are never mutated or regenerated from the implementation; five repeated suite evaluations digest identically and the flagship hash is stable across subprocesses with different `PYTHONHASHSEED` values.
  - Test phase: UNIT.
  - Depends: 1.3.

- [x] **2.1 Deterministic workload generator** — ✅ DONE
  - Scope: `benchmark/workload.py` — events count, `duplicate_delivery_pct`, `repeat_lead_pct`, invalid %, seed; stable ordering; writes `bench.workload_events` + JSON manifest.
  - Delivered: `benchmark/workload.py` (`generate_workload`, `manifest_dict`/`manifest_json`/`write_manifest`, `persist_workload_events`); `docs/operations/workload.md`; `tests/test_workload.py`; `tests/test_workload_integration.py`.
  - Semantics (D76): dataset rows are *distinct* events (PK `(run_id, event_id)`), so duplicate delivery is a delivery flag (`deliveries=2`, mode `duplicate_delivery`) on that share of valid events — the controller performs the second delivery. Sampling uses a local SplitMix64 PRNG (same seed ⇒ byte-identical manifest on any Python version). Round-half-up counts stay within ±1 event; impossible combinations raise. Base outcomes are `base-outcome/v1` event-level records (rejected expectation for invalids; normalized event + business key for valids) — enriched expectations finalize via D23 scenario policy at verification time, since the 3.1 catalogue does not exist yet.
  - Evidence (2026-12-05): small profile ⇒ 90 base + 5 repeat + 10 duplicate-flagged + 5 invalid of 100; **11 unit + 1 integration tests green** (259 unit + 15 integration overall); byte-identical manifests across repeated generation.
  - Test phase: UNIT (+1 integration persistence test).
  - Depends: 1.1.

- [x] **2.2 Dataset manifest & hash** — ✅ DONE
  - Scope: canonical JSON (sorted keys) + SHA-256; stored on the run; both implementations consume the same manifest; contract version included.
  - Delivered: `dataset_hash`/`hash_manifest_text`/`record_dataset_hash`/`assert_run_matches_dataset` in `benchmark/workload.py`; golden-pin + tamper tests in `tests/test_workload.py`; run-hash integration test in `tests/test_workload_integration.py`.
  - Semantics: hash covers exact canonical manifest bytes (sorted keys, indent 2, trailing newline, contract version inside manifest). Small-profile golden hash `d18abaf3…feed1a9297` pinned. `assert_run_matches_dataset` refuses unknown runs, contract-version mismatches, and hash mismatches (D28).
  - Evidence (2026-12-05): hash stable across subprocesses with different `PYTHONHASHSEED` values; payload/text tampering detected; stale/wrong-version run rows refused on real PostgreSQL. 262 unit + 16 integration green overall.
  - Test phase: UNIT (+integration).
  - Depends: 2.1.

- [x] **3.1 Mockoon enrichment environment & catalogue** *(spike gate)* — ✅ DONE (gate passed via documented fallback)
  - Scope: pin `mockoon/cli:9.11.0`; fixed domain catalogue; data bucket + CRUD route `/enrich/:domain`; scenario environment files; Docker service; API contract doc.
  - Delivered: `mockoon/catalog/domains.json` (12 domains), `scripts/build_mockoon_env.py` (deterministic env generation), `mockoon/environments/none.json` + `rate-limit.json`, `mockoon` compose service (loopback 18080, token env, healthcheck), `scripts/mockoon_spike_probe.py`, `docs/operations/mockoon-spike.md`, static + live tests (12).
  - Gate evidence (2026-12-05): same domain byte-identical across calls and container restart; header rules target event+attempt (429/429/200 + Retry-After); malformed body verbatim; slow latency 1500 ms configured → 1505–1548 ms observed; unknown domain 404; admin transaction logs ingestible with distinguishable attempts; scenario env switching by restart proven.
  - CRUD finding: hand-authored data-bucket CRUD environments returned empty 200s across 7 probed variants on 9.11.0 while buckets parsed cleanly. Per the pre-documented fallback (D77), production shape is one regular route per catalogue domain with exact contract payloads + layered rule responses. Migrating later is a builder-only change.
  - Test phase: INTEGRATION.
  - Depends: 0.3, 1.3.

- [x] **3.2 CRM simulator (custom, stateful)** — ✅ DONE
  - Scope: `POST /crm/upsert` (last-write-wins by `received_at`, tie `event_id`; `409` stale), `GET /crm/{business_key}`, `GET /health`; writes `sim.crm_records` + `sim.crm_audit_log`; correlation headers.
  - Delivered: `simulator/crm/` (pure `decide()` core in `service.py`, FastAPI app in `app.py`), `simulator/Dockerfile`, `crm` compose service (loopback 18100, sim-role DSN, healthcheck), `docs/operations/crm-simulator.md`, decision + integration tests (11).
  - Semantics (D78): winner by `(received_at, event_id)` business time — never arrival order — applied transactionally per key; exact redelivery → idempotent 200 `duplicate`; same identity/different payload → 409 `conflicting_duplicate`; smaller key → 409 `stale_write` with no state change. Every attempt appends one audit row in the same transaction; run isolation on every read/write with DB uniqueness backstop. Logs carry correlation fields and key hashes only, never raw business keys/payloads.
  - Evidence (2026-12-05): two upserts → one row + two audit entries; stale rejected without modification; wrong key separate row; live container probe (health/create/stale/read-back, zero raw keys in logs). 275 unit + 26 integration overall after full gate run.
  - Test phase: INTEGRATION.
  - Depends: 0.4.

- [ ] **3.3 Optional notification stub**
  - Scope: `POST /notify`; disabled by default; when enabled writes an audit side effect and a request-log row.
  - Acceptance: disabled → no side effects; enabled → exactly one audit row per send.
  - Test phase: INTEGRATION.
  - Depends: 3.2.

- [x] **3.4 Call logging & Mockoon log ingestion** — ✅ DONE
  - Scope: enable `--log-transactions`; controller pages `/mockoon-admin/logs` into `sim.simulator_request_log`; CRM middleware logs its own calls; response bodies capped; correlation fields parsed.
  - Delivered: migration `0007` (`source_uuid`, `execution_id`, `configured_latency_ms`, partial unique index); `simulator/ingest.py` (parse/classify/paginate/ingest + configured-latency loader); CRM self-logging middleware (observed durations); `docs/operations/call-logging.md`; unit + integration tests (16 new).
  - Semantics (D79): ingestion idempotent by `(run_id, source_uuid)`; headerless transactions (healthchecks) skipped and counted; enrichment rows carry configured (not observed) latency since Mockoon exposes no duration; CRM rows carry observed durations; fault taxonomy is server-side only (`http_<status>`, `malformed_response`, `malformed_request`) — client timeouts are not inferable from Mockoon logs and are left to verifier-side reconciliation. No bodies stored in the log table.
  - Evidence (2026-12-05): known set of 7 probe requests (200/429/404 + slow/malformed) ingested exactly once each; re-ingestion inserted 0; CRM self-log rows verified with duration/execution-id/attempt. 282 unit + 28 integration overall.
  - Test phase: INTEGRATION.
  - Depends: 3.1, 3.2.

- [x] **3.5 Deterministic fault engine** — ✅ DONE
  - Scope: scenario registry; Mockoon env selection (restart); CRM fault hooks (`POST /admin/faults`, token-protected, local only); rules keyed on `event_id` + attempt; `fault_events` records.
  - Delivered: `benchmark/fault_engine.py` (registry over all 12 configs validated against `ScenarioKind`, pure `select_attempt_fault`/`plan_attempt_faults`, seed-stamped fault IDs, lifecycle persistence on `bench.fault_events`, CRM hook client), all six Mockoon scenario envs from the builder, CRM admin hooks (fail-closed token, delay/status rules scoped by run/event/attempt), `docs/operations/fault-engine.md`.
  - Semantics (D81): attempt-window selection is event- and scheduling-independent (same conditions regardless of completion order); engine injects conditions only — recovery policy stays with implementations/profiles; lifecycle selected→activated→observed→cleared records controller-side evidence (dispatch/deadline/delivery), never inferred from simulator logs; activation cannot mutate workload, rules, or oracle.
  - Evidence (2026-12-05): live probes per env (temp 503/503/200, persistent 503@attempt3, malformed verbatim, timeout client-timeout, rate-limit 429→200); CRM hook tests (injected 504 writes nothing but middleware-logs, delay lands after ≥300 ms, wrong token 401, unset token 503); lifecycle persistence on real PostgreSQL. 293 unit + 54 integration overall.
  - Test phase: INTEGRATION.
  - Depends: 3.1, 3.2, 3.4.

- [x] **3.6 Simulator & fault scenario suite** — ✅ DONE
  - Scope: all twelve frozen scenarios (not just Mockoon env variants), cross-implementation plan equivalence, complete lifecycle evidence, cleanup/reset isolation, verifier classification, operational failure paths.
  - Delivered: `benchmark/fault_suite.py` (twelve-scenario matrix cross-checked against the config registry, implementation-blind plans, `condition_fingerprint`, expectation cases incl. unresolved/insufficient-evidence), lifecycle completion validation + conflicting re-activation rejection in `benchmark/fault_engine.py`, CRM rule expiry + clear-all endpoints, `reconcile_crm_faults`/`require_clean_crm_faults`/`clear_all_crm_faults` (fail closed on read or delete failure), `tests/test_fault_suite.py` (14 unit), `tests/test_fault_scenario_suite.py` (consolidated 12-scenario run + failure modes + restart/expiry/scoping), `docs/operations/fault-engine.md` updates.
  - Acceptance evidence (2026-12-07): consolidated run executes every scenario end to end against real PostgreSQL + CRM simulator — clean-state guard, deterministic plan, selected→activated→observed→cleared records, controller/simulator evidence, independent verifier, strict `verification/v1` schema validation, clean state between runs. `unresolved` (open receipt) and `insufficient_evidence` (no attempts) stay distinct; malformed exhaustion yields the conforming degraded escalated row; crash-after-write verifies business but reports incomplete telemetry. Controller restart keeps the expected rule, simulator restart surfaces `missing`, unreachable/undeletable hooks raise. 307 unit + 62 integration green.
  - Semantics (D82): fault clearance is reconciled and observable, not assumed; expiry bounds stale-hook lifetime; lifecycle idempotency rejects contradictory content; every scenario's expected classification is frozen in the matrix.
  - Test phase: INTEGRATION.
  - Depends: 3.5.

- [x] **4.1 Independent verifier core** — ✅ DONE
  - Scope: `benchmark/verifier.py` reads `bench.workload_events` + `sim.crm_records`/`sim.crm_audit_log` (read-only) + scenario expectations; emits per-event verdicts + violations; never trusts implementation flags.
  - Delivered: `benchmark/verifier.py` (`verify_run`, `persist_verdicts`, catalogue loader, audit replay through the shared CRM `decide()` mapping), `docs/operations/verifier.md`, `tests/test_verifier.py` (10 tests: happy path + persistence + read-only enforcement, field mismatch, missing row, insufficient evidence, degraded/recovery scenarios, duplicate delivery + repeat leads, audit replay mismatch, worker-interruption unresolved, crash-after-write telemetry gap, invalid rejected/accepted, dataset mismatch).
  - Semantics (D80): five verdict statuses; business/audit/telemetry dimensions reported independently (correct row + missing telemetry ≠ fully verified); expected enrichment paired from the fixed catalogue by domain, never from CRM row contents; inconclusive histories → insufficient_evidence, open receipts → unresolved; timeouts never fabricated from Mockoon logs.
  - Evidence (2026-12-05): valid seeded run → all verified; corruptions flip verdicts with named violations; verifier role proven unable to write. 282 unit + 38 integration overall at 4.1 completion.
  - Test phase: INTEGRATION.
  - Depends: 1.3, 3.2.

- [x] **4.2 Verifier detection tests (adversarial)** — ✅ DONE
  - Scope: corrupt DB state and assert detection: missing row, duplicate row, wrong field, incomplete enrichment, wrong qualification, unexpected side effect, false success, stale-write overwrite, cross-run leakage.
  - Delivered: 7 adversarial tests appended to `tests/test_verifier.py`; verifier orphan-side-effect surfacing (`unexpected_side_effect` report violations for CRM/audit keys outside the workload).
  - Evidence (2026-12-05): duplicate create, wrong qualification, incomplete enrichment fields, false success (impostor accepted row), missing audit write, stale-overwrite replay mismatch (4.1), cross-run leakage (run B missing rows despite run A populated), unavailable-enrichment false success — every corruption flips the verdict with a named violation; no false negatives in the suite. 282 unit + 45 integration overall.
  - Test phase: INTEGRATION.
  - Depends: 4.1.

- [x] **4.3 Verifier CLI + JSON output** — ✅ DONE
  - Scope: `python -m benchmark.verifier --run-id`; schema `verification/v1`.
  - Delivered: CLI in `benchmark/verifier.py` (`main`, `canonical_report_json`, `report_acceptable`), committed strict schema `benchmark/verification-v1.schema.json`, `tests/test_verifier_cli.py` (4 tests: exit-code matrix, schema validation, byte determinism, manifest check, persist boundary).
  - Frozen exit codes: 0 = acceptable (all verified/correctly rejected, no violations); 1 = report generated but not acceptable (mismatched/unresolved/insufficient/telemetry gaps/dataset mismatch — statuses preserved distinctly in JSON); 2 = no valid report (unknown run, contract mismatch, bad catalogue, DB/env failure; error JSON on stderr). Logs routed to stderr so stdout carries only canonical JSON; `--output`, `--manifest` (hash check), `--include-receipts`, `--persist` (separate controller connection) supported.
  - Evidence (2026-12-05): valid run exits 0 with byte-identical output across repeated runs and validates against the committed schema; corrupted/insufficient runs exit 1 with distinguishable statuses; missing run exits 2; tampered manifest exits 1 with dataset_hash_matches=false. 282 unit + 49 integration overall.
  - Test phase: INTEGRATION.
  - Depends: 4.2.

- [ ] **4.4 Run isolation & reset harness (implementation-neutral contract)**
  - Scope: reset `sim`/`app`/`bench` per run; enforce `run_id` scoping for any implementation; detect cross-run rows; reuse the same dataset across implementations. The contract must not encode Python- or n8n-specific state assumptions — it applies identically to any implementation writing the shared schemas.
  - Acceptance: run Python then n8n on the same dataset; zero leakage; verifier sees only the current run; repeatability holds across resets; the test fails if reset is skipped or if a run leaks into another.
  - Test phase: INTEGRATION.
  - Depends: 4.1, 0.4.

### Execution sequencing (Phase 2 onward)

The implementation order is deliberately serial on the critical path, with
only infrastructure work allowed to run in parallel. Frozen contracts remain
authoritative; a change here is a benchmark methodology change, not an
implementation convenience.

| Gate | Rule |
|---|---|
| **P1** | Python must pass its end-to-end verifier gate (5.8) before any n8n workflow logic (6.2+) starts. Only 6.1 infrastructure (pinned service, separate DB, import scaffolding) may proceed in parallel. |
| **P2** | n8n must pass its end-to-end verifier gate (6.8) before comparative benchmark execution (7.2+). 7.1's remaining container-lifecycle actions and 8.1's ledger model may proceed in parallel. |
| **P3** | No comparison run may use different retry/timeout budgets, fault definitions, dataset hashes, qualification rules, CRM ordering, or verifier acceptance rules for either implementation. |

Parallel-safe independent work: 6.1 (infra only), 8.1 (cost ledger model from
existing logs), docs, 0.6 repository hygiene, and the optional 3.3 stub.

### M2 — Python implementation

- [x] **5.1 Ingestion API** — ✅ DONE (2026-12-07)
  - Scope: `POST /webhook/lead`; validate/normalize; persist `ingest_receipts` **before** 202; bounded worker dispatch; reject invalid with 422 + stable reason; structured logs. HTTP semantics: new receipt → 202; same event + same canonical hash → 202 with the same `receipt_id`; same event + different hash → 409; invalid payload → 422; receipt persistence failure → 503.
  - Claim semantics: atomic claim commits **before** processing (no open transaction around the handler); `execution_state` records `state`, `attempt` (fencing generation), `worker_id`, `claimed_at`, `lease_expires_at`; a crashed worker's lease expires and the receipt becomes reclaimable; a stale worker's completion is rejected by fencing; workers acquire execution capacity before claiming; the in-memory signal queue is bounded hints only.
  - Acceptance: valid → 202 + durable receipt; invalid → 422; duplicate idempotent; conflict explicit; killed API between receipt commit and processing is recovered after restart; killed worker after claim is reclaimed after lease expiry and yields one business effect; no business logic in the route.
  - Test phase: UNIT + INTEGRATION.
  - Depends: 1.4, 0.5.
  - Evidence: migration `0008_ingest_claims.sql` (stable `receipt_id`, canonical `payload_json`, claim `worker_id`/`claimed_at`/`lease_expires_at`, fencing `attempt`); `implementations/python/ingestion/` (FastAPI route, PostgreSQL receipt store, bounded worker); 10 unit + 6 integration tests, including real SIGKILL after receipt commit and after claim; stale-worker late effect remains one business row; docs at `docs/operations/python-ingestion.md`.

- [x] **5.2 Adapters + bounded retry/timeout (enrichment + CRM)** — ✅ DONE (2026-12-07)
  - Scope: protocols for enrichment and CRM; httpx async clients; explicit connect/read/total timeouts from the profile; max 3 attempts; exponential backoff + jitter; `Retry-After`; error taxonomy (D34); correlation + attempt headers on every call.
  - Acceptance: respx tests prove attempt counts, backoff bounds, `Retry-After` handling, permanent-failure stop; no unbounded retry; timeouts come from the same profile both implementations use.
  - Test phase: UNIT.
  - Depends: 5.1.
  - Evidence: `implementations/python/adapters/` (`settings`, normalized `models`, `retry`, `enrichment`, `crm`); 29 respx tests in `tests/test_adapters_unit.py`; 346 unit tests green overall. One required event-level `Deadline` is shared across both adapters; connect/read/per-attempt timeouts are capped by the remaining budget; backoff jitter is SHA-256-derived (no unseeded RNG); `Retry-After` is capped; `401/403` stop immediately; transport retries are gated by the profile's `retry_on_errors`; CRM `409` is a business outcome and is never retried; attempt headers increment so the frozen fault windows apply; the lost-response → retry → `duplicate` → one-business-effect sequence is proven against the real frozen `decide()` core. Docs at `docs/operations/python-adapters.md`. CI run `47763238023` (Lint, Type check, Unit, Integration on PostgreSQL 17, GitGuardian) all success; PR #2 is stacked on #1 until 5.1 merges.

- [x] **5.3 Workflow processing: qualification, CRM sync, idempotency** — ✅ DONE (2026-12-07)
  - Scope: worker pipeline — enrich (5.2) → `qualify()` from the frozen contract → CRM upsert; `execution_state` upsert with `UNIQUE(run_id, event_id)`; DB transactions; duplicate delivery returns the prior result; repeat-lead convergence via CRM last-write-wins; degraded `needs_review`/`escalated` path when enrichment is unavailable.
  - Acceptance: concurrent duplicate deliveries → one CRM write; crash between steps resumes; no in-memory-only state; qualification/business rules are imported from `flowbench.contract`, never re-implemented here.
  - Test phase: INTEGRATION.
  - Depends: 5.2, 0.4.
  - Evidence: `implementations/python/workflow/` (`record`, `runtime`, `store`, `processor`, `app`); 8 unit + 10 integration tests on real PostgreSQL with the real stateful CRM app and a frozen-contract enrichment double. The worker reaches the receipt terminal state end to end: success → verified row, exhausted/permanent enrichment → degraded `needs_review` row + receipt `escalated`. `qualify()` is imported; the 13-field CRM record projection is implementation-side and pinned to `ExpectedCrmRecord` by a unit test so the oracle stays independent. Concurrent deliveries produce one row with `created`+`duplicate` audit entries; repeat leads converge by business time and record `stale_write`; conflicting duplicates fail loudly. CRM transport failure returns `RETRY`, never a fabricated success. Attempt numbers continue across claim generations (`attempt_window_start`). Execution evidence lands in `app.execution_records`. Docs at `docs/operations/python-workflow.md`.

- [x] **5.4 Recovery & escalation** — ✅ DONE (2026-12-07)
  - Scope: startup sweep of incomplete states; redelivery handling; persistent failure → `escalated`, never false success; recovery metrics.
  - Acceptance: injected crash resumes; exhausted retries → escalated; verifier sees correct/absent state.
  - Test phase: INTEGRATION.
  - Depends: 5.3.
  - Evidence: `PostgresReceiptStore.sweep_recovery()` returns a `RecoverySweep` (`escalated`, `claimable`, `active_claims`, `stale_claims`, `open_total`) and writes execution state + terminal receipt in one transaction; `RecoverySweeper` logs `recovery.swept`; the composed app sweeps before the worker starts. Retry exhaustion now completes `escalated` (`retry_exhausted`); business rejections still complete `failed`. 13 integration tests on real PostgreSQL: exhaustion escalated once and idempotently, active claim untouched even on the last generation, expired claim reclaimable, abandoned claim resumed by generation 2 with one terminal success, crashed final generation escalated rather than replayed, startup sweep in the composed app, terminal receipts untouched, business failure still `failed`. The escalated receipt plus absent CRM row are exactly the evidence the independent verifier consumes; the full verifier cross-check is gate 5.8. Docs updated in `python-workflow.md` and `python-ingestion.md`. 355 unit + 91 integration green.

- [x] **5.5 Prometheus metrics** — ✅ DONE (2026-12-07)
  - Scope: `/metrics` — counters (requests, retries, failures by class), histograms (latency), gauges (in-flight); run_id labels.
  - Acceptance: scrape works; values reconcile with DB counts.
  - Test phase: INTEGRATION.
  - Depends: 5.4.
  - Evidence: `implementations/python/metrics.py` defines an isolated-registry `Metrics` tree (ingest outcomes, claims/releases/fences/completions, in-flight gauge, processing histogram, adapter attempts/failures/call latency, recovery sweeps/escalations/open gauge), all with `run_id` labels; `DEFAULT_METRICS` is the process-wide instance. `/metrics` is mounted on the ingestion app and the composed app. 10 unit tests read values back from the rendered exposition text; 7 integration tests prove reconciliation with durable state: worker completions per status equal `app.ingest_receipts` terminal counts, claims equal claimed receipts, adapter attempts equal the calls the enrichment double observed (transient failure + success = 2 attempts in 1 call), a permanent 401 increments `kind="unauthorized"`, ingest counters match HTTP outcomes, and the composed app reports one startup sweep. Docs at `docs/operations/python-metrics.md`. 365 unit + 98 integration green.

- [ ] **5.6 Self-verification read-back**
  - Scope: after upsert, `GET /crm/{business_key}`; compare fields + qualification + enrichment status; mismatch → one retry → `verification_failed`/`escalated`.
  - Acceptance: bad CRM response → no `verified`; correct response → verified; false-success test passes.
  - Test phase: INTEGRATION.
  - Depends: 5.3.

- [ ] **5.7 Python test suite (unit, integration, faults)**
  - Scope: tests for 5.1–5.6; mocked HTTP boundary; real Mockoon + CRM + Postgres; all 12 frozen scenarios; metrics assertions included (5.5 is part of the Python acceptance criteria, not optional).
  - Acceptance: unit < 60s; integration via compose gate; fault matrix green; no duplicate rows; recovery and escalation are exercised before the verifier gate (P1).
  - Test phase: UNIT + INTEGRATION.
  - Depends: 5.4, 5.5, 5.6, 3.5.

- [ ] **5.8 Python end-to-end verifier gate**
  - Scope: drive the complete Python implementation through the `none` scenario plus the fault matrix on the frozen workload; ingest simulator logs; run the independent verifier (`verification/v1`); assert expected classifications and zero duplicate rows.
  - Acceptance: Python passes before n8n workflow logic begins; evidence archived under `reports/`; any mismatch fixed in Python or the harness — never by loosening the oracle.
  - Test phase: INTEGRATION.
  - Depends: 5.7.

### M3 — n8n implementation

- [ ] **6.1 n8n service + pinned version**
  - Scope: pinned image tag (no `latest`); separate `n8n` DB; auth mechanism verified for that version; import script; health check.
  - Acceptance: n8n healthy; version in run metadata; workflow imports; auth documented.
  - Test phase: INTEGRATION.
  - Depends: 0.3.

- [ ] **6.2 Workflow JSON (functional path)**
  - Scope: Webhook → receipt Postgres insert → **Respond to Webhook 202** → Set/IF validation → Postgres dedup → HTTP enrichment (timeout + retry) → qualification (prefer standard nodes) → HTTP CRM upsert → HTTP CRM read-back → Postgres execution log; exported JSON version-controlled. Code nodes only where necessary and documented.
  - Acceptance: same dataset → identical verified CRM state as Python; JSON re-importable; each Code node documented.
  - Test phase: INTEGRATION.
  - Depends: 6.1, 4.1.

- [ ] **6.3 Idempotency for duplicate delivery & repeat leads**
  - Scope: dedupe by `(run_id, event_id)`; CRM upsert by business key; concurrent duplicates; stale-write handling.
  - Acceptance: duplicate delivery → one row; repeat lead → deterministic winner; audit shows no duplicate create.
  - Test phase: INTEGRATION.
  - Depends: 6.2.

- [ ] **6.4 Retry, timeout & error workflow**
  - Scope: bounded node retries, HTTP timeout, error workflow → log + escalate; no infinite retry; persistent failure visible; fixed-interval retry documented.
  - Acceptance: 429/5xx/timeout recovered per policy; persistent outage escalates; execution log matches.
  - Test phase: INTEGRATION.
  - Depends: 6.3.

- [ ] **6.5 n8n fault-scenario tests**
  - Scope: all seven scenarios; parity assertions vs documented expectations; no duplicate rows; no false success.
  - Acceptance: scenario matrix green; evidence logs saved.
  - Test phase: INTEGRATION.
  - Depends: 6.4, 3.5.

- [ ] **6.6 n8n self-verification read-back**
  - Scope: GET CRM after upsert; IF compare; mismatch → error workflow/escalate; never respond success.
  - Acceptance: bad CRM response → no verified; correct → verified.
  - Test phase: INTEGRATION.
  - Depends: 6.2.

- [ ] **6.7 n8n configuration documentation**
  - Scope: `implementations/n8n/README.md` — credentials, env, import, node-by-node logic, assumptions, license, Node/PG overhead, retry/recovery differences.
  - Acceptance: fresh reader can import/run; differences from Python enumerated.
  - Test phase: DOCS.
  - Depends: 6.5, 6.6.

- [ ] **6.8 n8n end-to-end verifier gate**
  - Scope: same evidence pipeline as 5.8, for n8n; compare its `verification/v1` classifications against the frozen scenario matrix.
  - Acceptance: n8n passes independently before any comparative benchmark run (gate P2); no implementation-specific oracle changes.
  - Test phase: INTEGRATION.
  - Depends: 6.7, 5.8.

### M4 — Controller, ledger, metrics, reports

- [ ] **7.1 Fault injector (engine delivered; wire runtime actions)**
  - Scope: the registry, deterministic selection, CRM hooks, Mockoon envs, lifecycle persistence, and cleanup already exist (3.5/3.6). Remaining: container lifecycle actions for worker/main/Redis interruption and crash-after-write, delivery multiplication in the controller, setup excluded from the measurement window, and log-ingestion hooks.
  - Acceptance: each scenario reproducible by `(scenario, seed)`; controller-side observed vs expected evidence recorded; setup excluded from measurement window.
  - Test phase: INTEGRATION.
  - Depends: 3.5, 3.6, 0.3.

- [ ] **7.2 Benchmark controller**
  - Scope: reset → generate dataset → apply scenario → drive load with concurrency → wait/drain → ingest logs → verify → persist results; targets `python|n8n|both`.
  - Acceptance: one command runs a full benchmark; partial failures reported; never trusts implementation success.
  - Test phase: INTEGRATION.
  - Depends: 2.2, 4.4, 7.1.

- [ ] **7.3 Run metadata & reproducibility**
  - Scope: git commit, image digests, Mockoon version + env hash, Python/Node/n8n versions, host info, config, seed, dataset hash, contract version, timestamps, cold/steady marker.
  - Acceptance: all fields present; two runs with the same seed share dataset hash.
  - Test phase: INTEGRATION.
  - Depends: 7.2.

- [ ] **7.4 CLI**
  - Scope: `flowbench run --impl ... --profile ... --scenario ... [--seed] [--events] [--repetitions]`; `flowbench verify --run-id`; exit codes.
  - Acceptance: `--help` complete; overrides win; zero-outcome run exits non-zero but still writes a report.
  - Test phase: UNIT.
  - Depends: 7.3.

- [ ] **7.5 Controller tests**
  - Scope: fake implementation server; concurrency, timeout, partial delivery, cancellation, zero-outcome path.
  - Acceptance: deterministic tests; no hangs; cleanup guaranteed.
  - Test phase: UNIT.
  - Depends: 7.4.

- [ ] **7.6 Repetition runner & aggregation**
  - Scope: N repetitions (3 small/medium, 1 large); aggregate median + min/max (or IQR); keep per-run raw data; cold vs steady state.
  - Acceptance: aggregation math tested; sample sizes reported; no single-run conclusion.
  - Test phase: INTEGRATION.
  - Depends: 7.2.

- [ ] **8.1a Cost ledger model (parallel-safe)**
  - Scope: ledger event schema, usage→dollar formulas, D26 algebra, assumptions versioning, raw usage separated from dollars; table-driven unit tests with fixture logs.
  - Acceptance: totals reconcile with raw call counts in fixtures; no double counting; re-pricing without re-running; no dependency on the controller.
  - Test phase: UNIT.
  - Depends: 0.4.

- [ ] **8.1b Cost ledger controller integration**
  - Scope: derive `cost_records` from live `sim.simulator_request_log` + measured infra wall-clock + manual labor for a completed run; persist and expose through reports.
  - Acceptance: live totals reconcile with logged calls; unmatched calls = 0; re-pricing a stored run is possible without re-executing.
  - Test phase: INTEGRATION.
  - Depends: 8.1a, 7.2.

- [ ] **8.2 Economic metrics**
  - Scope: total/API/infra/retry/failure/human/maintenance cost; cost per verified outcome; cost per attempted event; null-safe division; failure cost.
  - Acceptance: table-driven math (0 verified, 0 attempted, all failed); formulas documented.
  - Test phase: UNIT.
  - Depends: 8.1.

- [ ] **8.3 Reliability metrics**
  - Scope: verified completion (all + valid), failure, duplicate side-effect, data correctness, recovery success, escalation, unresolved count, MTTR; three denominators (D31).
  - Acceptance: reconciles with verifier; definitions in `docs/metrics.md`.
  - Test phase: UNIT.
  - Depends: 4.1, 8.1.

- [ ] **8.4 Performance metrics**
  - Scope: median/P95/P99 (sample-gated), throughput, queue wait (`started_at − accepted_at`), recovery latency; cold vs steady state.
  - Acceptance: quantile tests on known distributions; insufficient sample labeled.
  - Test phase: UNIT.
  - Depends: 7.3.

- [ ] **8.5 Operational metrics**
  - Scope: manual intervention minutes, maintenance hours, incidents, deployment/diagnosis effort from `maintenance_records`; measurement procedure.
  - Acceptance: missing data → `not_measured`; no fabricated values.
  - Test phase: UNIT.
  - Depends: 8.1.

- [ ] **8.6 Metrics test suite**
  - Scope: 8.2–8.5 edge cases + reconciliation + no-double-count invariant.
  - Acceptance: green; property checks for monotonicity.
  - Test phase: UNIT.
  - Depends: 8.5.

- [ ] **9.1 JSON report**
  - Scope: `reports/run-<id>.json` schema `flowbench/report/v1`: metadata, workload, contract version, dataset hash, outcomes, reliability, performance, costs, assumptions, limitations.
  - Acceptance: schema-validated; deterministic ordering; includes seed + hashes.
  - Test phase: UNIT.
  - Depends: 8.6.

- [ ] **9.2 Markdown report**
  - Scope: human-readable single-run report from JSON; tables; assumptions; limitations.
  - Acceptance: structure matches golden; numbers match JSON.
  - Test phase: UNIT.
  - Depends: 9.1.

- [ ] **9.3 Comparison report**
  - Scope: side-by-side; trade-offs; conditions where each wins; no single-metric winner; refuses mismatched dataset/contract/version; variability + sample sizes.
  - Acceptance: mismatch rejection tested; no fabricated numbers.
  - Test phase: UNIT.
  - Depends: 9.2.

### M5 — End-to-end validation & evidence

- [ ] **10.1 E2E functional parity (100 events)**
  - Scope: both implementations, same manifest, scenario `none`; independent verifier confirms equivalent CRM state.
  - Acceptance: verified outcomes equal; zero duplicates; zero false success; evidence in `reports/`.
  - Test phase: INTEGRATION.
  - Depends: 5.7, 6.7, 9.3.

- [ ] **10.2 E2E fault matrix (both implementations)**
  - Scope: 7 scenarios × both; record observed behavior + unresolved failures.
  - Acceptance: each scenario matches the matrix; persistent failure escalates; never false success.
  - Test phase: INTEGRATION.
  - Depends: 10.1, 7.1.

- [ ] **10.3 Repeatability & repetitions**
  - Scope: same seed twice; N repetitions; dataset hash + outcome equality; variability for latency.
  - Acceptance: dataset/outcomes identical; latency reported with variability; no single-run claims.
  - Test phase: INTEGRATION.
  - Depends: 10.2, 7.6.

- [ ] **10.4 Cost reconciliation**
  - Scope: ledger totals == logged calls × prices + infra allocation; no-double-count invariant.
  - Acceptance: reconciliation green; unmatched calls = 0.
  - Test phase: INTEGRATION.
  - Depends: 8.6, 10.3.

- [ ] **10.5 Sample reports**
  - Scope: small + medium, `none` + selected faults; JSON+MD in `reports/samples/`; environment recorded.
  - Acceptance: real generated artifacts; commands reproducible.
  - Test phase: INTEGRATION.
  - Depends: 10.4.

- [ ] **10.6 Full gate run**
  - Scope: `make lint typecheck test-unit test-integration e2e`.
  - Acceptance: all green from a clean checkout; logs archived.
  - Test phase: ALL.
  - Depends: 10.5.

- [ ] **10.7 Cross-run isolation test**
  - Scope: run Python then n8n on the same dataset; assert no CRM/audit/execution rows leak; verifier scopes correctly.
  - Acceptance: zero leakage; test fails if reset is skipped.
  - Test phase: INTEGRATION.
  - Depends: 10.1.

- [ ] **10.8 Maintenance drill**
  - Scope: controlled change (add `company_size` value + adjust qualification threshold), update both implementations, retest; record engineering/test minutes, regressions, notes.
  - Acceptance: documented procedure; both implementations updated; effort recorded manually; marked observed, not instrumented.
  - Test phase: INTEGRATION.
  - Depends: 10.2.

### M6 — Documentation

- [ ] **11.1 README** — overview, quickstart, one-command benchmark, evidence, limitations. Depends: 10.6.
- [ ] **11.2 `docs/architecture.md` + `docs/methodology.md`** — components, boundaries (Mockoon vs CRM), data flow, fairness, statistical discipline, reproducibility. Depends: 10.6.
- [ ] **11.3 `docs/metrics.md` + `docs/cost-model.md`** — every metric/formula, denominators, ledger algebra, assumptions, no-savings-claims. Depends: 8.6.
- [ ] **11.4 `docs/running-benchmarks.md`** — commands, profiles, scenarios, troubleshooting, Mockoon env selection. Depends: 10.6.
- [ ] **11.5 `docs/limitations.md` + final engineering summary** — platform differences, manual measurement procedure, sample-size caveats, validity threats, what was implemented/tested/results/unfinished. Depends: 11.1–11.4.

---

## MVP Definition of Done (evidence required)

- [ ] Both implementations process the **same 100-event manifest** (hash match).
- [ ] Independent verifier confirms **equivalent CRM state**; intentionally corrupted state is detected.
- [ ] Duplicate delivery and repeat lead create **no duplicate CRM rows**.
- [ ] Invalid inputs are **consistently rejected** by both.
- [ ] 429/500/timeout handled with **bounded retry + timeout**; persistent outage **escalates**.
- [ ] Container interruption **does not corrupt state**; recovery succeeds or escalates; receipts prove redelivery.
- [ ] Every enrichment/CRM call + retry is in `sim.simulator_request_log` (Mockoon admin logs + CRM logs).
- [ ] `cost_per_verified_outcome` reported, null-safe, assumptions disclosed, no double counting.
- [ ] Human intervention is **manual-logged or marked not measured**.
- [ ] Same config + seed reproduces dataset/outcomes; repetitions report variability.
- [ ] JSON **and** Markdown reports generated by an actual run.
- [ ] `docker compose up` + documented commands start the whole MVP.
- [ ] `make test` passes locally and in CI.
- [ ] Implementations cannot read/write `sim` schema (privilege test).

---

## Known Risks / Gotchas

1. **Mockoon feature risk (highest):** data-bucket CRUD + per-response rules + latency must be proven in the 3.1 spike before other work depends on them. Fallback: generate one regular route per catalogue domain.
2. **Mockoon determinism:** no seeded faker. Use a fixed catalogue, fixed latency, and rules keyed on `event_id`/attempt. Never use `faker`/`oneOf`.
3. **Mockoon logs have no duration:** `timestampMs` only. Per-call duration is configured/client-measured; end-to-end latency is authoritative. Disclose.
4. **Log volume:** 10k events × retries can produce large transaction logs. Page the admin API, cap response bodies, and ingest during the run.
5. **Scenario switching:** Mockoon env changes require a restart. Exclude setup/restart from the measurement window; record restart time separately.
6. **Port 5432 occupied:** host 5433 (decided).
7. **n8n fairness:** Node + n8n DB overhead documented; fixed retry interval documented; pin image, never `latest`.
8. **Worker interruption determinism:** container restart timing is racy. Receipts + redelivery make it measurable; record observed timing.
9. **Verifier independence:** it may share the *world definition* (catalogue) with Mockoon, but never implementation code or success flags. Document the boundary.
10. **DB uniqueness can mask bugs:** `sim.crm_audit_log` keeps duplicate-create attempts observable.
11. **Cost model is illustrative:** never publish savings claims; label every dollar as modeled.
12. **P99 sample gating:** n ≥ 1000; small profile must print `insufficient_sample`.
13. **Docker image pulls:** pin `mockoon/cli:9.11.0` and n8n tag; record digests.
14. **Attempt header spoofing:** it only selects fault responses; cost counts actual calls, so there is no cost advantage.

---

## Target Reproduction Commands (to be made real by task 10.5)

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
| 2026-12-03 | Initial plan derived from `PRD.md` + master prompt; 63 tasks; ambiguities resolved. |
| 2026-12-03 | Task 0.1 completed (`66ba2f3`); plan review added (`docs/plan-review.md`) with 8 blocking + 9 high findings; decisions D21–D34 added; task count 65. |
| 2026-12-03 | **Mockoon adopted** for enrichment simulation (pinned 9.11.0); CRM remains custom FastAPI + PostgreSQL; decisions D35–D39; tasks 3.1–3.6, 0.3, 7.1 revised. |
| 2026-12-03 | Added `mockoon/README.md` boundary + determinism rules; updated `.env.example` service URLs and README layout. |
| 2026-12-03 | Task 0.2 completed: typed config (3 profiles, 9 fault scenarios), strict provenance for every cost value, Layer B research file, economics CLI. Research doc covers 5 enrichment providers, 3 CRMs, 6 infrastructure providers, 4 rate-limit families, with 10 explicit unknowns. |
| 2026-12-03 | Adopted n8n **queue mode** for implementation A (D44–D50). Added benchmark-owned `postgres:17-alpine` + `redis:7-alpine` (loopback 5433/6380, capped, named volumes, healthchecks) and pinned the queue contract in `docs/operations/n8n-queue-mode.md`. Verified n8n defaults: lock 60 s, renew 10 s, stalled 30 s, recovery **180 min**; recovery lowered to 1 min. Running hand-started n8n must be recreated — it is SQLite + regular mode and cannot switch in place. |
| 2026-12-03 | Task 0.3 completed: n8n 3.4.3 main + worker in queue mode against dedicated Postgres DB, Redis Bull queue, pinned lock/renew/stalled/recovery timings. Proved queue routing by stopping the worker (execution stayed `new` in `bull:jobs:wait`) and by surviving a main restart. Kill probe disproved the assumption that stalled jobs are reprocessed: `maxStalledCount: 0` is hardcoded, so a crashed execution is never retried. |
| 2026-12-03 | Froze the queue-mode capability matrix (D53–D55): durable dispatch is not durable completion; native n8n is the baseline and compensators are a separate experiment; every fault records execution + business + operational outcomes. Reworded the recovery interval as a check, not a retry. |
| 2026-12-04 | Task 0.3b completed: four native-baseline fault probes. Worker kill and Redis outage both end `crashed` with **0 retries**; a crash after the durable write leaves the write intact (`exactly_once`) while the execution is `crashed`; main kill mid-intake lost **0 acknowledged** deliveries and produced **0 duplicates**. Redis is a hard dependency: intake fails closed and the app tier restarts. Business outcome stays `not_measured`. |
| 2026-12-04 | Task 0.4 completed: three schemas (`bench`/`sim`/`app`), four least-privilege roles, and five checksummed migrations. Real-role connections prove app cannot read/write CRM, verifier is read-only, and n8n cannot connect to the benchmark database. Roles are NOLOGIN in SQL and activated from `.env`; no credential literal is committed. Per-run reset removes only the target `run_id`. 12 integration tests green on PostgreSQL 17.12; n8n data unaffected. |
| 2026-12-04 | Task 0.5 completed: structured JSON logging and correlation IDs. One ID is minted at ingress (reused if supplied, else derived as `<run_id>:<event_id>`) and only propagated; a simulated worker restart recomputed the same ID. Every line carries the base + correlation schema with UTC timestamps. Recursive redaction covers credentials, DSN passwords, bearer tokens, and lead PII. Ruff `T20` now forbids bare `print(`; CLI output uses `console.out/err`. 16 unit tests green. |
| 2026-12-04 | Task 0.5a completed: durable explicit correlation IDs. Migration `0006` adds `app.ingest_receipts.correlation_id` (backfilled, NOT NULL, indexed) because reusing an inbound ID only in memory loses it on a worker crash. Redelivery rebuilds with `from_receipt()`, which reuses the stored value verbatim; derivation is only a legacy fallback. The exact ingress → persist → crash → redeliver sequence is covered by a real PostgreSQL test using `flowbench_app` to write and `flowbench_controller` to read. 18 unit + 14 integration tests green; n8n data unchanged. |
| 2026-12-04 | Task 0.7 completed: four-job GitHub Actions pipeline. Lint, strict mypy, unit tests, and a PostgreSQL 17 integration job that bootstraps the CI-only n8n database, applies the real migrations, and runs real-role tests. No repository secrets: application-role passwords are generated per run; the bootstrap script refuses to run outside CI without `--force`. JUnit artifacts upload on failure. Structural workflow tests guard triggers, jobs, commands, and the no-secrets rule. `make ci` is the local equivalent. |
| 2026-12-05 | Task 1.1 completed: lead event contract `lead-crm/v1` frozen. Pydantic v2 `LeadEvent` with deterministic normalization (NFC names, casefolded ASCII email/domain, `www.` stripped only from `company_domain`, ISO alpha-2 country set of 249 codes, offset-required `received_at` in UTC), a 15-code error taxonomy collected non-raising via `validate_lead_event`, canonical JSON + SHA-256 payload hashes, and four duplicate modes including `conflicting_duplicate`. Committed JSON Schema artifact guarded by equality test; 45 contract tests green (170 unit + 14 integration overall). Spec in `docs/contract.md` for the n8n mirror. |
| 2026-12-05 | Task 1.2 completed: qualification rules frozen. `qualify()` implements the plan pseudocode verbatim over the frozen enrichment payload `{domain, industry, company_size, confidence}`: eligible sizes `{"smb", "mid"}`, only literal industry `competitor` fails, confidence threshold 0.5 (0.49 fails, 0.50 passes), unavailable = `None` → `enrichment_unavailable`. Malformed payloads rejected by an 8-code parse taxonomy. 31 tests green (201 unit + 14 integration overall); shared fixtures for the n8n mirror; spec section in `docs/contract.md`. |
| 2026-12-05 | Task 1.3 completed: reference expected-outcome evaluator. `base_expected_outcome` + `scenario_expected_outcome` implement D23 over frozen contracts: enriched/degraded/rejected kinds with explicit reason codes, attempt-history reduction (success wins; malformed/transient exhaustion and persistent outage degrade to `unavailable`+`needs_review`+`escalated`; invalid → rejected; unknown scenario and inconclusive history raise). ScenarioKind mirrors all 12 fault configs (test-enforced). 32 tests green (233 unit + 14 integration overall); spec in `docs/contract.md`. |
| 2026-12-05 | Task 1.4 completed: contract suite consolidation. `tests/test_contract_suite.py` ties 1.1–1.3 together: fixture/constant agreement, schema↔parser behavioral equivalence, cross-contract chain checks, in-memory mutation tests proving goldens catch rule/schema changes, and repeated + cross-process determinism. 15 tests green (248 unit + 14 integration overall). Autonomous Execution Policy adopted into master instructions (Section 17) the same day; execution continues to 2.1 without approval pauses. |
| 2026-12-05 | Task 2.1 completed: deterministic workload generator. SplitMix64-seeded generation (byte-identical manifests across machines/versions), round-half-up counts within ±1 event, repeat leads sharing normalized email with later `received_at`, invalid events via rotating mutations, duplicate deliveries as delivery flags on distinct events (schema PK forbids duplicate rows), `base-outcome/v1` records, manifest JSON + `bench.workload_events` persistence. 11 unit + 1 integration tests green (259 + 15 overall). |
| 2026-12-05 | Task 2.2 completed: dataset manifest hash. SHA-256 over canonical manifest bytes (contract version included), recorded on `bench.benchmark_runs.dataset_hash`; `assert_run_matches_dataset` refuses unknown runs, version mismatches, and hash mismatches. Small-profile golden hash pinned; tamper detection and cross-process hash-seed stability tested. 262 unit + 16 integration overall. |
| 2026-12-05 | Task 3.1 completed: Mockoon spike gate passed via documented fallback. Deterministic per-domain enrichment, event+attempt-targeted 429 rules, malformed/slow probes, ingestible transaction logs, restart determinism, and scenario-env switching all proven live on mockoon/cli:9.11.0 (`scripts/mockoon_spike_probe.py` 6/6). CRUD bucket serving never engaged from hand-authored env files (7 variants); regular routes per domain adopted (D77). 12 spike tests green (268 unit + 22 integration overall). |
| 2026-12-05 | Task 3.2 completed: stateful CRM simulator. FastAPI service on the sim schema: transactional last-write-wins by (received_at, event_id), idempotent duplicate handling, conflicting-duplicate and stale 409s with zero state change, per-attempt audit rows, run-isolated read-back, structured correlation logging without raw keys/PII. Compose service healthy; 11 new tests (decision unit + real-PostgreSQL integration). |
| 2026-12-05 | Task 3.4 completed: call logging & Mockoon log ingestion. Migration 0007 adds source-uuid dedupe + execution/configured-latency columns; controller-side ingestion pages Mockoon admin logs idempotently (proven against a known 7-request set, re-ingest inserts 0); CRM middleware self-logs with observed durations; server-side fault taxonomy only. 282 unit + 28 integration overall. Next per direction: 4.1 verifier core (3.5 fault engine remains dependency-ready). |
| 2026-12-05 | Task 4.1 completed: independent verifier core. Read-only reconciliation of workload, CRM records/audit, and simulator request logs against the 1.3 oracle + catalogue-paired enrichment; audit replay via shared decide() mapping; five verdict statuses with business/audit/telemetry dimensions; verdict persistence via controller connection. 10 integration tests green. |
| 2026-12-05 | Task 4.2 completed: verifier adversarial detection. Seven corruption classes added (duplicate create, wrong qualification, incomplete enrichment, unexpected side effect surfaced at report level, false success/impostor winner, missing audit write, cross-run leakage, unavailable-enrichment false success); every corruption flips the verdict with a named violation. 17 verifier tests green (282 unit + 45 integration overall). |
| 2026-12-05 | Task 4.3 completed: verifier CLI + verification/v1. Canonical byte-stable JSON (schema_versioned, strict committed schema validated in tests), frozen exit codes 0/1/2 distinguishing acceptable / not-acceptable / no-report, manifest-hash checking, optional receipt evidence and controller-side persistence. Independent-consumer standard met: acceptability, every violation, and statuses are decidable from the JSON alone. 282 unit + 49 integration overall. |
| 2026-12-05 | Task 3.5 completed: deterministic fault engine. Registry over all 12 frozen configs; pure attempt-window selection + seed-stamped fault IDs; all six Mockoon scenario envs generated and live-probed; token-protected CRM fault hooks (fail-closed) scoped by run/event/attempt; selected→activated→observed→cleared lifecycle persisted controller-side in bench.fault_events. 293 unit + 54 integration overall. |
| 2026-12-07 | Task 3.6 completed: twelve-scenario matrix + Phase 3 exit gate. Consolidated run executes every scenario against real PostgreSQL + CRM simulator, records complete fault lifecycles, runs the independent verifier, validates strict `verification/v1`, and proves clean state between runs. Added rule expiry, clear-all, fail-closed reconciliation, and conflicting re-activation detection. 307 unit + 62 integration green. |
| 2026-12-07 | Task breakdown refined for Phase 2+: added explicit qualification/CRM-sync scope to 5.3, added Python and n8n end-to-end verifier gates (5.8, 6.8), documented P1/P2/P3 sequencing, and marked 7.1's engine work delivered with only runtime actions remaining. Total 68 tasks; 5.1 in progress. |
| 2026-12-07 | Plan corrections: 5.7 now depends on 5.4/5.5/5.6/3.5 (metrics explicitly in Python acceptance); 8.1 split into parallel-safe 8.1a model and 8.1b controller integration; 4.4 isolation contract made implementation-neutral; 5.1 acceptance now requires durable lease claims, fencing, capacity-before-claim, and both crash modes. 69 tasks. |
| 2026-12-07 | Task 5.1 completed: durable ingestion API. `POST /webhook/lead` validates the frozen contract and commits a receipt before `202`; `payload_json` is stored so a restart can reconstruct the work; duplicate returns the same `receipt_id`, conflict is `409`, invalid is `422` with stable codes, persistence failure is `503`. Workers acquire capacity before a `FOR UPDATE SKIP LOCKED` claim; `attempt` fences stale completion; lease expiry reclaims a crashed worker. 10 unit + 6 integration tests, including real SIGKILL after receipt commit and after claim. Lesson: a `202` must carry enough durable work to recover after the API process is gone, and claim state belongs in a committed row, never an open transaction or in-memory queue; only the subprocess SIGKILL tests proved the durable path. |
| 2026-12-07 | Task 5.2 completed: enrichment/CRM adapters with bounded retry and timeout. `implementations/python/adapters/` adds a shared event `Deadline` (connect/read/per-attempt capped by remaining), `max_attempts` and malformed budgets, deterministic SHA-256 jitter, `Retry-After` capping, D39 headers with incrementing attempt numbers, and a normalized failure taxonomy. CRM `409` is a business outcome, not a retry; transport retries are gated by the profile's `retry_on_errors`; the lost-response → retry → duplicate → one-effect sequence is proven against the frozen `decide()` core. 29 respx tests; 346 unit tests green; CI run `47763238023` all success. Lesson: a per-call timeout is not an event budget; one required deadline must be threaded through both adapters, and retry identity must be byte-identical so the CRM's idempotency, not the adapter, collapses a lost-response replay. |
| 2026-12-07 | Task 5.3 completed: enrich → qualify → CRM pipeline. `implementations/python/workflow/` adds the processor, a private asyncio loop with a shared client, the frozen 13-field CRM record projection, and `app.execution_records` evidence. Enrichment success uses the imported `qualify()`; unavailable or permanently rejected enrichment writes the degraded `needs_review` row and escalates; `stale_write` is success, `conflicting_duplicate` fails, CRM transport failure retries. Repeat leads converge by business time; concurrent deliveries produce one row. 8 unit + 10 integration tests (354 unit + 78 integration overall). Lesson: an independent oracle must not be imported by the implementation it judges — share the *shape* only through a test that pins the implementation's projection to `ExpectedCrmRecord`; and escalation is a business decision, so a degraded row must be written yet never counted as verified. |
