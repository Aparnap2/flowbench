# FlowBench Implementation Plan — Critical Review

**Reviewed:** `IMPLEMENTATION_PLAN.md` (63 tasks, M0–M6) against `PRD.md` and the Coding Agent Master Prompt.
**Date:** 2026-12-03
**Reviewer stance:** adversarial. The question is not "is the plan detailed?" but "would this benchmark produce a defensible number?"

## Verdict

**Proceed, but not as written.** The plan's measurement philosophy is sound, and the outcome contract is the right shape. However, there are **8 blocking design defects** that would invalidate the comparison if implemented literally, plus 9 high-severity gaps. All are fixable without changing the product scope.

Do **not** start M2 (Python implementation) until the blocking items are encoded in tasks 0.3, 0.4, and 4.x.

---

## Blocking findings

### B1 — Shared CRM state across runs makes the second implementation look different

**Where:** task 7.2 ("reset run"), data model (`crm_records` with `UNIQUE(business_key)`), 10.1.

**Problem:** The plan compares two implementations by replaying the *same event IDs*. If CRM state is not reset between the Python run and the n8n run, the second implementation sees existing rows and performs updates, not creates. Verification then measures a different code path, duplicate-create behavior is masked, and the two runs are not comparable.

**Correction:**
- Every run gets a fresh state: truncate or re-create `sim.crm_records`, `sim.crm_audit_log`, `app.execution_*`, `app.ingest_receipts` before the run.
- `crm_records` carries `run_id`; verifier scopes every query to the run.
- Add a **run isolation test**: run Python, then n8n against the same dataset, and assert zero rows/effects from run 1 are visible to run 2.
- Comparison refuses if `dataset_hash` or `contract_version` differ.

### B2 — Implementations can bypass the CRM API via direct database access

**Where:** data model says both implementations and the simulator share PostgreSQL; task 6.2 uses a Postgres node.

**Problem:** If the Python app or the n8n Postgres node can write `crm_records` directly, an implementation can "succeed" without ever exercising the CRM API. That destroys the benchmark's validity and hides API-retry costs. It also lets an implementation inspect/alter authoritative state.

**Correction — three schemas and three roles:**
| Schema | Owner | Contents | Implementation access |
|---|---|---|---|
| `bench` | `flowbench_bench` | runs, workload events, expected outcomes | none |
| `sim` | `flowbench_sim` | CRM records, audit log, simulator request log | **none** (HTTP only) |
| `app` | `flowbench_app` | execution state, receipts, execution records | read/write |

- Verifier connects with a **read-only** role on `bench` + `sim`.
- Add privilege tests: `flowbench_app` must fail on `INSERT INTO sim.crm_records` and `SELECT FROM sim.crm_records`.
- n8n's internal database is separate (`n8n` DB) and is not part of the contract.

### B3 — Frozen expected outcomes cannot represent fault scenarios

**Where:** task 1.3 / 2.2 ("`expected_outcome` is computed once and frozen"), task 4.1.

**Problem:** Expected CRM state depends on whether enrichment succeeded. A temporary outage may recover and produce an enriched, qualified row; a persistent outage must produce a different terminal state. A single frozen "expected CRM row" is wrong for every fault scenario. The verifier would either mark correct degraded behavior as failure or accept incorrect rows.

**Correction:**
- Store `base_expected_outcome` (no-fault target) **and** a scenario expectation policy.
- The verifier derives the expected outcome from the scenario + the simulator's recorded enrichment responses for that event:
  - at least one successful enrichment response → expect enriched row and rule-derived qualification;
  - all attempts failed/timeout/malformed → expect degraded row (`enrichment_status=unavailable`, `qualification_status=needs_review`) **and** terminal `escalated`; not a verified outcome;
  - CRM unavailable after retries → terminal `escalated`, no CRM row, no false success.
- Add an explicit 7-scenario expectation matrix (see H7).

### B4 — Neither implementation verifies its own CRM write (PRD workflow step 7)

**Where:** task 5.x and 6.2 stop at "CRM upsert → execution log". Only the external verifier reads back.

**Problem:** The PRD requires both implementations to "verify the final CRM state" as part of the workflow. A workflow that gets HTTP 200 from the CRM but wrote the wrong fields must detect that and not claim success. Today the Python and n8n flows would both report success on a bad write; the external verifier catches it, but the implementation's own `verified` flag is meaningless — and the plan wants to detect false success.

**Correction:**
- Add `GET /crm/{business_key}` read-back to both implementations immediately after upsert.
- Compare required fields + qualification + enrichment status against the computed expectation.
- On mismatch: terminal `verification_failed`, bounded retry once, then `escalated`; never `verified`.
- External verifier remains authoritative; add a false-success test that corrupts the CRM response.

### B5 — The interruption test has no acknowledgement protocol

**Where:** decision D6, task 7.1.

**Problem:** "Restart the container mid-run + redeliver unacknowledged events" is not implementable as written. Webhooks return 202 on acceptance, so "unacknowledged" has no definition. If the process dies before persisting anything, the controller cannot know which events were accepted; if it redelivers the full batch, the metric is really "idempotency under replay", not "recovery".

**Correction:**
- Add `app.ingest_receipts(event_id, run_id, accepted_at)` written **synchronously before** the 202 response.
- On restart, controller re-delivers events that have a receipt but no terminal state (`verified`, `rejected`, `escalated`).
- Fallback: if the receipt is missing, re-deliver that event (at-least-once); idempotency must make it safe.
- Record `redelivered_count` and `recovered_count`; report both.
- Explicitly document that this measures at-least-once recovery, not exactly-once execution.

### B6 — Cost model will double-count retries and failed executions

**Where:** tasks 8.1, 8.2; PRD §8.1.

**Problem:** The plan lists "API cost", "retry cost", "failed execution cost", and "total cost" without defining set relationships. Retried calls are already API calls; failed executions already incurred API + infrastructure cost. Summing all named categories inflates total cost, which is the headline metric.

**Correction — define the ledger algebra:**
```
total_cost        = api_cost + infrastructure_cost + human_cost + maintenance_cost
retry_cost        = subset of api_cost where attempt > 1        (reported, NOT added)
failed_exec_cost  = api_cost of failed/escalated events
                    + (execution_duration × infra_rate)         (reported, NOT added)
llm_cost          = 0 in MVP
```
- Add an invariant test: `total_cost == sum(top_level categories)` and `retry_cost <= api_cost`.
- Failed-execution infra allocation uses measured execution duration; if duration is missing, exclude it and disclose the exclusion.
- Re-pricing reuses stored raw units; do not re-run the workload.

### B7 — "Duplicate" is two different experiments

**Where:** decision D8, task 2.1.

**Problem:** The plan names duplicate delivery and duplicate business lead but gives one `duplicate %` knob and no convergence rule. Two events with the same email but different payloads can be processed out of order, so the "correct" final CRM row is undefined.

**Correction:**
- Separate config: `duplicate_delivery_pct` (same `event_id`, byte-identical) and `repeat_lead_pct` (new `event_id`, same normalized email, possibly changed fields).
- CRM upsert enforces deterministic last-write-wins by `received_at`, tie-broken by `event_id`; stale writes are rejected (`409 stale`) and logged.
- Verifier expects exactly one row and the deterministic winner.
- Add tests: concurrent duplicate deliveries, out-of-order repeat leads, and a stale write that must not overwrite newer data.

### B8 — Intake is synchronous in Python but n8n's default is not equivalent

**Where:** task 5.1 ("202 accept") vs 6.2 (webhook workflow). Decision D6 depends on async processing.

**Problem:** A 202 from Python implies background processing, but the n8n workflow as described processes inline and responds at the end. Latency, concurrency, queue wait, and interruption behavior would differ for reasons unrelated to the platform comparison.

**Correction:**
- Freeze the intake contract: **both** persist a receipt and return `202` immediately, then process asynchronously.
- Python uses a bounded in-process worker pool (documented; no external queue in MVP).
- n8n uses an early "Respond to Webhook" node, then continues processing.
- Record `accepted_at` and `completed_at` separately; queue wait = `started_at − accepted_at`.
- Document the worker-pool vs n8n execution-engine difference in `docs/limitations.md`.

---

## High-severity findings

### H1 — No repetitions or variability reporting

PRD §9 requires multiple runs, sample sizes, and variability. Task 10.3 only re-runs the same seed twice for determinism. **Correction:** add a repetition runner (default 3 for small/medium, 1 for large), report median + min/max (or IQR), and keep cold-start separate from steady-state. Never present a single run as conclusive.

### H2 — The maintenance experiment is missing

PRD §9 Phase 5 requires a controlled change to the external API contract and business rules, measuring update + retest effort for both implementations. The plan only has a manual log table. **Correction:** add a documented maintenance drill (e.g., add `company_size` value + change qualification threshold), a stopwatch procedure, and `maintenance_records` entries. Effort is manual; mark it as observed, not instrumented.

### H3 — n8n business logic may hide in undocumented Code nodes

PRD §6 says standard nodes "wherever practical" and forbids hiding important logic in undocumented custom nodes. **Correction:** prefer Webhook, Set, IF, Switch, HTTP Request, Postgres, Respond to Webhook. Use Code nodes only where a standard node cannot express normalization/qualification; keep them small, visible in the exported JSON, and documented node-by-node in `implementations/n8n/README.md`.

### H4 — Retry parity is asserted but not achievable

n8n's built-in retry uses fixed intervals; Python's exponential backoff with jitter is not equivalent. Forcing parity via Wait nodes would distort the platform comparison. **Correction:** document the difference, configure n8n competently (bounded retries, timeout, error workflow), and report the effect. Do not claim identical recovery policies.

### H5 — No contract version

**Correction:** add `contract_version` (e.g., `lead-crm/v1`) to runs and reports. Comparisons refuse mismatched contract versions or dataset hashes. This is required for the "don't compare different contracts" rule in the master prompt.

### H6 — Invalid inputs distort the completion-rate denominator

**Correction:** report three rates:
- `verified_completion_rate_all = verified / attempted`
- `verified_completion_rate_valid = verified / valid_attempted`
- `invalid_handling_rate = correctly_rejected / invalid_events`

### H7 — No explicit fault-scenario expectation matrix

**Correction:** freeze this matrix before implementing:

| Scenario | Expected terminal behavior | Counts as verified? |
|---|---|---|
| Temporary enrichment outage | retries recover; enriched + qualified per rule | yes |
| Enrichment rate limit (429) | honor backoff; recover within budget | yes |
| CRM timeout | idempotent retry; one correct row | yes |
| Duplicate webhook delivery | one row; both deliveries converge | yes |
| Worker interruption | receipts + redelivery; recover or escalate | per-event |
| Malformed enrichment | one retry, then `unavailable` + `needs_review` + escalated | no |
| Persistent enrichment outage | bounded stop; `unavailable` + escalated; never false success | no |

### H8 — No error taxonomy

**Correction:** classify errors explicitly:
- **Transient** — connect/read timeout, 429, 5xx, connection reset → bounded retry.
- **Permanent data** — malformed enrichment payload, validation 4xx → one retry for malformed, then degrade; no retry for validation.
- **Policy** — 401/403 → stop immediately, escalate.
- 429 honors `Retry-After` when present.

### H9 — No license

The repo claims "open-source" but has no `LICENSE`. **Correction:** add one (default MIT pending confirmation) and note it in the README.

---

## Medium findings

- **M1:** `make test` currently runs integration tests that need containers. Make `test` = unit only; add `test-all`.
- **M2:** `N8N_BASIC_AUTH_*` env vars are deprecated/removed in newer n8n. Verify against the pinned image and document the actual auth mechanism.
- **M3:** n8n has no native Prometheus endpoint. Do not imply parity; derive cross-implementation metrics from PostgreSQL and keep the Python `/metrics` endpoint as an implementation-level extra.
- **M4:** 8 documentation tasks is scope creep. Consolidate to 5 while keeping all required content.
- **M5:** P99 gating is correct (n ≥ 1000). Make sure the small profile prints `insufficient_sample`, not a number.
- **M6:** The notification stub must be off by default so it cannot silently add cost to one implementation only.
- **M7:** README status is honest ("pre-alpha, no claims"). Keep that language until the release gate passes.

---

## Mockoon decision (accepted with constraints)

**Decision:** Mockoon **9.11.0** (pinned) simulates the enrichment API. The CRM remains a thin custom FastAPI service backed by PostgreSQL. This is the right trade: Mockoon removes the *stateless request/response* work, while the benchmark keeps the *stateful, verifiable* work where it belongs.

**Verified against Mockoon docs before adopting:**

| Capability | Status | Design consequence |
|---|---|---|
| Headless CLI + Docker (`mockoon-cli start -d`) | Yes | Runs as a Compose service; env file selected per scenario |
| Data buckets + CRUD routes | Yes | Fixed domain catalogue served by `GET /enrich/:domain` |
| Multiple responses + rules on CRUD routes | Yes | 429/500/malformed/timeout variants keyed on event/attempt |
| Per-route/response latency | Yes | Timeout scenario delays past the client timeout |
| Full transaction logs (`--log-transactions`, `/mockoon-admin/logs`) | Yes | Controller ingests calls/status/headers; no custom tap needed |
| Seeded randomness | **No** | Must not use `faker`/`oneOf`; rules must be deterministic |
| Per-call duration in logs | **No** | Store configured latency; end-to-end latency is authoritative |
| Runtime scenario switching without restart | Not relied on | Restart with a scenario env; setup is outside the measurement window |

**What this changes in the plan:**
- Task 3.1 becomes "Mockoon enrichment environment & catalogue" with a **spike gate**: prove data-bucket CRUD + rules + latency before anything depends on it.
- Task 3.4 becomes Mockoon admin-log ingestion + CRM request logging.
- Task 3.5 splits fault ownership: enrichment → Mockoon, CRM → admin hooks, delivery/interruption → controller.
- Task 3.2 (stateful CRM) is unchanged and remains non-negotiable.
- Decisions D35–D39 record the boundary, determinism rules, log ingestion, fault ownership, and correlation headers.

**What it does *not* change:** B1 (run isolation), B2 (DB privilege separation), B3 (scenario-aware expectations), B4 (self-verification), B5 (receipts), B6 (cost algebra), B7 (duplicate modes), and B8 (async intake parity) all still apply. Mockoon is an external dependency simulator, not a shortcut around the benchmark's correctness.

**New risk:** Mockoon's CRUD default response cannot change status and its random helpers are not seedable. The 3.1 spike must confirm that additional rule responses work on a bucket-linked CRUD route; the fallback is generating one regular route per catalogue domain.

---

## Corrections applied to the plan

The revised `IMPLEMENTATION_PLAN.md` adds decisions D21–D39 and tasks 0.6, 0.7, 4.4, 5.6, 6.7, 7.6, 10.7, 10.8; merges the documentation and test-suite tasks; and rewrites the cost, duplicate, scenario, and simulator sections. Net task count: **65** (was 63). The extra tasks are correctness work, not new product scope.

## What is still out of scope (and should stay out)

- Dashboard / frontend.
- LLM calls in the workflow.
- Multi-workflow support.
- Kubernetes / distributed queue.
- Real CRM or enrichment integrations.
- Any claim of realized customer savings.
