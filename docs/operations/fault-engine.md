# Deterministic fault engine (task 3.5)

_Code: `benchmark/fault_engine.py`, scenario configs in
`configs/faults/`, Mockoon envs built by `scripts/build_mockoon_env.py`,
CRM hooks in `simulator/crm/app.py`._

The engine injects the **same external conditions** into both
implementations. It never encodes recovery behavior (retry policy lives
in the profile configs and each platform). Activation never mutates the
frozen workload, qualification rules, or expected-outcome oracle.

## Registry and ownership (D38)

| Scenario | Target | Mechanism | Selection |
|---|---|---|---|
| `none` | — | baseline env | — |
| `temp-enrichment-outage` | enrichment | Mockoon env `temp-outage` | attempts 1–2 → 503 |
| `rate-limit` | enrichment | Mockoon env `rate-limit` | attempt 1 → 429 + `Retry-After` |
| `enrichment-timeout` | enrichment | Mockoon env `timeout` | attempt 1 delayed 5000 ms |
| `malformed-enrichment` | enrichment | Mockoon env `malformed` | attempts 1–2 invalid JSON (initial + one retry) |
| `persistent-enrichment-outage` | enrichment | Mockoon env `persistent-outage` | every attempt → 503 |
| `crm-timeout` | crm | CRM admin hook | attempt 1: delay 5000 ms → 504, no write |
| `duplicate-delivery` | controller | delivery multiplication | `duplicate_factor` (2) for every event |
| `worker-interruption` | implementation | container restart (controller harness) | after `restart_after_events` |
| `main-interruption` | implementation | container kill (controller harness) | `kill_after_ms` into the run |
| `redis-interruption` | implementation | Redis kill/hold (controller harness) | `hold_seconds` |
| `crash-after-crm-write` | implementation | kill after CRM commit (controller harness) | `hold_seconds` |

## Determinism

`select_attempt_fault(config, seed, event_id, attempt)` is pure:
attempt-window rules identical for every event, so concurrent completion
order cannot change which conditions an event faced (the scheduling
blind spot). `plan_attempt_faults` freezes a whole dataset's fault plan
in event-major order. Fault IDs are SHA-256 over
`(scenario, seed, event_id, attempt)` — seed stamps provenance even
though window outcomes are seed-independent by design.

## Lifecycle and controller-originated evidence

`selected` (pure plan) → `activated` (`record_activation` →
`bench.fault_events`) → `observed` (`record_observation` merges
controller-side evidence: dispatch/deadline/delivery outcomes recorded
by the controller, NOT inferred from simulator logs — a server log
cannot prove the client received a response) → `cleared`
(`record_clearance` sets duration + final observed behavior).
Activation is idempotent; transitions on unknown fault IDs raise
`FaultLifecycleError`. Mockoon scenario switching is env-file selection
+ restart (`mockoon_environment_path`), setup outside the measurement
window.

## CRM admin hooks

`POST/GET/DELETE /admin/faults` — token-protected (`X-Admin-Token` vs
`CRM_ADMIN_TOKEN`; fail-closed 503 when unset, 401 on mismatch). A rule
matches on optional run/event/attempt scope, then applies delay and/or
short-circuit status before any business write; the middleware still
self-logs the attempt, so injected failures are visible in request
telemetry while CRM/audit state stays untouched. Loopback-only bind in
compose is the deployment boundary.

## Evidence (2026-12-05)

- Live env probes (ephemeral containers): temp-outage 503/503/200,
  persistent 503 at attempt 3, malformed verbatim body then 200,
  timeout client-side timeout at 2 s then fast 200, rate-limit
  429 → 200.
- CRM hooks: armed 504 rule blocks the write (no row, no audit) while
  middleware logs `http_504`; attempt-2 unaffected; delay-only rule
  lands the write after ≥300 ms; wrong token 401; unset token 503.
- Lifecycle persistence + idempotent activation on real PostgreSQL.
