# Independent verifier (tasks 4.1–4.2)

_Code: `benchmark/verifier.py` (core), adversarial detection tests in
`tests/test_verifier.py`. The verifier connects read-only as
`flowbench_verifier`; verdict persistence uses a separate controller
connection (`persist_verdicts`)._

## Evidence sources (never implementation claims)

| Source | Role |
|---|---|
| `bench.workload_events` | frozen dataset (payloads, modes, sequences) |
| `bench.benchmark_runs` | contract version + stored dataset hash |
| `sim.crm_records` | authoritative persisted business state |
| `sim.crm_audit_log` | every CRM write attempt, replayed through `decide()` |
| `sim.simulator_request_log` | enrichment + CRM attempt history (3.4) |
| Fixed catalogue (`mockoon/catalog/domains.json`) | expected enrichment per domain — successful attempts pair with catalogue payloads, never with CRM-row contents |
| Ingest receipts (optional input) | controller-supplied; the verifier role has no `app` access by design |

## Verdicts and dimensions

Per event: `verified`, `mismatched`, `unresolved`, `rejected` (correctly
rejected invalid event), or `insufficient_evidence` (e.g. no attempt logs,
domain absent from catalogue). Three independent dimensions are reported
per event — **business**, **audit**, **telemetry** — so a correct final
row with missing CRM self-log telemetry reads
`verified / verified / incomplete` with a `telemetry_incomplete`
violation, never a blanket pass (the 3.4 blind spot).

Expected outcomes come from the 1.3 oracle over log-derived attempt
histories; repeat-lead winners are determined dataset-wide by
`(received_at, event_id)` and losers are expected `superseded`. Audit
replay simulates the CRM rules entry-by-entry: any create/update/reject/
duplicate outcome that `decide()` would not produce at that sequence
point is an `audit_decision_mismatch`; more than one `create` per key is
`duplicate_create`.

Timeout honesty: Mockoon logs cannot prove client timeouts, and none are
fabricated — inconclusive histories end in evaluator-raised
`insufficient_evidence`/`unresolved`, and an accepted-but-unwritten event
with an open receipt reports `unresolved`, not failure or success.

## Persistence mapping (`bench.verification_results`)

| Verdict | verified | data_correct |
|---|---|---|
| verified | true | true |
| rejected (correct) | false | true |
| mismatched | false | false |
| unresolved / insufficient_evidence | false | false |

`record_created` reflects an authoritative row for the key;
`duplicate_detected` reflects duplicate audit outcomes or duplicate
creates. Re-verification upserts on `(run_id, event_id)`.

## CLI and `verification/v1` output (4.3)

`python -m benchmark.verifier --run-id RUN [--scenario …] [--output FILE]
[--manifest FILE] [--include-receipts] [--persist]` emits canonical
`verification/v1` JSON (sorted keys, events in workload sequence order,
no timestamps; schema artifact `benchmark/verification-v1.schema.json`,
strict additionalProperties). Logs go to stderr; stdout is JSON only.

Frozen exit codes: **0** acceptable (every event verified or correctly
rejected, zero violations, dataset hash matches when checked);
**1** report generated but not acceptable (mismatched / unresolved /
insufficient_evidence / telemetry gaps / dataset mismatch — statuses
stay distinct in the JSON; inconclusive is not failed, but neither
passes); **2** no valid report (unknown run, contract mismatch, bad
catalogue, DB/env failure — error JSON on stderr). `--persist` writes
verdicts over a separate controller connection; without it the CLI
mutates nothing. An independent consumer needs only the JSON file plus
this table to accept or reject a run.

## Fleet of checks (4.2 adversarial classes)

Missing row, wrong field, wrong qualification, incomplete enrichment
(fields null while expected enriched), duplicate create, unexpected
audit side effects, false success (row present, fields wrong),
stale-write overwrite (accepted row regressed), cross-run leakage
(run-2 rows invisible to run-1), invalid-event acceptance — each flips
the verdict with a named violation; no false negatives in the suite.
