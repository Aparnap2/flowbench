# Python implementation metrics (task 5.5)

_Code: `implementations/python/metrics.py`. Tests:
`tests/test_metrics_unit.py` (10) and `tests/test_metrics_integration.py` (7)._

The Python implementation exposes Prometheus metrics at **`GET /metrics`** on
the ingestion app, and the composed app (`create_workflow_app`) mounts the same
endpoint. Metrics exist so a run can be inspected without reading logs, and so
its counters can be reconciled against durable state.

## Design

- **One isolated registry per `Metrics` instance.** Tests build their own; two
  collectors never collide. The process-wide instance is `DEFAULT_METRICS`.
- **Values are read back through the exposition text**, the same view a scraper
  gets, so a metric rename fails the test that claims to check it.
- **`run_id` labels** attribute work to a benchmark run. A delivery that does
  not carry a run id is counted under `run_id=""`; it cannot be attributed.
- **No metric is derived from logs.** Counters come from the same calls that
  perform the work.

## Catalogue

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `flowbench_ingest_requests_total` | counter | `run_id`, `result` | deliveries by `accepted` / `duplicate` / `conflict` / `rejected` / `persistence_failed` |
| `flowbench_worker_claims_total` | counter | `run_id` | durable claims committed |
| `flowbench_worker_releases_total` | counter | `run_id` | retryable claims returned to the queue |
| `flowbench_worker_fenced_total` | counter | `run_id`, `phase` | completion/release rejected because the claim was fenced |
| `flowbench_worker_completions_total` | counter | `run_id`, `status` | receipts that reached `success` / `failed` / `escalated` |
| `flowbench_worker_in_flight` | gauge | `run_id` | claims currently being processed |
| `flowbench_worker_processing_seconds` | histogram | `run_id`, `status` | handler wall-clock time |
| `flowbench_adapter_attempts_total` | counter | `run_id`, `adapter`, `outcome` | HTTP attempts including retries |
| `flowbench_adapter_failures_total` | counter | `run_id`, `adapter`, `kind` | calls that produced no usable value |
| `flowbench_adapter_call_seconds` | histogram | `run_id`, `adapter`, `status` | whole call, across all attempts |
| `flowbench_recovery_sweeps_total` | counter | `run_id` | startup sweeps (`""` = global) |
| `flowbench_recovery_escalated_total` | counter | `run_id` | receipts escalated for spent generations |
| `flowbench_recovery_open_receipts` | gauge | `run_id` | open receipts after the last sweep |

Adapter `status` values are the frozen `CallStatus` vocabulary
(`success`, `permanent_failure`, `retries_exhausted`, `malformed_exhausted`,
`deadline_exceeded`); `kind` is the frozen `FailureKind` vocabulary.

## Reconciliation evidence

The integration suite proves agreement with durable state, not just that a
scrape responds:

- `flowbench_worker_completions_total{status=…}` equals
  `app.ingest_receipts` counts grouped by `terminal_status`;
- `flowbench_worker_claims_total` equals the number of claimed receipts;
- `flowbench_adapter_attempts_total{adapter="enrichment"}` equals the number of
  calls the enrichment double actually observed (a transient failure followed
  by a success is **two** attempts, in one call);
- a permanent `401` increments `flowbench_adapter_failures_total{kind="unauthorized"}`;
- `flowbench_ingest_requests_total` matches the HTTP outcomes of
  accept/duplicate/conflict/rejected;
- the composed app reports exactly one startup sweep and zero open receipts on
  a clean database.

## Reading it

```bash
curl -s http://127.0.0.1:8000/metrics | grep flowbench_
```

Scrape time is not part of the benchmark's measured latency: metrics are
in-process counters, and the controller records its own timings.

## Explicit non-goals

- No scrape configuration or Prometheus deployment in this repo (the benchmark
  reads metrics only when a task asks for them; cost is measured by the
  controller, not by Prometheus).
- No custom buckets per profile; one latency bucket set covers milliseconds to
  the 5 s event budget.
