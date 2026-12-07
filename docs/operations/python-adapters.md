# Python HTTP adapters (task 5.2)

_Code: `implementations/python/adapters/`. Tests:
`tests/test_adapters_unit.py` (29 respx tests)._

The adapters own transport only: endpoint paths, D39 correlation headers,
connect/read/per-attempt/overall timeouts, bounded retries, and response
parsing. They do **not** call `qualify()`, interpret a CRM `409` as a business
decision, or choose degradation/escalation. Those responsibilities stay in the
workflow pipeline (task 5.3).

## Modules

| Module | Responsibility |
|---|---|
| `settings.py` | `AdapterSettings` from a frozen profile; base URLs from `ENRICHMENT_BASE_URL` / `CRM_BASE_URL` |
| `models.py` | Normalized `AdapterResult`, per-attempt telemetry, failure taxonomy |
| `retry.py` | `Deadline`, deterministic `RetryPolicy`, `execute_with_retry` |
| `enrichment.py` | `GET /enrich/{domain}` against Mockoon; parses with the frozen `parse_enrichment` |
| `crm.py` | `POST /crm/upsert` against the stateful CRM; interprets `200` and `409` |

## Timeout composition

One `Deadline` is created per event from the profile's `timeouts.total_ms` and
is a **required** argument to both adapter calls (5.3). It is never reset per
adapter or per attempt.

```python
deadline = Deadline.from_timeouts(settings.timeouts)
enrichment = await enrich_adapter.enrich(domain, ..., deadline=deadline)
crm = await crm_adapter.upsert(upsert, ..., deadline=deadline)
```

| Layer | Source | Behavior |
|---|---|---|
| Connect | `timeouts.connect_ms` | Capped by the remaining event budget |
| Read | `timeouts.read_ms` | Capped by the remaining event budget |
| Per-attempt | `min(read_ms, remaining)` | Enforced with `asyncio.timeout` around one exchange |
| Overall | `timeouts.total_ms` | No attempt starts after it; no backoff that cannot fit is slept |

For the `small` profile: connect 500 ms, read 2000 ms, overall 5000 ms. A
retry never receives a fresh 5 s budget: after the first attempt consumes
time, the remaining budget caps the next connect/read and the backoff.

If the deadline expires before an attempt, the adapter returns
`CallStatus.DEADLINE_EXCEEDED` with zero attempts. If a required backoff does
not fit, it returns `DEADLINE_EXCEEDED` after the attempts already made.

## Retry classification (D34)

| Condition | Attempt kind | Retried? |
|---|---|---|
| `200` with a contract-valid enrichment body | `SUCCESS` | — |
| `200` with invalid JSON, non-object, contract violation, or domain mismatch | `MALFORMED` | Yes, bounded by `malformed_max_retries` (1 retry for `small`) |
| Timeout (client or `asyncio` cap) | `TRANSIENT` / `timeout` | Yes, if `retry_on_errors` includes `timeout` |
| Connection/reset/transport error | `TRANSIENT` / `connection_error` | Yes, if listed |
| Status in `retry_on_status` (`429, 500, 502, 503, 504`) | `TRANSIENT` / `http_status` | Yes, up to `max_attempts` |
| `401` / `403` | `PERMANENT` / `unauthorized` | No — escalation is a pipeline decision |
| Other `4xx` | `PERMANENT` / `invalid_request` | No |
| `5xx` not in `retry_on_status` | `PERMANENT` / `http_status` | No |
| CRM `409` (`stale_write`, `conflicting_duplicate`) | `SUCCESS` with `CrmRejection` | **No** — business outcome |
| CRM `200` with an uninterpretable body | `TRANSIENT` / `malformed_response` | Yes, up to `max_attempts` (safe because identity is unchanged) |

`max_attempts` caps total attempts (3 for `small`). Malformed enrichment has
its own smaller cap: `malformed_max_retries + 1` attempts. There is no path
that retries indefinitely.

## Deterministic backoff

```
delay_ms = min(max_delay_ms,
               base_delay_ms * multiplier^(retry_number - 1)
               + deterministic_jitter_ms(seed, retry_number, jitter_ms))
```

The jitter is `SHA-256("<adapter>:<correlation_id>:<retry_number>")` mapped to
`[0, jitter_ms]`. It is reproducible across processes and machines, and is
never drawn from an unseeded RNG. `Retry-After` (delta-seconds or HTTP-date)
is honored when `honor_retry_after` is true: the delay becomes
`max(backoff, min(retry_after, max_retry_after_seconds))`.

## Correlation and attempt windows

Every attempt sends:

```
X-FlowBench-Run-Id
X-FlowBench-Event-Id
X-FlowBench-Implementation
X-FlowBench-Correlation-Id
X-FlowBench-Attempt
X-FlowBench-Scenario        (only when supplied)
```

`X-FlowBench-Attempt` increments per HTTP attempt. This is what makes the
frozen Mockoon/CRM attempt-window faults (`^[12]$`, `^1$`) apply identically
to Python and n8n.

`attempt_start` lets a redelivered receipt continue the window instead of
replaying attempt 1 forever. 5.3 should pass
`(claim.attempt - 1) * policy.max_attempts + 1`, so a reclaimed worker
generation starts after the attempts already consumed.

## CRM idempotency after a lost response

The adapter always reuses the same `business_key`, `event_id`, `received_at`,
and `record` across retries. The key reliability case is covered directly in
`test_crm_lost_response_then_duplicate_has_one_business_effect`:

1. the CRM applies the create;
2. the response is lost (`httpx.ReadTimeout` raised by the fake transport);
3. the adapter retries with the identical request identity;
4. the frozen `decide()` core returns `duplicate`;
5. the fake records **one** business effect and the adapter returns
   `CrmAcceptance(status="duplicate")`.

The unit test uses the real `simulator.crm.service.decide` core rather than a
hand-written duplicate rule. The same sequence against the live CRM service is
covered by the workflow integration suite (5.3/5.7); this test pins the
adapter's contribution (identity preservation) without a container.

## Telemetry

Every attempt emits `adapter.attempt` with `adapter`, `attempt`,
`attempt_kind`, `status_code`, `duration_ms`, `failure_kind`, `error`,
`retry_after_seconds`, and `deadline_remaining_ms`. The ambient correlation
context adds `run_id`, `event_id`, `correlation_id`, and `implementation`.
Each call ends with `adapter.result` carrying `result_status`,
`attempt_count`, and the final failure. Attempt telemetry is also returned in
`AdapterResult.attempts` so 5.3 can persist it.

## Configuration

`AdapterSettings.from_profile(profile)` copies the profile's `timeouts` and
`retry` objects by reference (the frozen profile is the single source of
truth). Base URLs come from `ENRICHMENT_BASE_URL` / `CRM_BASE_URL`, defaulting
to the host-side Compose ports `127.0.0.1:18080` and `127.0.0.1:18100`.

## Evidence (2026-12-07)

```
$ .venv/bin/pytest tests/test_adapters_unit.py -q
29 passed

$ .venv/bin/pytest -q -m "not integration"
346 passed, 68 deselected

$ .venv/bin/ruff check implementations/python/adapters tests/test_adapters_unit.py
All checks passed!
$ .venv/bin/ruff format --check implementations/python/adapters tests/test_adapters_unit.py
7 files already formatted
$ .venv/bin/mypy --strict implementations/python/adapters tests/test_adapters_unit.py
Success: no issues found in 7 source files
```
