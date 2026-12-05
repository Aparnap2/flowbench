# Mockoon capability spike — evidence (task 3.1)

_Probed 2026-12-05 against `mockoon/cli:9.11.0` (pinned), environment
`mockoon/environments/none.json` built by `scripts/build_mockoon_env.py`
from `mockoon/catalog/domains.json`. Probe: `scripts/mockoon_spike_probe.py`
(6/6 checks). Regression tests: `tests/test_mockoon_env.py` (static),
`tests/test_mockoon_spike.py` (live, skip-guarded when the service is down)._

## Verdict

**Spike gate passed via the documented fallback.** Mockoon deterministically
serves contract-exact enrichment, header-targeted fault rules, configured
latency, and ingestible transaction logs. Data-bucket CRUD serving did
**not** engage from hand-authored environment files (below), so the
pre-documented fallback — one regular route per catalogue domain — is the
production shape (D77).

## Capability evidence

| Capability | Result | Evidence |
|---|---|---|
| Same domain → identical response | ✅ | Two GETs byte-identical; SHA-256 identical across container restart (`671d0819…`) |
| Contract-exact payload | ✅ | Body parses with frozen `parse_enrichment` (no extra fields) |
| Fault rule targets event + attempt | ✅ | `X-FlowBench-Scenario: rate-limit-spike` + remove/retry attempts: 429, 429, 200; `Retry-After: 1` on 429 |
| Malformed body | ✅ | Rule returns `not-json{{{` verbatim (`disableTemplating`); contract parser rejects |
| Configured latency observable | ✅ | Slow rule (1500 ms) measured 1505–1548 ms; default catalogue latency 25 ms (profile) measured ~29 ms |
| Transaction logs ingestible | ✅ | `GET /mockoon-admin/logs` with bearer token; entries carry `X-FlowBench-Attempt` values `1`, `2`, `3` distinguishably. No per-call duration in logs (known; configured latency + e2e latency cover measurement) |
| Scenario switching reproducible | ✅ | `rate-limit.json` env (ephemeral container): attempt 1 → 429 without scenario header, attempt 3 → 200 catalogue. Switching = restart with a different env file |
| Unknown domain | ✅ honest 404 | No route → 404; no invented data |
| No faker/random | ✅ | No generation helpers anywhere; static test greps artifacts for `faker`/`oneOf` |

## CRUD finding (why the fallback)

Seven hand-authored CRUD variants were probed on the pinned image
(prefix vs `enrich/:domain` endpoints, `crudKey` = `domain` vs `id`,
bucket referenced by short id vs UUID, items with and without `id`,
minimal single-response route mirroring Mockoon's own fixture bucket
shape). Every variant returned **empty 200 bodies** for both collection
and item GETs, while the bucket itself parsed (`parsed: true,
validJson: true` via admin events). Bucket serving from hand-written
environment files did not engage on 9.11.0; rather than fight undocumented
file-format details, the documented fallback was adopted: generated
regular routes per domain from the same catalogue. If a future Mockoon
upgrade makes CRUD serving work from files, migrating is a builder change
only — routes, rules, and logs already proved out.

## Decisions carried into 3.x

- **D77** Regular per-domain routes are the enrichment serving shape;
  catalogue coverage for generator-emitted domains is finalized in the
  simulator task (3.3/3.4 split in the plan numbering used by the repo:
  CRM is 3.2, log ingestion follows). Scenario env files beyond
  `none`/`rate-limit` (temp outage, timeout, malformed, persistent) are
  built by the same generator pattern.
- Admin API token is env-driven (`MOCKOON_ADMIN_API_TOKEN`, loopback-only
  bind); controller log ingestion (3.x) pages `/mockoon-admin/logs`.
- Live spike tests skip when the service is unreachable, keeping the
  PostgreSQL-only CI integration job green; `make up` + `make
  test-integration` exercises them locally.
