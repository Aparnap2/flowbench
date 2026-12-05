# Lead event contract — `lead-crm/v1` (frozen)

_Implemented 2026-12-04 (task 1.1). Code: `flowbench/contract/models.py`.
Machine-readable schema: `flowbench/contract/lead_event.schema.json`.
Fixtures: `tests/fixtures/contract/cases.json` (consumed by `tests/test_contract.py`)._

Both implementations (Python, task 5.x; n8n, task 6.x) must parse raw payloads
into the same normalized event defined here. Neither implementation may invent
its own normalization. The n8n Code-node mirror must implement the algorithm
below exactly; the shared fixtures are the compatibility test.

## Canonical schema

| Field | Type | Required | Normalization summary |
|---|---|---|---|
| `event_id` | string ≤128 | yes | trim; `[A-Za-z0-9][A-Za-z0-9._:-]*` |
| `contract_version` | string | no (default `lead-crm/v1`) | must equal `lead-crm/v1` exactly |
| `email` | string ≤254 | yes | trim, casefold; ASCII; one `@`; local ≤64; multi-label domain |
| `first_name` | string ≤100 | yes | NFC, trim, collapse whitespace; ≥1 letter |
| `last_name` | string ≤100 | yes | same as `first_name` |
| `company_name` | string ≤200 | yes | NFC, trim, collapse whitespace; ≥1 letter or digit |
| `company_domain` | string ≤253 | yes | trim, casefold, drop trailing dot, drop one leading `www.`; multi-label, alpha TLD ≥2 |
| `country` | string | yes | trim, uppercase; must be an ISO 3166-1 alpha-2 code (249 assigned codes; `UK`/`EU` are not valid — use `GB`) |
| `job_title` | string ≤100 or null | no | NFC, collapse whitespace; blank → null |
| `source` | enum or null | no | trim, casefold; one of `website`, `referral`, `partner`, `event`, `import`; blank → null |
| `received_at` | ISO 8601 timestamp | yes | must carry a UTC offset; converted to UTC |

Unknown/extra fields are rejected (`additionalProperties: false`).

## Normalization rules (deterministic, mirror-exact)

- **Whitespace trim** means Unicode whitespace at both ends. **Collapse** means
  every internal whitespace run becomes one ASCII space.
- **Case folding** is Unicode casefold. Emails and domains are ASCII-only in
  v1, where casefold and lowercase agree, so the n8n mirror may use
  `toLowerCase()` for those fields. Names keep their case.
- **Names/company** are NFC-normalized (`unicodedata.normalize("NFC", …)` /
  JS `String.prototype.normalize("NFC")`), trimmed, whitespace-collapsed.
  Control characters (category Cc) are rejected.
- **`company_domain`** additionally drops a trailing dot and one leading
  `www.` label. **Email domains do not** drop `www.`: `user@www.example.com`
  and `user@example.com` are different business keys.
- **`received_at`** must have an offset; naive timestamps are invalid.
  Normalized form is UTC, rendered `YYYY-MM-DDTHH:MM:SS[.fraction]Z` with
  trailing fractional zeros trimmed (canonical JSON only; the parsed value is
  a `datetime`). The workload generator emits whole-second timestamps.

### Business key and identity semantics (D8, D9, D27)

- `business_key` = normalized `email`. One CRM record per business key per run.
- **Duplicate delivery**: same `event_id`, identical normalized content
  (identical `payload_hash`). **Conflicting duplicate**: same `event_id`,
  different content — this is never a silent redelivery.
- **Repeat lead**: new `event_id`, already-seen business key. Convergence is
  deterministic last-write-wins by `received_at`, tie-broken by `event_id`.
- `classify_duplicate_modes(events)` assigns exactly one mode per event in
  dataset order: `none`, `duplicate_delivery`, `repeat_lead`,
  `conflicting_duplicate`.

## Error taxonomy

`validate_lead_event(raw)` never raises; it returns the normalized event or
every violation as `ContractError {code, field, message}`. All violations in a
payload are collected, and repeated validation of the same input yields the
same ordered errors.

| Code | Meaning |
|---|---|
| `missing_field` | required field absent |
| `unknown_field` | field not in the schema |
| `invalid_type` | value is not the required JSON type (e.g. numeric email) |
| `invalid_value` | fallback for other value violations |
| `blank_value` | required field empty after trimming |
| `field_too_long` | normalized value exceeds its length cap |
| `invalid_event_id` | charset/structure violation |
| `invalid_email` | malformed local part or domain part |
| `invalid_domain` | malformed `company_domain` |
| `invalid_country` | not an ISO 3166-1 alpha-2 code |
| `invalid_name` | no letter, or control characters |
| `invalid_company` | no letter/digit, or control characters |
| `invalid_timestamp` | unparsable, or missing UTC offset |
| `unsupported_contract_version` | `contract_version` ≠ `lead-crm/v1` |
| `unsupported_source` | `source` outside the v1 enum |

Correctly rejected invalid events are **not** verified outcomes (D12).

## Canonical serialization and hashing

Canonical form (used for `payload_hash`, stored on ingest receipts):

- keys sorted; separators `,` and `:`; UTF-8 with `ensure_ascii=False`
  (unicode characters are emitted literally);
- absent optionals serialize as explicit `null`;
- `received_at` uses the trimmed `Z` format above.

`payload_hash` is the SHA-256 hex of those bytes. Equivalent inputs that
differ only in key order, email case/whitespace, country case, or timestamp
offset representation produce identical canonical bytes and hashes.

Flagship frozen example — the messy fixture input
(`"  Jane.DOE@Example.COM "`, `"WWW.Acme-Widgets.COM."`, `"2026-12-04T07:00:00+02:00"`, …)
normalizes to `jane.doe@example.com` / `acme-widgets.com` / `2026-12-04T05:00:00Z`
with `payload_hash = 7aa18db7a4e357a1e6d328340d77103e34358225adc60e090ea161df051bf310`.
Any change to these rules must change the hash and bump the contract version.

## Enrichment payload and qualification rule (frozen, task 1.2)

The enrichment simulator returns exactly
`{domain, industry, company_size, confidence}` per domain
(`flowbench/contract/enrichment.py`, schema artifact
`flowbench/contract/enrichment.schema.json`). Field rules: `domain` uses the
same normalization as `company_domain`; `industry` is trimmed/casefolded with
collapsed whitespace; `company_size` is a casefolded token with
whitespace/hyphen runs folded to `_`; `confidence` is a finite number in
[0, 1] (integers allowed, booleans and numeric strings rejected). Unknown
fields are rejected. Malformed payloads fail parsing with the codes
`missing_field`, `unknown_field`, `invalid_type`, `invalid_value`,
`blank_value`, `field_too_long`, `invalid_domain`, `invalid_confidence`.

The qualification rule is frozen independently of the simulator — catalogue
data changes must never change what counts as qualified:

```text
qualified = enrichment_status == "enriched"
            and company_size in {"smb", "mid"}
            and industry != "competitor"
            and confidence >= 0.5
```

Layering: `enrichment_status == "enriched"` corresponds to a successfully
parsed payload; unavailable (or malformed after the caller's bounded retry)
is represented by passing `None` to `qualify()`. The scenario-aware
expected-outcome evaluator (task 1.3) maps that case to the degraded CRM row
(`enrichment_status=unavailable`, `qualification_status=needs_review`,
terminal `escalated`) per D23.

| Condition | Result |
|---|---|
| confidence 0.49 | not qualified — `confidence_below_threshold` |
| confidence 0.50 (other conditions pass) | qualified |
| industry `competitor` (only this literal; `software` passes) | not qualified — `competitor_industry` |
| company_size `smb` or `mid` | eligible |
| any other company_size token (`enterprise`, future buckets) | not qualified — `company_size_ineligible` |
| enrichment unavailable (`None`) | not qualified — `enrichment_unavailable` |

`qualify()` is pure (no I/O, no mutation) and reports **all** failing
conditions in the frozen order: confidence, competitor, company size.
Evidence: `tests/test_qualification.py` (31 tests) over shared fixtures in
`tests/fixtures/contract/qualification_cases.json` — the same fixtures the
n8n mirror must satisfy.

## Reference expected-outcome evaluator (task 1.3)

`flowbench/contract/outcomes.py` is the independent oracle: it defines what
should happen from the frozen contracts, the scenario, and the enrichment
attempts **observed by the controller in simulator logs** — never from
implementation-reported status, qualification, or CRM claims.

Layers:

1. `base_expected_outcome(event, enrichment)` — no-fault target for a
   validated event. Enriched → expected CRM row with
   `qualification_status` from `qualify()` and terminal `verified`.
   `enrichment=None` → degraded row (`enrichment_status=unavailable`,
   `qualification_status=needs_review`, terminal `escalated`).
2. `scenario_expected_outcome(event, attempts, scenario, retry_budget)` —
   accepts a validated `LeadEvent` or a raw mapping, plus the observed
   `EnrichmentAttempt` history (success / transient failure / malformed).
   Default budget mirrors the profiles: `max_attempts=3`,
   `malformed_max_retries=1`.

Reduction rules, in order:

| Observed history | Expected outcome |
|---|---|
| event invalid (raw mapping fails 1.1) | `rejected`, no CRM row, reason `invalid_event` (scenario-independent) |
| any successful attempt | enriched expectation from the first success (temporary outage / rate limit / timeout recovered) |
| malformed count ≥ `malformed_max_retries + 1` | degraded, reason `malformed_enrichment_exhausted` |
| persistent-outage scenario, any non-empty all-fail history | degraded, reason `persistent_enrichment_outage` |
| total attempts ≥ `max_attempts`, no success | degraded, reason `enrichment_retries_exhausted` |
| otherwise (no success, no budget exhausted) | `InsufficientEnrichmentAttemptsError` — explicit, never implicit success |

Unknown scenario names raise `UnsupportedScenarioError` before anything
else is evaluated. `ScenarioKind` mirrors the twelve
`configs/faults/*.yaml` names exactly (a test enforces this). Scenarios
targeting delivery/CRM/interruption do not change the enrichment
expectation; their convergence expectations are checked against CRM state
and audit logs by the verifier. Repeat-lead winner selection (and the
`superseded` terminal state) is dataset-level and belongs to tasks 2.1/4.1,
not to this per-event oracle.

Observed responses ≠ expected outcome: a temporary Mockoon failure is an
input attempt, not an expectation. If a later attempt succeeds, the
expectation is the enriched row; if budgets exhaust, it is the degraded
row. The implementation's own retry behavior is thus measured against
simulator-observed facts, not taken on trust.

Evidence: `tests/test_outcomes.py` (32 tests) over
`tests/fixtures/contract/expected_outcome_cases.json` — 19 scenario cases,
1 invalid-event case, 6 explicit-error cases, plus purity/repeatability,
custom budgets, and scenario-enum/config mirroring.

## Contract suite consolidation (task 1.4)

`tests/test_contract_suite.py` consolidates 1.1–1.3 over the four golden
fixture files (`cases.json`, `qualification_cases.json`,
`expected_outcome_cases.json`, plus the two committed JSON Schemas):

- every fixture file must agree with the frozen constants (contract
  version, confidence threshold, eligible sizes, competitor industry,
  retry budget);
- schema↔model equivalence is behavioral: removing any schema-required
  field from a valid payload must make the parser fail `missing_field`;
- the full chain (event → enrichment → `qualify()` → expected outcome)
  must agree across modules on shared inputs;
- **mutation tests** prove the goldens pin behavior: perturbing copies of
  inputs/hashes/schemas, or monkeypatching frozen constants
  (threshold, eligible sizes, country set, retry budget) in-memory, flips
  results and is caught. Committed fixtures are never mutated and never
  regenerated from the implementation under test;
- determinism: five repeated whole-suite evaluations digest identically,
  and the flagship payload hash is identical in subprocesses run with
  different `PYTHONHASHSEED` values.

## Compatibility and versioning

- `contract_version` is stored on every run; comparisons refuse mismatched
  contract versions or dataset hashes (D28).
- Additive optional fields with defaults may be added in a minor revision of
  the *document*, but any change to normalization, requiredness, canonical
  serialization, or the taxonomy is a breaking change requiring a new
  `contract_version` (e.g. `lead-crm/v2`) and a new schema artifact.
- The committed `lead_event.schema.json` must always equal
  `LeadEvent.model_json_schema()`; a unit test enforces this.

## Evidence

`tests/test_contract.py` (45 tests): 3 valid fixtures (incl. the frozen
flagship hash), 20 invalid fixtures covering every taxonomy code, a
four-mode duplicate sequence, length/Unicode/whitespace boundaries, timestamp
offset equivalence, frozen-model immutability, and schema-artifact equality.
