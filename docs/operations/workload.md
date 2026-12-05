# Deterministic workload generator (task 2.1)

_Implemented 2026-12-05. Code: `benchmark/workload.py`._

`generate_workload(WorkloadConfig)` builds the frozen dataset for a profile
(`small`/`medium`/`large`): distinct lead events with stable sequence
order, a canonical JSON manifest, and rows for `bench.workload_events`.

## Semantics

- **Distinct events are rows.** `bench.workload_events` is keyed by
  `(run_id, event_id)`, so duplicate deliveries cannot be second rows.
  `duplicate_delivery_pct` therefore flags that share of *valid* distinct
  events for double delivery: manifest events carry `deliveries: 2` and
  `duplicate_mode: duplicate_delivery`; the controller performs the extra
  delivery at run time (same `event_id`, byte-identical payload).
- **Repeat leads** are distinct events with a new `event_id`, the source
  lead's normalized email, and a strictly later `received_at` (source +
  1h–24h). After the deterministic shuffle, classification by sequence may
  label the source as the repeat when the repeat is delivered first —
  the out-of-order case (B7). Winner selection remains `received_at` /
  `event_id` (D27, applied by the verifier).
- **Invalid events** are valid-shaped events with one deterministic
  mutation (bad/missing email, invalid country, blank first name, bad
  `event_id`, naive timestamp). They must fail contract parsing and are
  never verified outcomes (D12).
- **Counts** convert percentages with round-half-up, so realized shares are
  within one event of configured values. Impossible combinations (repeat
  or duplicate counts exceeding valid events after rounding) raise
  `ValueError` instead of silently generating a different workload.
- **Determinism:** sampling uses a local SplitMix64 PRNG seeded from the
  profile seed — no `random` module (its helper algorithms may change
  between Python versions), no hash-order dependence. Same seed +
  parameters ⇒ byte-identical manifest (`manifest_json`) on any machine.
  Roughly 30% of valid events are emitted in messy-but-valid form (upper
  case email, surrounding whitespace, lower-case country) so both
  implementations must normalize identically.

## Base outcome records (D76)

Each event stores a `base-outcome/v1` record:

- invalid → the evaluator's `rejected` expectation (with validation codes);
- valid → `event_valid`, `business_key`, and the normalized canonical
  event. The enriched expectation is *not* frozen here: it is finalized
  by scenario policy + observed enrichment at verification time (D23),
  because the Mockoon catalogue (task 3.1) does not exist yet and the
  generator must not pre-empt its data with guesses.

## Persistence

`persist_workload_events(conn, run_id, dataset)` inserts into
`bench.workload_events` (payload as JSONB, base outcome as canonical JSON
text, duplicate mode, `fault_class='none'`). The benchmark run row must
exist first (foreign key); the caller owns connection/role/transaction.
## Dataset hash (task 2.2)

`dataset_hash(dataset)` is the SHA-256 of the exact canonical manifest
bytes. `record_dataset_hash(conn, run_id, dataset)` stores it on the
benchmark run row; `assert_run_matches_dataset` refuses comparison when
the run is unknown, the stored contract version differs, or the stored
hash differs from the computed one (D28). The small-profile golden hash
is pinned in tests (`d18abaf3…feed1a9297`); any generator change must
deliberately re-pin it.

## Evidence

`tests/test_workload.py` (11 tests): exact small-profile counts,
byte-identical manifests per seed, ±1-event percentage tolerance,
repeat/dup/invalid invariants, classification recomputation, explicit
overflow failures. `tests/test_workload_integration.py`: real-PostgreSQL
persistence, mode distribution vs manifest, run isolation.
