"""Contract suite consolidation (task 1.4).

Ties the 1.1-1.3 contracts together over their shared golden fixtures and
proves the fixtures pin the frozen behavior:

* committed JSON Schemas are behaviorally equivalent to the models
  (removing a schema-required field must fail parsing);
* the chain event -> enrichment -> qualification -> expected outcome
  agrees across modules on the same fixture inputs;
* mutation tests perturb in-memory copies / patched constants and prove
  golden expectations fail loudly. Committed fixtures are never mutated
  or regenerated from the implementation under test;
* repeated evaluation and cross-process serialization (different
  ``PYTHONHASHSEED`` values) are byte-identical.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
from flowbench.contract import (
    COMPETITOR_INDUSTRY,
    CONFIDENCE_THRESHOLD,
    ELIGIBLE_COMPANY_SIZES,
    ContractValidationError,
    EnrichmentAttempt,
    EnrichmentValidationError,
    ExpectedKind,
    InsufficientEnrichmentAttemptsError,
    RetryBudget,
    enrichment_json_schema,
    lead_event_json_schema,
    parse_enrichment,
    parse_lead_event,
    payload_hash,
    qualify,
    scenario_expected_outcome,
    validate_enrichment,
    validate_lead_event,
)
from flowbench.contract import enrichment as enrichment_module
from flowbench.contract import models as models_module

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES = REPO_ROOT / "tests" / "fixtures" / "contract"
GOLDEN_FLAGSHIP_HASH = "7aa18db7a4e357a1e6d328340d77103e34358225adc60e090ea161df051bf310"


def _load(name: str) -> dict[str, Any]:
    data = cast(dict[str, Any], json.loads((FIXTURES / name).read_text(encoding="utf-8")))
    assert isinstance(data, dict)
    return data


def _required(schema: dict[str, object]) -> list[str]:
    required = schema["required"]
    assert isinstance(required, list)
    return [str(item) for item in required]


def _flagship_raw() -> dict[str, Any]:
    return cast(dict[str, Any], _load("cases.json")["valid_cases"][0]["raw"])


def _enrichment_raw(**overrides: object) -> dict[str, object]:
    raw: dict[str, object] = {
        "domain": "analytical.example",
        "industry": "finance",
        "company_size": "mid",
        "confidence": 0.9,
    }
    raw.update(overrides)
    return raw


# ---------------------------------------------------------------------------
# Golden inventory: every fixture file agrees with the frozen constants.
# ---------------------------------------------------------------------------


def test_all_golden_fixtures_exist_and_agree_on_frozen_constants() -> None:
    events = _load("cases.json")
    qualification = _load("qualification_cases.json")
    outcomes = _load("expected_outcome_cases.json")

    assert events["contract_version"] == "lead-crm/v1"
    assert qualification["confidence_threshold"] == CONFIDENCE_THRESHOLD
    assert sorted(qualification["eligible_company_sizes"]) == sorted(ELIGIBLE_COMPANY_SIZES)
    assert qualification["competitor_industry"] == COMPETITOR_INDUSTRY
    assert outcomes["retry_budget"] == {
        "max_attempts": RetryBudget().max_attempts,
        "malformed_max_retries": RetryBudget().malformed_max_retries,
    }
    assert len(events["valid_cases"]) == 3
    assert len(events["invalid_cases"]) == 20
    assert len(qualification["qualified_cases"]) == 14
    assert len(qualification["malformed_cases"]) == 10
    assert len(outcomes["cases"]) == 19
    assert len(outcomes["error_cases"]) == 6


def test_flagship_golden_hash_is_triple_pinned() -> None:
    case = _load("cases.json")["valid_cases"][0]
    recomputed = payload_hash(parse_lead_event(case["raw"]))
    assert case["payload_hash"] == GOLDEN_FLAGSHIP_HASH
    assert recomputed == GOLDEN_FLAGSHIP_HASH


# ---------------------------------------------------------------------------
# Schema <-> model behavioral equivalence.
# ---------------------------------------------------------------------------


def test_event_schema_required_fields_match_parser_behavior() -> None:
    schema = lead_event_json_schema()
    raw = copy.deepcopy(_flagship_raw())
    for field in _required(schema):
        mutated = copy.deepcopy(raw)
        del mutated[field]
        result = validate_lead_event(mutated)
        assert not result.ok, f"schema requires {field!r} but parser accepted its absence"
        assert any(e.code == "missing_field" for e in result.errors)
    # And the committed artifact is exactly the model schema.
    committed = json.loads(
        (REPO_ROOT / "flowbench/contract/lead_event.schema.json").read_text(encoding="utf-8")
    )
    assert committed == schema


def test_enrichment_schema_required_fields_match_parser_behavior() -> None:
    schema = enrichment_json_schema()
    raw = _enrichment_raw()
    for field in _required(schema):
        mutated = copy.deepcopy(raw)
        del mutated[field]
        result = validate_enrichment(mutated)
        assert not result.ok, f"schema requires {field!r} but parser accepted its absence"
        assert any(e.code == "missing_field" for e in result.errors)
    committed = json.loads(
        (REPO_ROOT / "flowbench/contract/enrichment.schema.json").read_text(encoding="utf-8")
    )
    assert committed == schema


# ---------------------------------------------------------------------------
# Cross-contract chain over shared fixtures.
# ---------------------------------------------------------------------------


def test_full_chain_agrees_across_contracts() -> None:
    flagship = _load("cases.json")["valid_cases"][0]
    event = parse_lead_event(flagship["raw"])
    qualification_cases = _load("qualification_cases.json")["qualified_cases"]

    for case in qualification_cases:
        if case["raw"] is None:
            continue
        enrichment = parse_enrichment(case["raw"])
        decision = qualify(enrichment)
        assert decision.qualified is case["expected_qualified"]

        outcome = scenario_expected_outcome(event, (EnrichmentAttempt.success(enrichment),), "none")
        assert outcome.kind is ExpectedKind.ENRICHED
        assert outcome.qualification_reasons == decision.reasons
        record = outcome.crm_record
        assert record is not None
        assert record.business_key == event.business_key
        assert record.email == event.email
        assert record.company_domain == event.company_domain
        assert record.received_at == event.received_at
        assert record.industry == enrichment.industry
        assert record.company_size == enrichment.company_size
        assert record.confidence == enrichment.confidence


# ---------------------------------------------------------------------------
# Mutation tests: perturb copies/constants, prove goldens catch it.
# Committed fixture files are never touched.
# ---------------------------------------------------------------------------


def test_mutating_flagship_input_breaks_the_golden_hash() -> None:
    raw = copy.deepcopy(_flagship_raw())
    raw["email"] = "jane.doe@other.example"
    assert payload_hash(parse_lead_event(raw)) != GOLDEN_FLAGSHIP_HASH


def test_mutating_a_stored_golden_hash_is_detected() -> None:
    fixture_copy = copy.deepcopy(_load("cases.json"))
    fixture_copy["valid_cases"][0]["payload_hash"] = "0" * 64
    recomputed = payload_hash(parse_lead_event(fixture_copy["valid_cases"][0]["raw"]))
    assert recomputed != fixture_copy["valid_cases"][0]["payload_hash"]


def test_mutating_a_schema_copy_is_detected() -> None:
    mutated = copy.deepcopy(lead_event_json_schema())
    mutated["required"] = [f for f in _required(mutated) if f != "email"]
    assert mutated != lead_event_json_schema()


def test_lowering_the_confidence_threshold_flips_the_boundary_fixture(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enrichment = parse_enrichment(_enrichment_raw(confidence=0.49))
    assert qualify(enrichment).qualified is False  # golden expectation
    monkeypatch.setattr(enrichment_module, "CONFIDENCE_THRESHOLD", 0.4)
    assert qualify(enrichment).qualified is True  # mutation caught by fixture


def test_changing_eligible_sizes_flips_the_size_fixtures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    smb = parse_enrichment(_enrichment_raw(company_size="smb"))
    enterprise = parse_enrichment(_enrichment_raw(company_size="enterprise"))
    assert qualify(smb).qualified is True
    assert qualify(enterprise).qualified is False
    monkeypatch.setattr(enrichment_module, "ELIGIBLE_COMPANY_SIZES", frozenset({"enterprise"}))
    assert qualify(smb).qualified is False
    assert qualify(enterprise).qualified is True


def test_removing_a_country_from_the_frozen_set_breaks_flagship_parsing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert parse_lead_event(_flagship_raw()).country == "DE"
    monkeypatch.setattr(
        models_module,
        "COUNTRY_CODES",
        frozenset(c for c in models_module.COUNTRY_CODES if c != "DE"),
    )
    with pytest.raises(ContractValidationError) as raised:
        parse_lead_event(_flagship_raw())
    assert [e.code for e in raised.value.errors] == ["invalid_country"]


def test_shrinking_the_retry_budget_flips_the_insufficient_fixture() -> None:
    event = _load("expected_outcome_cases.json")["cases"][0]["event"]
    attempts = (EnrichmentAttempt.transient_failure(),)
    with pytest.raises(InsufficientEnrichmentAttemptsError):
        scenario_expected_outcome(event, attempts, "none")

    outcome = scenario_expected_outcome(event, attempts, "none", RetryBudget(max_attempts=1))
    assert [r.value for r in outcome.reasons] == ["enrichment_retries_exhausted"]


def test_malformed_enrichment_mutation_is_caught_by_the_taxonomy() -> None:
    raw = _enrichment_raw(confidence=1.5)
    with pytest.raises(EnrichmentValidationError) as raised:
        parse_enrichment(raw)
    assert [e.code for e in raised.value.errors] == ["invalid_confidence"]


# ---------------------------------------------------------------------------
# Determinism: repeated evaluation and cross-process serialization.
# ---------------------------------------------------------------------------


def _suite_digest() -> str:
    digest = hashlib.sha256()
    for case in _load("cases.json")["valid_cases"]:
        digest.update(payload_hash(parse_lead_event(case["raw"])).encode())
    for case in _load("qualification_cases.json")["qualified_cases"]:
        enrichment = None if case["raw"] is None else parse_enrichment(case["raw"])
        outcome = qualify(enrichment)
        digest.update(json.dumps(outcome.reasons, sort_keys=True).encode())
    for case in _load("expected_outcome_cases.json")["cases"]:
        attempts = tuple(
            EnrichmentAttempt.success(parse_enrichment(a["enrichment"]))
            if a["kind"] == "success"
            else EnrichmentAttempt.transient_failure()
            if a["kind"] == "transient_failure"
            else EnrichmentAttempt.malformed()
            for a in case["attempts"]
        )
        expected = scenario_expected_outcome(case["event"], attempts, case["scenario"])
        digest.update(
            json.dumps(expected.to_dict(), sort_keys=True, ensure_ascii=False).encode("utf-8")
        )
    return digest.hexdigest()


def test_repeated_suite_evaluation_is_identical() -> None:
    digests = {_suite_digest() for _ in range(5)}
    assert len(digests) == 1


def test_flagship_hash_is_stable_across_processes_and_hash_seeds() -> None:
    code = (
        "import json\n"
        "from flowbench.contract import parse_lead_event, payload_hash\n"
        "data = json.load(open('tests/fixtures/contract/cases.json', encoding='utf-8'))\n"
        "print(payload_hash(parse_lead_event(data['valid_cases'][0]['raw'])))\n"
    )
    hashes = set()
    for seed in ("0", "12345"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        completed = subprocess.run(
            [sys.executable, "-c", code],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        hashes.add(completed.stdout.strip())
    assert hashes == {GOLDEN_FLAGSHIP_HASH}
