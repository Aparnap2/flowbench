"""Unit tests for the reference expected-outcome evaluator (task 1.3)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from flowbench.contract import (
    EnrichmentAttempt,
    EnrichmentAttemptKind,
    EnrichmentResult,
    ExpectedKind,
    InsufficientEnrichmentAttemptsError,
    RetryBudget,
    ScenarioKind,
    UnsupportedScenarioError,
    base_expected_outcome,
    parse_enrichment,
    parse_lead_event,
    scenario_expected_outcome,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
CASES_PATH = REPO_ROOT / "tests" / "fixtures" / "contract" / "expected_outcome_cases.json"
FAULTS_DIR = REPO_ROOT / "configs" / "faults"

ERROR_TYPES = {
    "insufficient_enrichment_attempts": InsufficientEnrichmentAttemptsError,
    "unsupported_scenario": UnsupportedScenarioError,
}


def _cases() -> dict[str, Any]:
    data = json.loads(CASES_PATH.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _attempts(raw_attempts: list[dict[str, Any]]) -> tuple[EnrichmentAttempt, ...]:
    attempts: list[EnrichmentAttempt] = []
    for raw in raw_attempts:
        kind = raw["kind"]
        if kind == "success":
            attempts.append(EnrichmentAttempt.success(parse_enrichment(raw["enrichment"])))
        elif kind == "transient_failure":
            attempts.append(EnrichmentAttempt.transient_failure())
        elif kind == "malformed":
            attempts.append(EnrichmentAttempt.malformed())
        else:  # pragma: no cover - fixture hygiene
            raise AssertionError(f"unknown attempt kind {kind!r}")
    return tuple(attempts)


def _enrichment(**overrides: object) -> EnrichmentResult:
    raw: dict[str, object] = {
        "domain": "analytical.example",
        "industry": "finance",
        "company_size": "mid",
        "confidence": 0.9,
    }
    raw.update(overrides)
    return parse_enrichment(raw)


@pytest.mark.parametrize("case", _cases()["cases"], ids=lambda c: c["name"])
def test_scenario_fixture_cases(case: dict[str, Any]) -> None:
    outcome = scenario_expected_outcome(
        case["event"], _attempts(case["attempts"]), case["scenario"]
    )
    expected = case["expected"]
    assert outcome.kind.value == expected["kind"]
    assert outcome.terminal_state == expected["terminal_state"]
    assert outcome.enrichment_status == expected["enrichment_status"]
    assert outcome.qualification_status == expected["qualification_status"]
    assert [r.value for r in outcome.reasons] == expected["reasons"]
    assert [r.value for r in outcome.qualification_reasons] == expected["qualification_reasons"]

    record = outcome.crm_record
    assert record is not None
    assert record.business_key == record.email == "ada@analytical.example"
    if outcome.kind is ExpectedKind.ENRICHED:
        assert record.enrichment_status == "enriched"
        assert record.industry is not None and record.confidence is not None
    else:
        assert record.enrichment_status == "unavailable"
        assert record.industry is None
        assert record.company_size is None
        assert record.confidence is None
        assert record.qualification_status == "needs_review"


def test_invalid_event_case_is_rejected_without_a_record() -> None:
    case = _cases()["invalid_event_case"]
    outcome = scenario_expected_outcome(
        case["event"], _attempts(case["attempts"]), case["scenario"]
    )
    assert outcome.kind is ExpectedKind.REJECTED
    assert outcome.terminal_state == "rejected"
    assert outcome.crm_record is None
    assert outcome.business_key is None
    assert outcome.event_id == "evt-3001"
    assert sorted(e.code for e in outcome.validation_errors) == case["validation_codes"]
    json.dumps(outcome.to_dict())  # must be JSON-serializable for the verifier


@pytest.mark.parametrize("case", _cases()["error_cases"], ids=lambda c: c["name"])
def test_error_fixture_cases_fail_explicitly(case: dict[str, Any]) -> None:
    with pytest.raises(ERROR_TYPES[case["expected_error"]]):
        scenario_expected_outcome(case["event"], _attempts(case["attempts"]), case["scenario"])


def test_scenario_enum_mirrors_the_fault_configs() -> None:
    configured = set()
    for path in sorted(FAULTS_DIR.glob("*.yaml")):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        configured.add(data["name"])
    assert {s.value for s in ScenarioKind} == configured
    assert len(configured) == 12


def test_base_expected_outcome_layers() -> None:
    event = parse_lead_event(_cases()["cases"][0]["event"])
    enriched = base_expected_outcome(event, None)
    assert enriched.kind is ExpectedKind.DEGRADED
    assert [r.value for r in enriched.reasons] == ["enrichment_unavailable"]
    assert enriched.qualification_status == "needs_review"

    qualified = base_expected_outcome(event, _enrichment())
    assert qualified.terminal_state == "verified"
    assert qualified.qualification_status == "qualified"
    assert qualified.crm_record is not None
    assert qualified.crm_record.industry == "finance"


def test_evaluation_is_pure_and_repeatable() -> None:
    case = _cases()["cases"][3]  # temp outage recovers
    raw_event = copy.deepcopy(case["event"])
    snapshot = copy.deepcopy(raw_event)
    attempts = _attempts(case["attempts"])
    first = scenario_expected_outcome(raw_event, attempts, case["scenario"])
    assert raw_event == snapshot
    assert scenario_expected_outcome(raw_event, attempts, case["scenario"]) == first
    parsed = parse_lead_event(snapshot)
    assert scenario_expected_outcome(parsed, attempts, case["scenario"]) == first


def test_attempt_consistency_is_enforced() -> None:
    with pytest.raises(ValueError, match="must carry"):
        EnrichmentAttempt(kind=EnrichmentAttemptKind.SUCCESS)
    with pytest.raises(ValueError, match="only a successful"):
        EnrichmentAttempt(kind=EnrichmentAttemptKind.MALFORMED, enrichment=_enrichment())


def test_retry_budget_validation_and_custom_budgets() -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        RetryBudget(max_attempts=0)
    with pytest.raises(ValueError, match="malformed_max_retries"):
        RetryBudget(malformed_max_retries=-1)

    event = _cases()["cases"][0]["event"]
    transient = EnrichmentAttempt.transient_failure()
    outcome = scenario_expected_outcome(
        event, (transient, transient), "none", RetryBudget(max_attempts=2)
    )
    assert [r.value for r in outcome.reasons] == ["enrichment_retries_exhausted"]

    malformed = EnrichmentAttempt.malformed()
    outcome = scenario_expected_outcome(
        event,
        (malformed,),
        "malformed-enrichment",
        RetryBudget(malformed_max_retries=0),
    )
    assert [r.value for r in outcome.reasons] == ["malformed_enrichment_exhausted"]


def test_unknown_scenario_fails_even_for_a_parsed_event() -> None:
    event = parse_lead_event(_cases()["cases"][0]["event"])
    with pytest.raises(UnsupportedScenarioError) as raised:
        scenario_expected_outcome(event, (EnrichmentAttempt.success(_enrichment()),), "act-of-god")
    assert raised.value.scenario == "act-of-god"
