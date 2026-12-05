"""Unit tests for the frozen qualification rule (task 1.2, no I/O)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from flowbench.contract import (
    COMPETITOR_INDUSTRY,
    CONFIDENCE_THRESHOLD,
    ELIGIBLE_COMPANY_SIZES,
    EnrichmentResult,
    EnrichmentValidationError,
    QualificationReason,
    enrichment_json_schema,
    parse_enrichment,
    qualify,
    validate_enrichment,
)
from pydantic import ValidationError

REPO_ROOT = Path(__file__).resolve().parents[1]
CASES_PATH = REPO_ROOT / "tests" / "fixtures" / "contract" / "qualification_cases.json"
SCHEMA_PATH = REPO_ROOT / "flowbench" / "contract" / "enrichment.schema.json"


def _cases() -> dict[str, Any]:
    data = json.loads(CASES_PATH.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _base_raw(**overrides: object) -> dict[str, object]:
    raw: dict[str, object] = {
        "domain": "acme.example",
        "industry": "finance",
        "company_size": "mid",
        "confidence": 0.9,
    }
    raw.update(overrides)
    return raw


def test_frozen_rule_constants() -> None:
    assert CONFIDENCE_THRESHOLD == 0.5
    assert frozenset({"smb", "mid"}) == ELIGIBLE_COMPANY_SIZES
    assert COMPETITOR_INDUSTRY == "competitor"
    cases = _cases()
    assert cases["confidence_threshold"] == CONFIDENCE_THRESHOLD
    assert sorted(cases["eligible_company_sizes"]) == sorted(ELIGIBLE_COMPANY_SIZES)
    assert cases["competitor_industry"] == COMPETITOR_INDUSTRY


@pytest.mark.parametrize("case", _cases()["qualified_cases"], ids=lambda c: c["name"])
def test_qualification_fixture_cases(case: dict[str, Any]) -> None:
    enrichment = None if case["raw"] is None else parse_enrichment(case["raw"])
    outcome = qualify(enrichment)
    assert outcome.qualified is case["expected_qualified"]
    assert [reason.value for reason in outcome.reasons] == case["expected_reasons"]


@pytest.mark.parametrize("case", _cases()["malformed_cases"], ids=lambda c: c["name"])
def test_malformed_fixture_cases(case: dict[str, Any]) -> None:
    result = validate_enrichment(case["raw"])
    assert not result.ok
    assert sorted(e.code for e in result.errors) == case["expected_codes"]

    with pytest.raises(EnrichmentValidationError) as raised:
        parse_enrichment(case["raw"])
    assert sorted(e.code for e in raised.value.errors) == case["expected_codes"]


def test_confidence_boundary_is_exact() -> None:
    just_below = parse_enrichment(_base_raw(confidence=0.499999))
    assert qualify(just_below).reasons == (QualificationReason.CONFIDENCE_BELOW_THRESHOLD,)
    at_threshold = parse_enrichment(_base_raw(confidence=0.5))
    assert qualify(at_threshold).qualified is True


def test_integer_confidence_is_accepted_bool_is_not() -> None:
    assert qualify(parse_enrichment(_base_raw(confidence=1))).qualified is True
    assert qualify(parse_enrichment(_base_raw(confidence=0))).reasons == (
        QualificationReason.CONFIDENCE_BELOW_THRESHOLD,
    )
    result = validate_enrichment(_base_raw(confidence=False))
    assert [e.code for e in result.errors] == ["invalid_type"]


def test_normalization_of_enrichment_fields() -> None:
    enrichment = parse_enrichment(
        _base_raw(
            domain="WWW.Acme.Example.",
            industry="  Finance   Services ",
            company_size=" SMb ",
        )
    )
    assert enrichment.domain == "acme.example"
    assert enrichment.industry == "finance services"
    assert enrichment.company_size == "smb"
    assert qualify(enrichment).qualified is True


def test_qualify_is_pure_and_repeatable() -> None:
    raw = _base_raw()
    snapshot = copy.deepcopy(raw)
    enrichment = parse_enrichment(raw)
    assert raw == snapshot  # parsing never mutates the caller's dict
    first = qualify(enrichment)
    assert qualify(enrichment) == first
    assert qualify(None) == qualify(None)
    assert parse_enrichment(raw) == enrichment


def test_enrichment_result_is_frozen() -> None:
    enrichment = parse_enrichment(_base_raw())
    with pytest.raises(ValidationError):
        enrichment.confidence = 0.1


def test_committed_enrichment_schema_matches_the_model() -> None:
    committed = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert committed == enrichment_json_schema()
    assert committed["additionalProperties"] is False
    assert set(committed["required"]) == {
        "domain",
        "industry",
        "company_size",
        "confidence",
    }
    assert EnrichmentResult.model_fields["confidence"].annotation is float
