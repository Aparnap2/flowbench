"""Unit tests for the frozen lead event contract ``lead-crm/v1`` (task 1.1)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from flowbench.contract import (
    CONTRACT_VERSION,
    COUNTRY_CODES,
    ContractValidationError,
    DuplicateMode,
    LeadEvent,
    business_key_from_email,
    canonical_dict,
    canonical_json,
    classify_duplicate_modes,
    lead_event_json_schema,
    parse_lead_event,
    payload_hash,
    validate_lead_event,
)
from pydantic import ValidationError

REPO_ROOT = Path(__file__).resolve().parents[1]
CASES_PATH = REPO_ROOT / "tests" / "fixtures" / "contract" / "cases.json"
SCHEMA_PATH = REPO_ROOT / "flowbench" / "contract" / "lead_event.schema.json"


def _cases() -> dict[str, Any]:
    data = json.loads(CASES_PATH.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _base_raw(**overrides: object) -> dict[str, object]:
    raw: dict[str, object] = {
        "event_id": "evt-1001",
        "contract_version": CONTRACT_VERSION,
        "email": "ada@analytical.example",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "company_name": "Analytical Engines Ltd",
        "company_domain": "analytical.example",
        "country": "GB",
        "received_at": "2026-12-04T05:00:00Z",
    }
    raw.update(overrides)
    return raw


def test_fixture_cases_have_the_frozen_contract_version() -> None:
    assert _cases()["contract_version"] == CONTRACT_VERSION == "lead-crm/v1"


@pytest.mark.parametrize("case", _cases()["valid_cases"], ids=lambda c: c["name"])
def test_valid_fixture_cases_parse(case: dict[str, Any]) -> None:
    event = parse_lead_event(case["raw"])
    if case.get("payload_hash") is not None:
        assert payload_hash(event) == case["payload_hash"]


def test_flagship_messy_input_normalizes_exactly() -> None:
    raw = _cases()["valid_cases"][0]["raw"]
    event = parse_lead_event(raw)
    assert event.event_id == "evt-0001"
    assert event.email == "jane.doe@example.com"
    assert event.first_name == "Jane"
    assert event.last_name == "Do\u00e9"
    assert event.company_name == "Acme Widgets Ltd"
    assert event.company_domain == "acme-widgets.com"
    assert event.country == "DE"
    assert event.job_title == "Head of Sales"
    assert event.source == "website"
    assert event.received_at == datetime(2026, 12, 4, 5, tzinfo=UTC)
    assert event.business_key == "jane.doe@example.com"
    assert canonical_dict(event)["received_at"] == "2026-12-04T05:00:00Z"


@pytest.mark.parametrize("case", _cases()["invalid_cases"], ids=lambda c: c["name"])
def test_invalid_fixture_cases_report_the_exact_codes(
    case: dict[str, Any],
) -> None:
    result = validate_lead_event(case["raw"])
    assert not result.ok
    assert result.event is None
    assert sorted(e.code for e in result.errors) == case["expected_codes"]
    assert all(e.message for e in result.errors)

    with pytest.raises(ContractValidationError) as raised:
        parse_lead_event(case["raw"])
    assert sorted(e.code for e in raised.value.errors) == case["expected_codes"]


@pytest.mark.parametrize("sequence", _cases()["duplicate_sequences"], ids=lambda s: s["name"])
def test_duplicate_fixture_sequences(sequence: dict[str, Any]) -> None:
    events = [parse_lead_event(raw) for raw in sequence["raws"]]
    modes = classify_duplicate_modes(events)
    assert [mode.value for mode in modes] == sequence["expected_modes"]


def test_normalization_is_deterministic_across_key_order_and_formatting() -> None:
    raw = _base_raw(email=" ADA@Analytical.Example ", country=" gb ")
    shuffled = dict(reversed(list(raw.items())))
    first = parse_lead_event(raw)
    assert parse_lead_event(raw) == first
    assert parse_lead_event(shuffled) == first
    assert payload_hash(parse_lead_event(shuffled)) == payload_hash(first)


def test_equivalent_timestamps_with_different_offsets_hash_identically() -> None:
    zulu = parse_lead_event(_base_raw(received_at="2026-12-04T05:00:00Z"))
    offset = parse_lead_event(_base_raw(received_at="2026-12-04T07:00:00+02:00"))
    assert zulu == offset
    assert canonical_json(zulu) == canonical_json(offset)


def test_fractional_seconds_are_trimmed_in_canonical_form() -> None:
    event = parse_lead_event(_base_raw(received_at="2026-12-04T05:00:00.500000Z"))
    assert canonical_dict(event)["received_at"] == "2026-12-04T05:00:00.5Z"
    whole = parse_lead_event(_base_raw(received_at="2026-12-04T05:00:00.000000Z"))
    assert canonical_dict(whole)["received_at"] == "2026-12-04T05:00:00Z"


def test_canonical_json_is_sorted_compact_and_keeps_unicode() -> None:
    event = parse_lead_event(_base_raw(company_name="北京贸易有限公司"))
    text = canonical_json(event)
    assert "北京贸易有限公司" in text
    assert "\\u5317" not in text
    keys = list(json.loads(text).keys())
    assert keys == sorted(keys)
    assert ": " not in text


def test_absent_optionals_serialize_as_explicit_null() -> None:
    event = parse_lead_event(_base_raw())
    data = canonical_dict(event)
    assert data["job_title"] is None
    assert data["source"] is None


def test_blank_optionals_normalize_to_none() -> None:
    event = parse_lead_event(_base_raw(job_title="   ", source="  "))
    assert event.job_title is None
    assert event.source is None


def test_event_is_frozen() -> None:
    event = parse_lead_event(_base_raw())
    with pytest.raises(ValidationError):
        event.email = "other@analytical.example"


def test_unicode_names_are_nfc_normalized() -> None:
    combining = "Jose\u0301"  # e + combining acute
    event = parse_lead_event(_base_raw(first_name=combining))
    assert event.first_name == "Jos\u00e9"
    assert len(event.first_name) == 4


def test_email_domain_www_prefix_is_not_stripped() -> None:
    assert business_key_from_email("User@WWW.Example.COM") == "user@www.example.com"


def test_company_domain_www_and_trailing_dot_are_stripped() -> None:
    event = parse_lead_event(_base_raw(company_domain="www.Analytical.Example."))
    assert event.company_domain == "analytical.example"


def test_email_length_boundaries() -> None:
    local64 = "a" * 64
    domain189 = "b" * 63 + "." + "c" * 63 + "." + "d" * 57 + ".com"
    email254 = f"{local64}@{domain189}"
    assert len(email254) == 254
    assert parse_lead_event(_base_raw(email=email254)).email == email254

    result = validate_lead_event(_base_raw(email=email254 + "e"))
    assert [e.code for e in result.errors] == ["field_too_long"]

    result = validate_lead_event(_base_raw(email="a" * 65 + "@example.com"))
    assert [e.code for e in result.errors] == ["invalid_email"]


def test_domain_label_length_boundaries() -> None:
    ok = parse_lead_event(_base_raw(company_domain="a" * 63 + ".com"))
    assert ok.company_domain == "a" * 63 + ".com"
    result = validate_lead_event(_base_raw(company_domain="a" * 64 + ".com"))
    assert [e.code for e in result.errors] == ["invalid_domain"]


def test_event_id_and_name_length_boundaries() -> None:
    assert parse_lead_event(_base_raw(event_id="e" * 128)).event_id == "e" * 128
    result = validate_lead_event(_base_raw(event_id="e" * 129))
    assert [e.code for e in result.errors] == ["field_too_long"]

    assert parse_lead_event(_base_raw(first_name="A" * 100)).first_name == "A" * 100
    result = validate_lead_event(_base_raw(first_name="A" * 101))
    assert [e.code for e in result.errors] == ["field_too_long"]


def test_country_code_set_is_the_frozen_iso_list() -> None:
    assert len(COUNTRY_CODES) == 249
    for code in ("US", "GB", "DE", "IN", "BV", "HM", "UM"):
        assert code in COUNTRY_CODES
    for code in ("UK", "EU", "XX", "ZZ"):
        assert code not in COUNTRY_CODES


def test_received_at_requires_a_timezone() -> None:
    naive_dt = datetime(2026, 12, 4, 5, 0, 0)
    result = validate_lead_event(_base_raw(received_at=naive_dt))
    assert [e.code for e in result.errors] == ["invalid_timestamp"]

    aware = datetime(2026, 12, 4, 7, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    event = parse_lead_event(_base_raw(received_at=aware))
    assert event.received_at == datetime(2026, 12, 4, 5, tzinfo=UTC)


def test_contract_version_defaults_and_mismatch_is_rejected() -> None:
    raw = _base_raw()
    del raw["contract_version"]
    assert parse_lead_event(raw).contract_version == CONTRACT_VERSION

    result = validate_lead_event(_base_raw(contract_version="lead-crm/v2"))
    assert [e.code for e in result.errors] == ["unsupported_contract_version"]


def test_duplicate_delivery_of_a_repeat_lead_is_classified_by_event_id() -> None:
    first = parse_lead_event(_base_raw(event_id="evt-1"))
    repeat = parse_lead_event(_base_raw(event_id="evt-2", received_at="2026-12-04T06:00:00Z"))
    repeat_again = parse_lead_event(_base_raw(event_id="evt-2", received_at="2026-12-04T06:00:00Z"))
    assert classify_duplicate_modes([first, repeat, repeat_again]) == (
        DuplicateMode.NONE,
        DuplicateMode.REPEAT_LEAD,
        DuplicateMode.DUPLICATE_DELIVERY,
    )


def test_validation_errors_are_repeatable() -> None:
    raw = _base_raw(email="bad", country="ZZ")
    first = validate_lead_event(raw)
    second = validate_lead_event(raw)
    assert first.errors == second.errors
    assert first.event is None and second.event is None


def test_committed_json_schema_matches_the_model() -> None:
    committed = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert committed == lead_event_json_schema()
    assert committed["additionalProperties"] is False
    assert set(committed["required"]) == {
        "event_id",
        "email",
        "first_name",
        "last_name",
        "company_name",
        "company_domain",
        "country",
        "received_at",
    }
    assert LeadEvent.model_fields["contract_version"].default == CONTRACT_VERSION
