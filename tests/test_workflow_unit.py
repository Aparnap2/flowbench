"""Unit tests for the workflow record projection and processor guards (5.3).

The record shape is the implementation's independent production of the frozen
CRM row. These tests pin it against the independent oracle for enriched and
degraded inputs without importing the oracle in production code.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

import pytest
from flowbench.config import load_profile
from flowbench.contract import base_expected_outcome, parse_enrichment, parse_lead_event
from implementations.python.adapters import AdapterSettings
from implementations.python.ingestion import ClaimedReceipt, ProcessResult
from implementations.python.workflow import (
    AsyncRuntime,
    ExecutionRecord,
    WorkflowProcessor,
    attempt_window_start,
    build_crm_record,
)

RECORD_FIELDS = (
    "email",
    "first_name",
    "last_name",
    "company_name",
    "company_domain",
    "country",
    "job_title",
    "source",
    "industry",
    "company_size",
    "confidence",
    "enrichment_status",
    "qualification_status",
)

RAW_EVENT: Mapping[str, object] = {
    "event_id": "evt-501",
    "contract_version": "lead-crm/v1",
    "email": "Ada@Example.com",
    "first_name": "Ada",
    "last_name": "Lovelace",
    "company_name": "Analytical Engines",
    "company_domain": "www.analytical.example",
    "country": "GB",
    "job_title": "CTO",
    "source": "website",
    "received_at": "2026-12-07T10:00:00Z",
}

QUALIFIED_ENRICHMENT = {
    "domain": "analytical.example",
    "industry": "finance",
    "company_size": "mid",
    "confidence": 0.9,
}


class RecordingStore:
    def __init__(self) -> None:
        self.records: list[ExecutionRecord] = []

    def record(self, record: ExecutionRecord) -> None:
        self.records.append(record)


def _settings() -> AdapterSettings:
    return AdapterSettings.from_profile(load_profile("small"))


def _claim(payload: Mapping[str, object]) -> ClaimedReceipt:
    return ClaimedReceipt(
        run_id="run-workflow",
        event_id=str(payload.get("event_id", "evt-501")),
        implementation="python",
        correlation_id="run-workflow:evt-501",
        attempt=1,
        worker_id="worker-1",
        claimed_at=datetime(2026, 12, 7, 10, 0, tzinfo=UTC),
        lease_expires_at=datetime(2026, 12, 7, 10, 0, 30, tzinfo=UTC),
        payload=payload,
    )


def test_enriched_record_matches_the_independent_oracle() -> None:
    event = parse_lead_event(RAW_EVENT)
    enrichment = parse_enrichment(QUALIFIED_ENRICHMENT)
    expected = base_expected_outcome(event, enrichment).crm_record
    assert expected is not None

    record = build_crm_record(event, enrichment, "qualified")

    assert set(record) == set(RECORD_FIELDS)
    for field in RECORD_FIELDS:
        assert record[field] == getattr(expected, field), field
    assert record["enrichment_status"] == "enriched"
    assert record["qualification_status"] == "qualified"


def test_not_qualified_record_matches_the_oracle() -> None:
    event = parse_lead_event(RAW_EVENT)
    enrichment = parse_enrichment({**QUALIFIED_ENRICHMENT, "industry": "competitor"})
    expected = base_expected_outcome(event, enrichment).crm_record
    assert expected is not None

    record = build_crm_record(event, enrichment, "not_qualified")

    for field in RECORD_FIELDS:
        assert record[field] == getattr(expected, field), field
    assert record["qualification_status"] == "not_qualified"


def test_degraded_record_matches_the_oracle() -> None:
    event = parse_lead_event(RAW_EVENT)
    expected = base_expected_outcome(event, None).crm_record
    assert expected is not None

    record = build_crm_record(event, None, "needs_review")

    for field in RECORD_FIELDS:
        assert record[field] == getattr(expected, field), field
    assert record["enrichment_status"] == "unavailable"
    assert record["qualification_status"] == "needs_review"
    assert record["industry"] is None
    assert record["company_size"] is None
    assert record["confidence"] is None


def test_record_is_json_serializable() -> None:
    import json

    event = parse_lead_event(RAW_EVENT)
    record = build_crm_record(event, None, "needs_review")
    encoded = json.dumps(record, sort_keys=True)
    assert '"qualification_status": "needs_review"' in encoded


def test_invalid_stored_payload_fails_without_calling_adapters() -> None:
    store = RecordingStore()
    runtime = AsyncRuntime()
    processor = WorkflowProcessor(settings=_settings(), records=store, runtime=runtime)

    payload = {**RAW_EVENT, "email": "not-an-email"}
    result = processor(_claim(payload))

    assert result is ProcessResult.FAILED
    assert runtime.started is False
    assert len(store.records) == 1
    assert store.records[0].status == "failed"
    assert store.records[0].error_class == "invalid_stored_payload"
    assert store.records[0].attempt_number == 1


@pytest.mark.parametrize(
    ("claim_attempt", "expected"),
    [(1, 1), (2, 4), (3, 7)],
)
def test_attempt_window_continues_across_worker_generations(
    claim_attempt: int, expected: int
) -> None:
    assert attempt_window_start(claim_attempt, 3) == expected
