"""Unit tests for the pure CRM last-write-wins decision core (task 3.2)."""

from __future__ import annotations

from datetime import UTC, datetime

from simulator.crm.service import AcceptedRow, Decision, decide

T0 = datetime(2026, 12, 4, 5, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)


def _accepted(event_id: str = "evt-1", when: datetime = T0) -> AcceptedRow:
    return AcceptedRow(event_id=event_id, received_at=when, record={"v": 1})


def test_create_when_no_existing_row() -> None:
    assert decide(None, event_id="evt-1", received_at=T0, record={"v": 1}) is Decision.CREATE


def test_later_received_at_wins() -> None:
    result = decide(_accepted(), event_id="evt-2", received_at=T1, record={"v": 2})
    assert result is Decision.UPDATE


def test_earlier_received_at_is_stale_regardless_of_event_id() -> None:
    result = decide(_accepted(when=T1), event_id="evt-9", received_at=T0, record={"v": 2})
    assert result is Decision.STALE


def test_tie_break_greater_event_id_wins() -> None:
    result = decide(_accepted(event_id="evt-1"), event_id="evt-2", received_at=T0, record={"v": 2})
    assert result is Decision.UPDATE


def test_tie_break_smaller_event_id_is_stale() -> None:
    result = decide(_accepted(event_id="evt-2"), event_id="evt-1", received_at=T0, record={"v": 2})
    assert result is Decision.STALE


def test_exact_redelivery_is_duplicate() -> None:
    result = decide(_accepted(), event_id="evt-1", received_at=T0, record={"v": 1})
    assert result is Decision.DUPLICATE


def test_same_identity_different_payload_is_conflict() -> None:
    result = decide(_accepted(), event_id="evt-1", received_at=T0, record={"v": 2})
    assert result is Decision.CONFLICT
