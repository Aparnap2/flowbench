"""Unit tests for the fault-scenario matrix and lifecycle reconciliation (3.6)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
from benchmark.fault_engine import (
    FaultLifecycleRow,
    FaultStateUnavailableError,
    clear_all_crm_faults,
    crm_fault_expiry,
    reconcile_crm_faults,
    require_clean_crm_faults,
    validate_lifecycle,
)
from benchmark.fault_suite import (
    EXPECTATION_CASES,
    INJECTION_ATTEMPT_WINDOW,
    condition_fingerprint,
    planned_fault_ids,
    scenario_matrix,
    scenario_plan,
    scenario_spec,
)

NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)


def _row(
    fault_id: str,
    *,
    observed: bool = True,
    cleared: bool = True,
    duration: float | None = None,
) -> FaultLifecycleRow:
    return FaultLifecycleRow(
        fault_id=fault_id,
        fault_type="temp-enrichment-outage",
        target_service="enrichment",
        injection_time=NOW,
        expected_behavior="recover",
        parameters={},
        observed_behavior={"attempts": 1} if observed else {},
        duration_seconds=(duration if duration is not None else (5.0 if cleared else None)),
        created_at=NOW,
    )


class FakeCrm:
    """Mutable fault-rule store behind an httpx MockTransport."""

    def __init__(self, rules: list[dict[str, object]] | None = None) -> None:
        self.rules = {str(rule["fault_id"]): dict(rule) for rule in rules or []}
        self.deleted: list[str] = []
        self.fail = False
        self.fail_delete = False
        self.transport = httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        if self.fail:
            raise httpx.ConnectError("unreachable", request=request)
        if request.url.path == "/admin/faults" and request.method == "GET":
            return httpx.Response(200, json={"faults": list(self.rules.values())})
        if request.url.path == "/admin/faults" and request.method == "DELETE":
            cleared = len(self.rules)
            self.rules = {}
            return httpx.Response(200, json={"cleared": cleared})
        if request.url.path.startswith("/admin/faults/") and request.method == "DELETE":
            if self.fail_delete:
                return httpx.Response(500, json={"error": "delete_failed"})
            fault_id = request.url.path.rsplit("/", 1)[-1]
            if self.rules.pop(fault_id, None) is None:
                return httpx.Response(404, json={"error": "fault_not_found"})
            self.deleted.append(fault_id)
            return httpx.Response(204)
        return httpx.Response(404, json={"error": "not_found"})


def _rule(fault_id: str, *, expired: bool = False) -> dict[str, object]:
    return {
        "fault_id": fault_id,
        "scenario": "crm-timeout",
        "expired": expired,
        "expires_at": None,
    }


def test_matrix_covers_every_frozen_scenario_and_config() -> None:
    matrix = scenario_matrix()
    assert len(matrix) == 12
    assert len({spec.name for spec in matrix}) == 12
    for spec in matrix:
        assert spec.expected_statuses
        assert scenario_spec(spec.name) is spec


def test_attempt_window_conditions_are_event_independent() -> None:
    spec = scenario_spec("temp-enrichment-outage")
    assert spec.injection == INJECTION_ATTEMPT_WINDOW
    first = scenario_plan(spec.name, 7, ["evt-a"])[:3]
    second = scenario_plan(spec.name, 7, ["evt-b"])[:3]
    assert [d.inject for d in first] == [d.inject for d in second] == [True, True, False]


def test_plan_is_implementation_blind_and_identical() -> None:
    # scenario_plan has no implementation parameter: two runs with the same
    # inputs are the same external conditions by construction.
    python_like = scenario_plan("rate-limit", 42, ["evt-1", "evt-2"])
    n8n_like = scenario_plan("rate-limit", 42, ["evt-1", "evt-2"])
    assert condition_fingerprint(python_like) == condition_fingerprint(n8n_like)
    assert planned_fault_ids(python_like) == planned_fault_ids(n8n_like)
    assert len(planned_fault_ids(python_like)) == 2  # attempt 1 only


def test_fault_ids_are_seed_stamped() -> None:
    a = planned_fault_ids(scenario_plan("temp-enrichment-outage", 1, ["evt-1"]))
    b = planned_fault_ids(scenario_plan("temp-enrichment-outage", 2, ["evt-1"]))
    assert a != b
    assert len(set(a)) == len(a)


def test_lifecycle_complete_and_gap_detection() -> None:
    planned = ("fault-a", "fault-b")
    complete = validate_lifecycle(planned, [_row("fault-a"), _row("fault-b")])
    assert complete.complete
    assert complete.gaps() == ()

    missing_activation = validate_lifecycle(planned, [_row("fault-a")])
    assert missing_activation.missing_activation == ("fault-b",)

    missing_observation = validate_lifecycle(
        ("fault-a",), [_row("fault-a", observed=False, cleared=False)]
    )
    assert missing_observation.missing_observation == ("fault-a",)
    assert missing_observation.missing_clearance == ("fault-a",)

    missing_clearance = validate_lifecycle(("fault-a",), [_row("fault-a", cleared=False)])
    assert missing_clearance.missing_clearance == ("fault-a",)
    assert not missing_clearance.complete

    unplanned = validate_lifecycle(("fault-a",), [_row("fault-a"), _row("fault-x")])
    assert unplanned.unplanned == ("fault-x",)


def test_lifecycle_contradictions_are_not_hidden_by_idempotency() -> None:
    contradictory = validate_lifecycle(
        ("fault-a",), [_row("fault-a", observed=False, cleared=True)]
    )
    assert "fault-a: cleared_without_observation" in contradictory.contradictions
    assert not contradictory.complete

    negative = validate_lifecycle(("fault-a",), [_row("fault-a", duration=-1.0)])
    assert "fault-a: negative_duration" in negative.contradictions


def test_reconcile_clears_stale_and_expired_rules() -> None:
    crm = FakeCrm([_rule("expected-1"), _rule("stale-1"), _rule("old-1", expired=True)])
    result = reconcile_crm_faults(
        "http://crm.test",
        "token",
        expected={"expected-1"},
        transport=crm.transport,
    )
    assert result.stale == ("stale-1",)
    assert result.expired == ("old-1",)
    assert result.missing == ()
    assert set(result.cleared) == {"stale-1", "old-1"}
    assert result.active == ("expected-1",)
    assert result.clean


def test_reconcile_reports_missing_expected_rule() -> None:
    crm = FakeCrm([])
    result = reconcile_crm_faults(
        "http://crm.test", "token", expected={"expected-1"}, transport=crm.transport
    )
    assert result.missing == ("expected-1",)
    assert not result.clean


def test_reconcile_fails_closed_when_state_unavailable() -> None:
    crm = FakeCrm()
    crm.fail = True
    with pytest.raises(FaultStateUnavailableError):
        reconcile_crm_faults("http://crm.test", "token", transport=crm.transport)


def test_reconcile_fails_closed_when_cleanup_fails() -> None:
    crm = FakeCrm([_rule("stale")])
    crm.fail_delete = True
    with pytest.raises(FaultStateUnavailableError):
        reconcile_crm_faults("http://crm.test", "token", transport=crm.transport)


def test_require_clean_rejects_leftover_active_rule() -> None:
    crm = FakeCrm([_rule("leftover")])
    cleaned = require_clean_crm_faults("http://crm.test", "token", transport=crm.transport)
    assert cleaned.cleared == ("leftover",)
    assert cleaned.active == ()


def test_clear_all_crm_faults_reports_count() -> None:
    crm = FakeCrm([_rule("a"), _rule("b")])
    assert clear_all_crm_faults("http://crm.test", "token", transport=crm.transport) == 2
    assert crm.rules == {}


def test_crm_fault_expiry_adds_hold_and_margin() -> None:
    deadline = crm_fault_expiry(hold_seconds=20, now=NOW, margin_seconds=30)
    assert deadline == NOW + timedelta(seconds=50)


def test_expectation_cases_reference_known_scenarios() -> None:
    known = {spec.name for spec in scenario_matrix()}
    for case in EXPECTATION_CASES:
        assert case.scenario in known
        assert case.expected_statuses
