"""Unit tests for Layer B economics (formula only, no I/O)."""

from __future__ import annotations

import pytest
from flowbench.config.models import EconomicsScenario, RetryModel
from flowbench.research.economics import (
    cost_per_verified_outcome,
    evaluate_scenario,
    expected_calls_per_event,
    queue_seconds,
)


def test_no_retry_means_one_call_per_event() -> None:
    assert expected_calls_per_event(1, 0.9) == pytest.approx(1.0)
    assert expected_calls_per_event(3, 0.0) == pytest.approx(1.0)


def test_retry_amplification_is_a_geometric_series() -> None:
    # 1 + 0.05 + 0.0025
    assert expected_calls_per_event(3, 0.05) == pytest.approx(1.0525)


def test_retry_rate_must_be_a_probability() -> None:
    with pytest.raises(ValueError, match="transient_failure_rate"):
        expected_calls_per_event(3, 1.0)
    with pytest.raises(ValueError, match="max_attempts"):
        expected_calls_per_event(0, 0.1)


def test_queueing_only_applies_past_the_published_limit() -> None:
    assert queue_seconds(10, 50) == 0.0
    assert queue_seconds(10, None) == 0.0
    assert queue_seconds(1052.5, 50) == pytest.approx(1203.0)
    assert queue_seconds(1052.5, 1000) == pytest.approx(3.15)


def test_zero_verified_outcomes_has_no_cost_claim() -> None:
    assert cost_per_verified_outcome(10.0, 0.0) is None
    assert cost_per_verified_outcome(10.0, 2.0) == pytest.approx(5.0)


def _scenario(**overrides: object) -> EconomicsScenario:
    base: dict[str, object] = {
        "id": "test",
        "label": "test",
        "events": 1000,
        "unit_price_id": "apollo-basic",
        "unit_price_usd_per_call": 0.0196,
        "retry": RetryModel(max_attempts=3, transient_failure_rate=0.05),
        "verified_outcome_rate": 0.95,
        "run_hours": 0.5,
        "infra_hourly_usd": 0.03571,
        "crm_seat_monthly_usd": 100.0,
        "rpm_limit": 200,
        "human_minutes": 0.0,
        "human_hourly_usd": 60.0,
        "recovery_minutes": 0.0,
    }
    return EconomicsScenario.model_validate({**base, **overrides})


def test_scenario_total_is_the_sum_of_the_declared_categories() -> None:
    result = evaluate_scenario(_scenario())
    assert result.billable_calls == pytest.approx(1052.5)
    assert result.api_cost == pytest.approx(20.629)
    assert result.total_cost == pytest.approx(
        result.api_cost
        + result.infra_cost
        + result.crm_seat_cost
        + result.human_cost
        + result.recovery_cost
    )
    assert result.cost_per_verified_outcome == pytest.approx(result.total_cost / 950)


def test_retry_cost_is_a_subset_not_an_addend() -> None:
    result = evaluate_scenario(_scenario())
    assert 0 < result.retry_cost < result.api_cost
    assert result.retry_cost == pytest.approx(result.retry_calls * 0.0196)
    assert result.total_cost < result.api_cost + result.retry_cost + result.infra_cost + 1.0


def test_cost_per_thousand_calls_is_a_unit_price_conversion() -> None:
    result = evaluate_scenario(_scenario())
    assert result.cost_per_1000_calls == pytest.approx(19.6)


def test_rate_limits_increase_wall_clock_and_infrastructure_cost() -> None:
    fast = evaluate_scenario(_scenario(run_hours=0.01, rpm_limit=1000))
    slow = evaluate_scenario(_scenario(run_hours=0.01, rpm_limit=50))
    assert slow.queue_seconds > fast.queue_seconds
    assert slow.effective_run_hours > fast.effective_run_hours
    assert slow.infra_cost > fast.infra_cost


def test_more_failures_cost_more() -> None:
    low = evaluate_scenario(
        _scenario(retry=RetryModel(max_attempts=3, transient_failure_rate=0.01))
    )
    high = evaluate_scenario(
        _scenario(retry=RetryModel(max_attempts=3, transient_failure_rate=0.20))
    )
    assert high.billable_calls > low.billable_calls
    assert high.total_cost > low.total_cost


def test_more_attempts_cost_more_once_failures_are_nonzero() -> None:
    two = evaluate_scenario(
        _scenario(retry=RetryModel(max_attempts=2, transient_failure_rate=0.05))
    )
    three = evaluate_scenario(
        _scenario(retry=RetryModel(max_attempts=3, transient_failure_rate=0.05))
    )
    assert three.total_cost > two.total_cost


def test_human_and_recovery_minutes_are_charged() -> None:
    with_human = evaluate_scenario(_scenario(human_minutes=30, recovery_minutes=15))
    without = evaluate_scenario(_scenario())
    assert with_human.human_cost == pytest.approx(30.0)
    assert with_human.recovery_cost == pytest.approx(15.0)
    assert with_human.total_cost == pytest.approx(without.total_cost + 45.0)


def test_researched_scenarios_stay_within_the_retry_cap() -> None:
    from flowbench.config import load_real_world

    for scenario in load_real_world().scenarios:
        result = evaluate_scenario(scenario)
        assert result.cost_per_verified_outcome is not None
        assert result.billable_calls >= scenario.events
