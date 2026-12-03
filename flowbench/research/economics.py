"""Layer B economics: turn researched list prices into labelled estimates.

Nothing in this module is a measurement. It converts published unit prices and
documented rate limits into an illustrative cost per verified outcome, using the
formula documented in ``docs/research/real-world-pricing-and-limits.md``.

The controlled benchmark (Layer A) never imports this module.
"""

from __future__ import annotations

from dataclasses import dataclass

from flowbench.config.models import EconomicsScenario

HOURS_PER_MONTH = 730.0


@dataclass(frozen=True, slots=True)
class EconomicsResult:
    """One modelled scenario. All monetary values are USD estimates."""

    scenario_id: str
    label: str
    expected_calls_per_event: float
    billable_calls: float
    retry_calls: float
    api_cost: float
    retry_cost: float
    queue_seconds: float
    effective_run_hours: float
    infra_cost: float
    crm_seat_cost: float
    human_cost: float
    recovery_cost: float
    total_cost: float
    verified_outcomes: float
    cost_per_verified_outcome: float | None
    cost_per_1000_calls: float


def expected_calls_per_event(max_attempts: int, transient_failure_rate: float) -> float:
    """Expected billable calls for one event: 1 + f + f² + … + f^(n-1).

    A retried call is still billable, so failure inflates cost before it
    inflates anything else.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    if not 0.0 <= transient_failure_rate < 1.0:
        raise ValueError("transient_failure_rate must be in [0, 1)")
    return sum(transient_failure_rate**attempt for attempt in range(max_attempts))


def queue_seconds(billable_calls: float, requests_per_minute: int | None) -> float:
    """Extra wall-clock time spent waiting for a rate-limited API.

    Approximates a sustained run: the first minute's budget is free, everything
    after it queues. Returns 0 when no published limit is modelled.
    """
    if requests_per_minute is None or requests_per_minute <= 0:
        return 0.0
    if billable_calls <= requests_per_minute:
        return 0.0
    return (billable_calls - requests_per_minute) / requests_per_minute * 60.0


def cost_per_verified_outcome(total_cost: float, verified_outcomes: float) -> float | None:
    """Null-safe division: no verified outcome means no cost-per-outcome claim."""
    if verified_outcomes <= 0:
        return None
    return total_cost / verified_outcomes


def evaluate_scenario(scenario: EconomicsScenario) -> EconomicsResult:
    """Evaluate one researched scenario. Deterministic; no I/O."""
    calls_per_event = expected_calls_per_event(
        scenario.retry.max_attempts, scenario.retry.transient_failure_rate
    )
    billable_calls = scenario.events * calls_per_event
    retry_calls = max(0.0, billable_calls - scenario.events)

    api_cost = billable_calls * scenario.unit_price_usd_per_call
    retry_cost = retry_calls * scenario.unit_price_usd_per_call

    queued = queue_seconds(billable_calls, scenario.rpm_limit)
    effective_hours = max(scenario.run_hours, queued / 3600.0)
    infra_cost = effective_hours * scenario.infra_hourly_usd
    seat_cost = scenario.crm_seat_monthly_usd * (effective_hours / HOURS_PER_MONTH)
    human_cost = (scenario.human_minutes / 60.0) * scenario.human_hourly_usd
    recovery_cost = (scenario.recovery_minutes / 60.0) * scenario.human_hourly_usd

    total_cost = api_cost + infra_cost + seat_cost + human_cost + recovery_cost
    verified = scenario.events * scenario.verified_outcome_rate

    return EconomicsResult(
        scenario_id=scenario.id,
        label=scenario.label,
        expected_calls_per_event=calls_per_event,
        billable_calls=billable_calls,
        retry_calls=retry_calls,
        api_cost=api_cost,
        retry_cost=retry_cost,
        queue_seconds=queued,
        effective_run_hours=effective_hours,
        infra_cost=infra_cost,
        crm_seat_cost=seat_cost,
        human_cost=human_cost,
        recovery_cost=recovery_cost,
        total_cost=total_cost,
        verified_outcomes=verified,
        cost_per_verified_outcome=cost_per_verified_outcome(total_cost, verified),
        cost_per_1000_calls=scenario.unit_price_usd_per_call * 1000.0,
    )


def evaluate_all(scenarios: list[EconomicsScenario]) -> list[EconomicsResult]:
    """Evaluate every configured scenario, preserving configuration order."""
    return [evaluate_scenario(scenario) for scenario in scenarios]
