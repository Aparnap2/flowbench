"""Research-backed economic modelling (Layer B)."""

from __future__ import annotations

from flowbench.research.economics import (
    HOURS_PER_MONTH,
    EconomicsResult,
    cost_per_verified_outcome,
    evaluate_all,
    evaluate_scenario,
    expected_calls_per_event,
    queue_seconds,
)

__all__ = [
    "HOURS_PER_MONTH",
    "EconomicsResult",
    "cost_per_verified_outcome",
    "evaluate_all",
    "evaluate_scenario",
    "expected_calls_per_event",
    "queue_seconds",
]
