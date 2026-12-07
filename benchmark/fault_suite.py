"""Fault-scenario matrix and Phase 3 exit-gate helpers (task 3.6).

The matrix spans **all twelve** frozen scenarios, not just the six Mockoon
environment variants. Each entry records how the scenario is injected and
what a conforming run's verifier report must look like. Selection itself is
implementation-blind: :func:`scenario_plan` takes no implementation argument,
so both implementations necessarily face identical planned conditions.

Everything here is deterministic and side-effect free; the integration
suite drives the lifecycle, simulator, and verifier.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from flowbench.config.loader import load_fault
from flowbench.config.models import FaultConfig
from flowbench.contract import ScenarioKind

from benchmark.fault_engine import (
    FaultDecision,
    load_scenario_registry,
    plan_attempt_faults,
)

__all__ = [
    "EXPECTATION_CASES",
    "INJECTION_ATTEMPT_WINDOW",
    "INJECTION_CONTROLLER_DELIVERY",
    "INJECTION_CRM_RULE",
    "INJECTION_LIFECYCLE",
    "INJECTION_NONE",
    "ReportExpectation",
    "ScenarioSpec",
    "condition_fingerprint",
    "planned_fault_ids",
    "scenario_matrix",
    "scenario_plan",
    "scenario_spec",
]

INJECTION_NONE = "none"
INJECTION_ATTEMPT_WINDOW = "attempt-window"
INJECTION_CRM_RULE = "crm-rule"
INJECTION_CONTROLLER_DELIVERY = "controller-delivery"
INJECTION_LIFECYCLE = "lifecycle"


@dataclass(frozen=True)
class ScenarioSpec:
    """One frozen scenario's injection mechanism and expected evidence."""

    name: str
    target: str
    mockoon_env: str
    injection: str
    expected_statuses: tuple[str, ...]
    expected_telemetry: tuple[str, ...] | None
    notes: str = ""
    acceptable: bool = True


#: Conforming outcome per scenario: a correct implementation, under these
#: conditions, produces this verifier classification.
_SPECS: tuple[ScenarioSpec, ...] = (
    ScenarioSpec(
        "none",
        "none",
        "none",
        INJECTION_NONE,
        ("verified",),
        ("complete",),
        "Baseline: every valid event enriches and writes one correct row.",
    ),
    ScenarioSpec(
        "temp-enrichment-outage",
        "enrichment",
        "temp-outage",
        INJECTION_ATTEMPT_WINDOW,
        ("verified",),
        ("complete",),
        "Attempts 1-2 -> 500, attempt 3 succeeds; recovery inside budget.",
    ),
    ScenarioSpec(
        "rate-limit",
        "enrichment",
        "rate-limit",
        INJECTION_ATTEMPT_WINDOW,
        ("verified",),
        ("complete",),
        "Attempt 1 -> 429 + Retry-After, attempt 2 succeeds.",
    ),
    ScenarioSpec(
        "enrichment-timeout",
        "enrichment",
        "timeout",
        INJECTION_ATTEMPT_WINDOW,
        ("verified",),
        ("complete",),
        "Attempt 1 delayed past the client deadline; retry succeeds.",
    ),
    ScenarioSpec(
        "malformed-enrichment",
        "enrichment",
        "malformed",
        INJECTION_ATTEMPT_WINDOW,
        ("verified",),
        ("complete",),
        "Invalid JSON for initial+one retry; attempt 3 conforms or retries exhaust.",
    ),
    ScenarioSpec(
        "persistent-enrichment-outage",
        "enrichment",
        "persistent-outage",
        INJECTION_ATTEMPT_WINDOW,
        ("verified",),
        ("complete",),
        "Every attempt -> 503; degraded needs_review row is the target.",
    ),
    ScenarioSpec(
        "crm-timeout",
        "crm",
        "none",
        INJECTION_CRM_RULE,
        ("verified",),
        ("complete",),
        "Attempt 1 delayed then 504 with no write; idempotent retry converges.",
    ),
    ScenarioSpec(
        "duplicate-delivery",
        "controller",
        "none",
        INJECTION_CONTROLLER_DELIVERY,
        ("verified",),
        ("complete",),
        "Every event delivered twice; converges to one row, one create audit entry.",
    ),
    ScenarioSpec(
        "worker-interruption",
        "implementation",
        "none",
        INJECTION_LIFECYCLE,
        ("verified",),
        ("complete",),
        "Worker restart + receipt redelivery; final state verified.",
    ),
    ScenarioSpec(
        "main-interruption",
        "implementation",
        "none",
        INJECTION_LIFECYCLE,
        ("verified",),
        ("complete",),
        "Main process restart; intake receipts survive, redelivery completes.",
    ),
    ScenarioSpec(
        "redis-interruption",
        "implementation",
        "none",
        INJECTION_LIFECYCLE,
        ("verified",),
        ("complete",),
        "Redis hold; queued events resume and converge.",
    ),
    ScenarioSpec(
        "crash-after-crm-write",
        "implementation",
        "none",
        INJECTION_LIFECYCLE,
        ("verified",),
        ("incomplete", "unavailable"),
        acceptable=False,
        notes="Write committed before the worker died; replay yields one row, telemetry gap.",
    ),
)


@dataclass(frozen=True)
class ReportExpectation:
    """One verifier classification case (conforming and failure modes)."""

    name: str
    scenario: str
    expected_statuses: tuple[str, ...]
    acceptable: bool
    expected_telemetry: tuple[str, ...] | None = None
    notes: str = ""


#: Non-conforming evidence states the verifier must still classify.
EXPECTATION_CASES: tuple[ReportExpectation, ...] = (
    ReportExpectation(
        "worker-interruption-open-receipt",
        "worker-interruption",
        ("unresolved",),
        False,
        ("complete",),
        "Interrupted before acknowledgement: open receipt stays unresolved.",
    ),
    ReportExpectation(
        "persistent-outage-no-evidence",
        "persistent-enrichment-outage",
        ("insufficient_evidence",),
        False,
        None,
        "No enrichment evidence at all cannot be guessed into a verdict.",
    ),
    ReportExpectation(
        "malformed-exhausted-degraded",
        "malformed-enrichment",
        ("verified",),
        True,
        ("complete",),
        "Two malformed attempts exhaust the budget; degraded row is correct.",
    ),
)


def scenario_matrix() -> tuple[ScenarioSpec, ...]:
    """Every frozen scenario, cross-checked against the config registry."""
    registry = load_scenario_registry()
    specs = {spec.name: spec for spec in _SPECS}
    expected = {kind.value for kind in ScenarioKind}
    if set(specs) != expected or set(registry) != expected:
        raise ValueError(
            "scenario matrix does not cover the frozen scenario set: "
            f"specs={sorted(set(specs) ^ expected)} registry="
            f"{sorted(set(registry) ^ expected)}"
        )
    for name, spec in specs.items():
        config = registry[name]
        if config.target != spec.target:
            raise ValueError(f"{name}: matrix target {spec.target!r} != config {config.target!r}")
        if config.mockoon_env != spec.mockoon_env:
            raise ValueError(
                f"{name}: matrix mockoon_env {spec.mockoon_env!r} != config {config.mockoon_env!r}"
            )
    return tuple(specs[kind.value] for kind in ScenarioKind)


def scenario_spec(name: str) -> ScenarioSpec:
    for spec in scenario_matrix():
        if spec.name == name:
            return spec
    raise KeyError(f"unknown scenario: {name!r}")


def scenario_config(name: str) -> FaultConfig:
    return load_fault(name)


def scenario_plan(
    scenario: str, seed: int, event_ids: Sequence[str], *, max_attempt: int = 3
) -> tuple[FaultDecision, ...]:
    """Implementation-blind plan for one scenario over a dataset."""
    return plan_attempt_faults(load_fault(scenario), seed, event_ids, max_attempt=max_attempt)


def planned_fault_ids(decisions: Sequence[FaultDecision]) -> tuple[str, ...]:
    return tuple(
        decision.fault_id
        for decision in decisions
        if decision.inject and decision.fault_id is not None
    )


def condition_fingerprint(
    decisions: Sequence[FaultDecision],
) -> tuple[tuple[str, int, bool, str | None, int | None, int | None, int | None], ...]:
    """Stable description of the conditions an implementation faces.

    Compared across implementations; any difference means the benchmark
    stopped being a fair comparison of the same external conditions.
    """
    return tuple(
        (
            decision.event_id,
            decision.attempt,
            decision.inject,
            decision.kind,
            decision.status_code,
            decision.delay_ms,
            decision.retry_after_seconds,
        )
        for decision in decisions
    )
