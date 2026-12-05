"""Reference expected-outcome evaluator — the independent oracle (task 1.3).

This module defines what *should* happen to a lead event, derived only from
the frozen event contract (1.1), the frozen qualification rule (1.2), the
fault scenario, and the enrichment attempts **observed by the controller**
(from simulator transaction logs, D37/D39). It never trusts anything an
implementation reports about itself: observed enrichment responses are an
input, but they come from the simulator record, not from the
implementation's claim.

Two layers (D23):

* :func:`base_expected_outcome` — the no-fault target for a validated event
  and its (single) enrichment result. Invalid events are rejected, never
  verified (D12).
* :func:`scenario_expected_outcome` — the scenario-aware expectation. It
  reduces the observed attempt history under a frozen retry budget:

  - any successful attempt → the enriched expectation for that result
    (temporary outages and rate limits recover inside the budget);
  - no success and malformed retries exhausted → degraded expectation
    (``unavailable`` + ``needs_review`` + ``escalated``);
  - no success in the persistent-outage scenario → degraded expectation;
  - no success and the transient budget exhausted → degraded expectation;
  - no success and no budget exhausted → the history is inconclusive and
    :class:`InsufficientEnrichmentAttemptsError` is raised explicitly.

  Unknown scenarios raise :class:`UnsupportedScenarioError`. There is no
  implicit fallback to success anywhere in this module.

Dataset-level convergence (repeat-lead winner selection and the
``superseded`` terminal state, D27) is deliberately not computed here; it is
determined across events by the workload/verifier layer (tasks 2.1/4.1).
Scenarios that target delivery, the CRM, or interruption (duplicate
delivery, CRM timeout, worker/main interruption, crash-after-CRM-write,
Redis interruption) do not change the enrichment expectation; their
convergence expectations are verified against CRM state and audit logs.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from flowbench.contract.enrichment import (
    EnrichmentResult,
    QualificationReason,
    qualify,
)
from flowbench.contract.models import (
    ContractError,
    LeadEvent,
    validate_lead_event,
)

__all__ = [
    "EnrichmentAttempt",
    "EnrichmentAttemptKind",
    "ExpectedCrmRecord",
    "ExpectedKind",
    "ExpectedOutcome",
    "ExpectedOutcomeReason",
    "InsufficientEnrichmentAttemptsError",
    "RetryBudget",
    "ScenarioKind",
    "UnsupportedScenarioError",
    "base_expected_outcome",
    "scenario_expected_outcome",
]

EnrichmentStatus = Literal["enriched", "unavailable"]
QualificationStatus = Literal["qualified", "not_qualified", "needs_review"]
# ``superseded`` is a dataset-level outcome (repeat-lead winner, D27) and is
# intentionally absent here; the verifier assigns it across events.
ExpectedTerminalState = Literal["verified", "rejected", "escalated"]


class ScenarioKind(StrEnum):
    """Fault scenarios, mirroring ``configs/faults/*.yaml`` names exactly."""

    NONE = "none"
    DUPLICATE_DELIVERY = "duplicate-delivery"
    WORKER_INTERRUPTION = "worker-interruption"
    MAIN_INTERRUPTION = "main-interruption"
    CRASH_AFTER_CRM_WRITE = "crash-after-crm-write"
    REDIS_INTERRUPTION = "redis-interruption"
    ENRICHMENT_TIMEOUT = "enrichment-timeout"
    MALFORMED_ENRICHMENT = "malformed-enrichment"
    PERSISTENT_ENRICHMENT_OUTAGE = "persistent-enrichment-outage"
    TEMP_ENRICHMENT_OUTAGE = "temp-enrichment-outage"
    RATE_LIMIT = "rate-limit"
    CRM_TIMEOUT = "crm-timeout"


class EnrichmentAttemptKind(StrEnum):
    """Observed outcome of one enrichment attempt (from simulator logs)."""

    SUCCESS = "success"
    TRANSIENT_FAILURE = "transient_failure"
    MALFORMED = "malformed"


class ExpectedKind(StrEnum):
    """Top-level expected-outcome classification."""

    ENRICHED = "enriched"
    DEGRADED = "degraded"
    REJECTED = "rejected"


class ExpectedOutcomeReason(StrEnum):
    """Why the expected outcome is not the plain enriched one."""

    INVALID_EVENT = "invalid_event"
    ENRICHMENT_UNAVAILABLE = "enrichment_unavailable"
    PERSISTENT_ENRICHMENT_OUTAGE = "persistent_enrichment_outage"
    MALFORMED_ENRICHMENT_EXHAUSTED = "malformed_enrichment_exhausted"
    ENRICHMENT_RETRIES_EXHAUSTED = "enrichment_retries_exhausted"


class UnsupportedScenarioError(ValueError):
    """Raised when a scenario name is not in the frozen scenario set."""

    def __init__(self, scenario: str) -> None:
        self.scenario: str = scenario
        known = ", ".join(sorted(s.value for s in ScenarioKind))
        super().__init__(f"unsupported scenario {scenario!r}; known: {known}")


class InsufficientEnrichmentAttemptsError(ValueError):
    """Raised when observed attempts neither succeed nor exhaust any budget."""

    def __init__(self, scenario: ScenarioKind, attempts: int) -> None:
        self.scenario: ScenarioKind = scenario
        self.attempts: int = attempts
        super().__init__(
            f"inconclusive enrichment history for scenario {scenario.value!r}: "
            f"{attempts} attempt(s), no success, no retry budget exhausted"
        )


@dataclass(frozen=True)
class RetryBudget:
    """Frozen retry budgets mirrored from the profile configs (0.2)."""

    max_attempts: int = 3
    malformed_max_retries: int = 1

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.malformed_max_retries < 0:
            raise ValueError("malformed_max_retries must be >= 0")


@dataclass(frozen=True)
class EnrichmentAttempt:
    """One observed enrichment attempt. Success must carry a result."""

    kind: EnrichmentAttemptKind
    enrichment: EnrichmentResult | None = None

    def __post_init__(self) -> None:
        if self.kind is EnrichmentAttemptKind.SUCCESS and self.enrichment is None:
            raise ValueError("a successful attempt must carry an EnrichmentResult")
        if self.kind is not EnrichmentAttemptKind.SUCCESS and self.enrichment is not None:
            raise ValueError("only a successful attempt may carry an EnrichmentResult")

    @classmethod
    def success(cls, enrichment: EnrichmentResult) -> EnrichmentAttempt:
        return cls(kind=EnrichmentAttemptKind.SUCCESS, enrichment=enrichment)

    @classmethod
    def transient_failure(cls) -> EnrichmentAttempt:
        return cls(kind=EnrichmentAttemptKind.TRANSIENT_FAILURE)

    @classmethod
    def malformed(cls) -> EnrichmentAttempt:
        return cls(kind=EnrichmentAttemptKind.MALFORMED)


@dataclass(frozen=True)
class ExpectedCrmRecord:
    """The CRM row the reference evaluator expects to exist after the run."""

    business_key: str
    email: str
    first_name: str
    last_name: str
    company_name: str
    company_domain: str
    country: str
    job_title: str | None
    source: str | None
    received_at: datetime
    industry: str | None
    company_size: str | None
    confidence: float | None
    enrichment_status: EnrichmentStatus
    qualification_status: QualificationStatus

    def to_dict(self) -> dict[str, object]:
        return {
            "business_key": self.business_key,
            "email": self.email,
            "first_name": self.first_name,
            "last_name": self.last_name,
            "company_name": self.company_name,
            "company_domain": self.company_domain,
            "country": self.country,
            "job_title": self.job_title,
            "source": self.source,
            "received_at": self.received_at.isoformat().replace("+00:00", "Z"),
            "industry": self.industry,
            "company_size": self.company_size,
            "confidence": self.confidence,
            "enrichment_status": self.enrichment_status,
            "qualification_status": self.qualification_status,
        }


@dataclass(frozen=True)
class ExpectedOutcome:
    """Independent expected outcome for one event under one scenario."""

    kind: ExpectedKind
    terminal_state: ExpectedTerminalState
    event_id: str | None
    business_key: str | None
    enrichment_status: EnrichmentStatus | None
    qualification_status: QualificationStatus | None
    qualification_reasons: tuple[QualificationReason, ...]
    reasons: tuple[ExpectedOutcomeReason, ...]
    crm_record: ExpectedCrmRecord | None
    validation_errors: tuple[ContractError, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "terminal_state": self.terminal_state,
            "event_id": self.event_id,
            "business_key": self.business_key,
            "enrichment_status": self.enrichment_status,
            "qualification_status": self.qualification_status,
            "qualification_reasons": [r.value for r in self.qualification_reasons],
            "reasons": [r.value for r in self.reasons],
            "crm_record": self.crm_record.to_dict() if self.crm_record else None,
            "validation_errors": [e.to_dict() for e in self.validation_errors],
        }


def _crm_record(
    event: LeadEvent,
    enrichment: EnrichmentResult | None,
    qualification_status: QualificationStatus,
) -> ExpectedCrmRecord:
    return ExpectedCrmRecord(
        business_key=event.business_key,
        email=event.email,
        first_name=event.first_name,
        last_name=event.last_name,
        company_name=event.company_name,
        company_domain=event.company_domain,
        country=event.country,
        job_title=event.job_title,
        source=event.source,
        received_at=event.received_at,
        industry=enrichment.industry if enrichment else None,
        company_size=enrichment.company_size if enrichment else None,
        confidence=enrichment.confidence if enrichment else None,
        enrichment_status="enriched" if enrichment else "unavailable",
        qualification_status=qualification_status,
    )


def _enriched_outcome(event: LeadEvent, enrichment: EnrichmentResult) -> ExpectedOutcome:
    qualification = qualify(enrichment)
    return ExpectedOutcome(
        kind=ExpectedKind.ENRICHED,
        terminal_state="verified",
        event_id=event.event_id,
        business_key=event.business_key,
        enrichment_status="enriched",
        qualification_status="qualified" if qualification.qualified else "not_qualified",
        qualification_reasons=qualification.reasons,
        reasons=(),
        crm_record=_crm_record(
            event,
            enrichment,
            "qualified" if qualification.qualified else "not_qualified",
        ),
        validation_errors=(),
    )


def _degraded_outcome(event: LeadEvent, reason: ExpectedOutcomeReason) -> ExpectedOutcome:
    return ExpectedOutcome(
        kind=ExpectedKind.DEGRADED,
        terminal_state="escalated",
        event_id=event.event_id,
        business_key=event.business_key,
        enrichment_status="unavailable",
        qualification_status="needs_review",
        qualification_reasons=(),
        reasons=(reason,),
        crm_record=_crm_record(event, None, "needs_review"),
        validation_errors=(),
    )


def _rejected_outcome(
    raw: Mapping[str, object], errors: tuple[ContractError, ...]
) -> ExpectedOutcome:
    raw_event_id = raw.get("event_id")
    event_id = (
        raw_event_id.strip() if isinstance(raw_event_id, str) and raw_event_id.strip() else None
    )
    return ExpectedOutcome(
        kind=ExpectedKind.REJECTED,
        terminal_state="rejected",
        event_id=event_id,
        business_key=None,
        enrichment_status=None,
        qualification_status=None,
        qualification_reasons=(),
        reasons=(ExpectedOutcomeReason.INVALID_EVENT,),
        crm_record=None,
        validation_errors=errors,
    )


def base_expected_outcome(event: LeadEvent, enrichment: EnrichmentResult | None) -> ExpectedOutcome:
    """No-fault expected outcome for a validated event (D23 base layer).

    ``enrichment=None`` means enrichment is unavailable after retries: the
    degraded expectation (``unavailable`` + ``needs_review`` +
    ``escalated``). Invalid raw events never reach this function; see
    :func:`scenario_expected_outcome`, which accepts raw mappings.
    """
    if enrichment is None:
        return _degraded_outcome(event, ExpectedOutcomeReason.ENRICHMENT_UNAVAILABLE)
    return _enriched_outcome(event, enrichment)


def _coerce_scenario(scenario: ScenarioKind | str) -> ScenarioKind:
    if isinstance(scenario, ScenarioKind):
        return scenario
    try:
        return ScenarioKind(scenario)
    except ValueError as exc:
        raise UnsupportedScenarioError(str(scenario)) from exc


def scenario_expected_outcome(
    event: LeadEvent | Mapping[str, object],
    attempts: Sequence[EnrichmentAttempt],
    scenario: ScenarioKind | str,
    retry_budget: RetryBudget = RetryBudget(),
) -> ExpectedOutcome:
    """Scenario-aware expected outcome from observed enrichment attempts.

    The scenario is validated first (unknown scenarios always fail
    explicitly). A mapping event is parsed against the frozen contract;
    invalid events are expected to be rejected with no CRM row, in every
    scenario. Valid events follow the attempt-history reduction described
    in the module docstring.
    """
    kind = _coerce_scenario(scenario)

    parsed: LeadEvent
    if isinstance(event, LeadEvent):
        parsed = event
    else:
        result = validate_lead_event(event)
        if result.event is None:
            return _rejected_outcome(event, result.errors)
        parsed = result.event

    history = tuple(attempts)
    for attempt in history:
        if attempt.kind is EnrichmentAttemptKind.SUCCESS:
            assert attempt.enrichment is not None  # enforced by EnrichmentAttempt
            return _enriched_outcome(parsed, attempt.enrichment)

    malformed_count = sum(1 for a in history if a.kind is EnrichmentAttemptKind.MALFORMED)
    if malformed_count >= retry_budget.malformed_max_retries + 1:
        return _degraded_outcome(parsed, ExpectedOutcomeReason.MALFORMED_ENRICHMENT_EXHAUSTED)

    if kind is ScenarioKind.PERSISTENT_ENRICHMENT_OUTAGE and history:
        return _degraded_outcome(parsed, ExpectedOutcomeReason.PERSISTENT_ENRICHMENT_OUTAGE)

    if len(history) >= retry_budget.max_attempts:
        return _degraded_outcome(parsed, ExpectedOutcomeReason.ENRICHMENT_RETRIES_EXHAUSTED)

    raise InsufficientEnrichmentAttemptsError(kind, len(history))
