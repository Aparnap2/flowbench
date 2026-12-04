"""Observation model for queue-mode fault experiments.

These experiments are **mechanism probes** against the native n8n queue
deployment. They record what the stack actually does under an injected fault
in three dimensions (D55):

* execution outcome - what the workflow engine reports,
* business outcome  - what the authoritative side effect shows,
* operational outcome - recovery time, retries, intervention.

The business dimension is deliberately ``not_measured`` here. The CRM
simulator (task 3.2) and the independent verifier (task 4.1) do not exist yet,
and this package refuses to infer a business outcome from an execution status.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any

type Scalar = str | int | float | bool | None


class ExecutionOutcome(StrEnum):
    """Classification of what n8n reports for an execution."""

    SUCCESS = "success"
    FAILED = "failed"
    CRASHED = "crashed"
    CANCELED = "canceled"
    PENDING = "pending"
    UNRESOLVED = "unresolved"


class BusinessOutcome(StrEnum):
    """Classification of independently verified business state."""

    VERIFIED = "verified"
    NOT_MEASURED = "not_measured"


class SideEffectOutcome(StrEnum):
    """Classification of the probe's durable external write."""

    ABSENT = "absent"
    EXACTLY_ONCE = "exactly_once"
    DUPLICATED = "duplicated"
    NOT_MEASURED = "not_measured"


_TERMINAL_STATUSES = frozenset({"success", "error", "failed", "crashed", "canceled"})


def classify_execution(status: str | None, finished: bool | None) -> ExecutionOutcome:
    """Map an n8n execution row onto an outcome.

    Unknown or missing data is ``UNRESOLVED``, never ``SUCCESS``. A status of
    ``crashed`` stays ``CRASHED`` even if a later recovery amends it, because
    the recovery amendment is recorded separately by the caller.
    """

    if status is None or finished is None:
        return ExecutionOutcome.UNRESOLVED

    normalised = status.strip().lower()
    if normalised == "success":
        return ExecutionOutcome.SUCCESS if finished else ExecutionOutcome.PENDING
    if normalised == "crashed":
        return ExecutionOutcome.CRASHED
    if normalised == "canceled":
        return ExecutionOutcome.CANCELED
    if normalised in {"error", "failed"}:
        return ExecutionOutcome.FAILED
    if normalised in {"new", "running", "waiting"}:
        return ExecutionOutcome.PENDING
    return ExecutionOutcome.UNRESOLVED


def classify_side_effect(attempts: int | None) -> SideEffectOutcome:
    """Classify a probe's durable write count.

    ``None`` means the probe could not read the sink; it is not zero.
    """

    if attempts is None:
        return SideEffectOutcome.NOT_MEASURED
    if attempts <= 0:
        return SideEffectOutcome.ABSENT
    if attempts == 1:
        return SideEffectOutcome.EXACTLY_ONCE
    return SideEffectOutcome.DUPLICATED


def classify_group(statuses: Iterable[str | None]) -> ExecutionOutcome:
    """Classify a set of executions (the main-interruption burst).

    Severity order: crashed > failed > canceled > pending > success. A group is
    ``SUCCESS`` only if every member is. Empty input is ``UNRESOLVED``.
    """

    seen = [status.strip().lower() for status in statuses if status]
    if not seen:
        return ExecutionOutcome.UNRESOLVED
    if "crashed" in seen:
        return ExecutionOutcome.CRASHED
    if any(status in {"error", "failed"} for status in seen):
        return ExecutionOutcome.FAILED
    if "canceled" in seen:
        return ExecutionOutcome.CANCELED
    if any(status in {"new", "running", "waiting"} for status in seen):
        return ExecutionOutcome.PENDING
    if all(status == "success" for status in seen):
        return ExecutionOutcome.SUCCESS
    return ExecutionOutcome.UNRESOLVED


def is_terminal(status: str | None) -> bool:
    return status is not None and status.strip().lower() in _TERMINAL_STATUSES


@dataclass(frozen=True, slots=True)
class QueueSnapshot:
    """Bull queue lengths as read from Redis."""

    wait: int = 0
    active: int = 0
    failed: int = 0
    completed: int = 0
    delayed: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "wait": self.wait,
            "active": self.active,
            "failed": self.failed,
            "completed": self.completed,
            "delayed": self.delayed,
        }


@dataclass(frozen=True, slots=True)
class Observation:
    """One fault injection and everything the probe could observe about it."""

    scenario: str
    repetition: int
    event_id: str
    execution_id: int | None
    execution_status: str | None
    execution_outcome: ExecutionOutcome
    business_outcome: BusinessOutcome
    side_effect_attempts: int | None
    side_effect_outcome: SideEffectOutcome
    queue_during: QueueSnapshot
    queue_after: QueueSnapshot
    recovery_seconds: float | None = None
    retry_attempts: int | None = None
    intervention_required: bool = False
    metrics: dict[str, Scalar] = field(default_factory=dict)
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class FaultReport:
    """Result of running one scenario ``repetitions`` times."""

    scenario: str
    injected: str
    description: str
    started_at: str
    finished_at: str
    stack: dict[str, str]
    observations: tuple[Observation, ...]

    def duration_seconds(self) -> float:
        from datetime import datetime

        start = datetime.fromisoformat(self.started_at)
        end = datetime.fromisoformat(self.finished_at)
        return (end - start).total_seconds()

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["duration_seconds"] = round(self.duration_seconds(), 3)
        return payload


def summarise(observations: tuple[Observation, ...]) -> dict[str, dict[str, int]]:
    """Count outcomes so a reader cannot mistake one run for a trend."""

    execution: dict[str, int] = {}
    business: dict[str, int] = {}
    side_effect: dict[str, int] = {}
    for observation in observations:
        execution[str(observation.execution_outcome)] = (
            execution.get(str(observation.execution_outcome), 0) + 1
        )
        business[str(observation.business_outcome)] = (
            business.get(str(observation.business_outcome), 0) + 1
        )
        side_effect[str(observation.side_effect_outcome)] = (
            side_effect.get(str(observation.side_effect_outcome), 0) + 1
        )
    return {"execution": execution, "business": business, "side_effect": side_effect}
