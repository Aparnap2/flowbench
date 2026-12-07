"""Pure last-write-wins decision core for the CRM simulator (task 3.2).

The winner is decided by the frozen business timestamps — ``received_at``
then ``event_id`` (lexicographic) — never by HTTP arrival order (D27).
The HTTP layer applies the decision transactionally; this module is
side-effect free and unit-testable without a database.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


@dataclass(frozen=True)
class AcceptedRow:
    """The currently accepted record for one (run_id, business_key)."""

    event_id: str
    received_at: datetime
    record: dict[str, Any]


class Decision(StrEnum):
    """Outcome of one upsert attempt against the accepted row."""

    CREATE = "create"
    UPDATE = "update"
    DUPLICATE = "duplicate"
    STALE = "stale_write"
    CONFLICT = "conflicting_duplicate"


def decide(
    existing: AcceptedRow | None,
    *,
    event_id: str,
    received_at: datetime,
    record: Mapping[str, Any],
) -> Decision:
    """Decide one upsert. Tie-break: greater ``event_id`` wins (D27)."""
    if existing is None:
        return Decision.CREATE
    incoming_key = (received_at, event_id)
    accepted_key = (existing.received_at, existing.event_id)
    if incoming_key == accepted_key:
        # Same delivery identity: identical payload is an idempotent
        # duplicate; different payload is a conflicting duplicate (1.1).
        return Decision.DUPLICATE if dict(record) == existing.record else Decision.CONFLICT
    if incoming_key > accepted_key:
        return Decision.UPDATE
    return Decision.STALE


#: Audit ``operation`` per decision (shared by CRM writer and verifier replay).
OPERATION_BY_DECISION: dict[Decision, str] = {
    Decision.CREATE: "create",
    Decision.UPDATE: "update",
    Decision.DUPLICATE: "duplicate",
    Decision.STALE: "reject",
    Decision.CONFLICT: "reject",
}

#: Audit ``outcome`` per decision.
OUTCOME_BY_DECISION: dict[Decision, str] = {
    Decision.CREATE: "created",
    Decision.UPDATE: "updated",
    Decision.DUPLICATE: "duplicate",
    Decision.STALE: "stale_write",
    Decision.CONFLICT: "conflicting_duplicate",
}


@dataclass(frozen=True)
class FaultRule:
    """One armed CRM fault (task 3.5). ``None`` fields match anything.

    ``expires_at`` (task 3.6) bounds a rule's lifetime so a controller crash
    cannot leave a stale hook armed indefinitely. Expired rules never match
    and are reported by the admin listing so reconciliation can clear them.
    """

    fault_id: str
    scenario: str
    run_id: str | None = None
    event_id: str | None = None
    attempt: int | None = None
    delay_ms: int | None = None
    status_code: int | None = None
    expires_at: datetime | None = None

    def expired(self, now: datetime | None = None) -> bool:
        if self.expires_at is None:
            return False
        deadline = self.expires_at
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=UTC)
        return deadline <= (now or datetime.now(UTC))

    def matches(self, run_id: str, event_id: str, attempt: int) -> bool:
        if self.expired():
            return False
        return (
            (self.run_id is None or self.run_id == run_id)
            and (self.event_id is None or self.event_id == event_id)
            and (self.attempt is None or self.attempt == attempt)
        )
