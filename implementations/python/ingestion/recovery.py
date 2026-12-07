"""Startup recovery sweep for the durable receipt queue (task 5.4).

The queue is designed so an interrupted process loses nothing: a receipt is
committed before ``202``, a claim is a committed lease, and an expired lease is
reclaimable. What it cannot do by itself is decide that an event has *already*
used every allowed generation and will never be picked up again. That decision
is a bounded-convergence rule, not an inference from logs, so it lives here.

The sweep is deliberately conservative:

* it never touches a receipt that is not open;
* it never touches an unexpired claim, even on its last generation;
* it escalates — never "succeeds" — when generations are exhausted.

Escalation is the only honest terminal state for that case: the work did not
produce a verified business effect, and it needs a human. The independent
verifier sees an escalated receipt and no CRM row, which is not a verified
outcome.
"""

from __future__ import annotations

from dataclasses import dataclass

from flowbench.logging import get_logger
from structlog.typing import FilteringBoundLogger

from implementations.python.ingestion.models import ReceiptStore, RecoverySweep
from implementations.python.metrics import DEFAULT_METRICS, Metrics

__all__ = ["RecoverySweeper"]


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-ingestion")


@dataclass(frozen=True)
class RecoverySweeper:
    """Run one recovery sweep and report what it found."""

    store: ReceiptStore
    max_attempts: int
    metrics: Metrics | None = None

    def run(self) -> RecoverySweep:
        result = self.store.sweep_recovery(max_attempts=self.max_attempts)
        (self.metrics if self.metrics is not None else DEFAULT_METRICS).recovery_sweep(
            run_id="", escalated=result.escalated, open_total=result.open_total
        )
        _log().info(
            "recovery.swept",
            escalated=result.escalated,
            claimable=result.claimable,
            active_claims=result.active_claims,
            stale_claims=result.stale_claims,
            open_total=result.open_total,
        )
        if result.escalated:
            _log().warning(
                "recovery.escalated_exhausted",
                escalated=result.escalated,
                max_attempts=self.max_attempts,
            )
        return result
