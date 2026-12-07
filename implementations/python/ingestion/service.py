"""Intake validation, durable acceptance, and structured ingest events.

The service is deliberately independent of FastAPI. It validates against the
frozen contract, writes the receipt before returning, and emits one structured
event for every accepted, duplicate, conflicting, or rejected delivery.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping

from flowbench.contract.models import canonical_json, payload_hash, validate_lead_event
from flowbench.logging import correlate, derive_correlation_id, get_logger
from structlog.typing import FilteringBoundLogger

from implementations.python.ingestion.models import (
    AcceptResult,
    IngestionSettings,
    InvalidEventError,
    ReceiptStore,
)
from implementations.python.metrics import DEFAULT_METRICS, Metrics


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-ingestion")


class IngestionService:
    """Validate and durably accept one event."""

    def __init__(
        self,
        store: ReceiptStore,
        settings: IngestionSettings,
        notify: Callable[[], None] | None = None,
        metrics: Metrics | None = None,
    ) -> None:
        self._store = store
        self._settings = settings
        self._notify = notify
        self._metrics = metrics if metrics is not None else DEFAULT_METRICS

    def accept(
        self,
        raw: Mapping[str, object],
        *,
        run_id: str,
        implementation: str | None = None,
        correlation_id: str | None = None,
    ) -> AcceptResult:
        """Persist the receipt and return its stable identifier.

        Raises :class:`InvalidEventError` when the payload violates the frozen
        contract, and :class:`ReceiptStoreError` when persistence fails. The
        caller must only acknowledge the delivery after this method returns.
        """

        hint = raw.get("event_id")
        event_id_hint = hint if isinstance(hint, str) else None
        with correlate(
            run_id=run_id,
            event_id=event_id_hint,
            correlation_id=correlation_id,
            implementation=implementation or self._settings.implementation,
        ):
            validation = validate_lead_event(raw)
            if validation.event is None:
                self._metrics.ingest_request(run_id=run_id, result="rejected")
                _log().info(
                    "ingest.rejected",
                    reason=validation.errors[0].code if validation.errors else "invalid_value",
                    error_count=len(validation.errors),
                )
                raise InvalidEventError(validation.errors)

            event = validation.event
            final_correlation = correlation_id or derive_correlation_id(run_id, event.event_id)
            payload_json = canonical_json(event)
            digest = payload_hash(event)
            result = self._store.accept(
                run_id=run_id,
                event_id=event.event_id,
                implementation=implementation or self._settings.implementation,
                payload_hash=digest,
                payload_json=payload_json,
                correlation_id=final_correlation,
            )

            self._metrics.ingest_request(run_id=run_id, result=result.outcome)
            if result.outcome == "accepted":
                _log().info(
                    "ingest.accepted",
                    receipt_id=result.receipt_id,
                    payload_hash=result.payload_hash,
                    correlation_id=result.correlation_id,
                )
                if self._notify is not None:
                    self._notify()
            elif result.outcome == "duplicate":
                _log().info(
                    "ingest.duplicate",
                    receipt_id=result.receipt_id,
                    payload_hash=result.payload_hash,
                    correlation_id=result.correlation_id,
                )
            else:
                _log().info(
                    "ingest.conflict",
                    receipt_id=result.receipt_id,
                    payload_hash=result.payload_hash,
                    correlation_id=result.correlation_id,
                )
            return result
