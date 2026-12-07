"""Workflow processor: enrich → qualify → CRM sync (task 5.3).

The processor is the callable the bounded ingestion worker invokes for a
claimed receipt. It owns *business orchestration* only:

1. parse the durable payload with the frozen contract,
2. enrich the company domain through the 5.2 adapter,
3. derive qualification with the frozen :func:`flowbench.contract.qualify`,
4. write one CRM record through the stateful CRM API,
5. record durable execution evidence in ``app.execution_records``.

It does not re-implement normalization, qualification thresholds, or CRM
ordering. A degraded enrichment (unavailable after bounded retries, or a
permanent rejection) still writes the frozen ``needs_review`` row and reports
``ESCALATED`` — never a false success. A CRM transport failure reports
``RETRY`` so the worker's bounded claim generations apply; the terminal
escalation policy for persistent failure belongs to task 5.4.

Retry identity is preserved across every attempt: the CRM write reuses the
same ``business_key``, ``event_id``, and ``received_at``, so a lost response
collapses to one business effect through the CRM's frozen idempotency rule.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime

from flowbench.contract import (
    ContractValidationError,
    EnrichmentResult,
    LeadEvent,
    parse_lead_event,
    qualify,
)
from flowbench.logging import get_logger
from structlog.typing import FilteringBoundLogger

from implementations.python.adapters import (
    AdapterResult,
    AdapterSettings,
    CrmOutcome,
    CrmRejection,
    CrmUpsert,
    Deadline,
    HttpCrmAdapter,
    HttpEnrichmentAdapter,
)
from implementations.python.ingestion.models import (
    ClaimedReceipt,
    ProcessResult,
)
from implementations.python.metrics import DEFAULT_METRICS, Metrics
from implementations.python.workflow.record import (
    QualificationStatus,
    build_crm_record,
)
from implementations.python.workflow.runtime import AsyncRuntime
from implementations.python.workflow.store import ExecutionRecord, ExecutionRecordStore


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-workflow")


_EXECUTION_STATUS: dict[ProcessResult, str] = {
    ProcessResult.SUCCESS: "success",
    ProcessResult.RETRY: "retry",
    ProcessResult.FAILED: "failed",
    ProcessResult.ESCALATED: "escalated",
}


def attempt_window_start(claim_attempt: int, max_attempts: int) -> int:
    """First HTTP attempt number for a worker claim generation.

    Generation 1 starts at 1, generation 2 at ``max_attempts + 1``, and so on.
    A redelivery therefore continues the frozen attempt window instead of
    replaying attempt 1 faults forever. n8n implements the same arithmetic.
    """

    if claim_attempt < 1:
        raise ValueError("claim_attempt must be >= 1")
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    return (claim_attempt - 1) * max_attempts + 1


@dataclass(frozen=True)
class PipelineOutcome:
    """Internal decision for one processed claim."""

    result: ProcessResult
    error_class: str | None = None
    crm_status: str | None = None


class WorkflowProcessor:
    """Enrich, qualify, and sync one receipt through the CRM API."""

    def __init__(
        self,
        *,
        settings: AdapterSettings,
        records: ExecutionRecordStore,
        runtime: AsyncRuntime,
        scenario: str | None = None,
        metrics: Metrics | None = None,
    ) -> None:
        self._settings = settings
        self._records = records
        self._runtime = runtime
        self._scenario = scenario
        self._metrics = metrics if metrics is not None else DEFAULT_METRICS
        self._max_attempts = settings.retry.max_attempts
        self._lock = threading.Lock()
        self._started = False
        self._enrichment: HttpEnrichmentAdapter | None = None
        self._crm: HttpCrmAdapter | None = None

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        """Start the async runtime and build both adapters. Idempotent."""

        with self._lock:
            if self._started:
                return
            self._runtime.start()
            client = self._runtime.client
            self._enrichment = HttpEnrichmentAdapter(client=client, settings=self._settings)
            self._crm = HttpCrmAdapter(client=client, settings=self._settings)
            self._started = True

    def stop(self) -> None:
        with self._lock:
            if not self._started:
                return
            self._started = False
            self._enrichment = None
            self._crm = None
        self._runtime.stop()

    # -- worker entry point ------------------------------------------------
    def __call__(self, claim: ClaimedReceipt) -> ProcessResult:
        started_at = datetime.now(UTC)
        started = time.monotonic()
        outcome = ProcessResult.FAILED
        error_class: str | None = None
        crm_status: str | None = None

        try:
            event = parse_lead_event(claim.payload)
        except ContractValidationError as exc:
            error_class = "invalid_stored_payload"
            _log().error("workflow.invalid_payload", error_count=len(exc.errors))
        except Exception as exc:
            error_class = type(exc).__name__
            _log().exception("workflow.payload_read_failed")
        else:
            try:
                self.start()
                pipeline = self._runtime.run(self._process(event, claim))
            except Exception as exc:
                error_class = type(exc).__name__
                outcome = ProcessResult.RETRY
                _log().exception("workflow.execution_failed")
            else:
                outcome = pipeline.result
                error_class = pipeline.error_class
                crm_status = pipeline.crm_status

        completed_at = datetime.now(UTC)
        duration_ms = round((time.monotonic() - started) * 1000.0, 3)
        self._record(
            claim,
            started_at=started_at,
            completed_at=completed_at,
            outcome=outcome,
            error_class=error_class,
            recovery_action=crm_status,
        )
        _log().info(
            "workflow.processed",
            result=outcome.value,
            duration_ms=duration_ms,
            crm_status=crm_status,
            error_class=error_class,
        )
        return outcome

    def _record(
        self,
        claim: ClaimedReceipt,
        *,
        started_at: datetime,
        completed_at: datetime,
        outcome: ProcessResult,
        error_class: str | None,
        recovery_action: str | None,
    ) -> None:
        record = ExecutionRecord(
            execution_id=f"{claim.run_id}:{claim.event_id}:{claim.attempt}",
            run_id=claim.run_id,
            event_id=claim.event_id,
            implementation=claim.implementation,
            attempt_number=claim.attempt,
            started_at=started_at,
            completed_at=completed_at,
            status=_EXECUTION_STATUS[outcome],
            error_class=error_class,
            recovery_action=recovery_action,
        )
        try:
            self._records.record(record)
        except Exception:
            _log().exception("workflow.execution_record_failed")

    # -- business flow -----------------------------------------------------
    async def _process(self, event: LeadEvent, claim: ClaimedReceipt) -> PipelineOutcome:
        enrichment_adapter = self._enrichment
        crm_adapter = self._crm
        if enrichment_adapter is None or crm_adapter is None:
            raise RuntimeError("workflow processor is not started")

        deadline = Deadline.from_timeouts(self._settings.timeouts)
        attempt_start = attempt_window_start(claim.attempt, self._max_attempts)

        enrichment_result = await enrichment_adapter.enrich(
            event.company_domain,
            run_id=claim.run_id,
            event_id=claim.event_id,
            implementation=claim.implementation,
            deadline=deadline,
            correlation_id=claim.correlation_id,
            attempt_start=attempt_start,
            scenario=self._scenario,
        )
        self._record_adapter(claim.run_id, "enrichment", enrichment_result)
        enrichment = enrichment_result.value if enrichment_result.completed else None
        qualification_status, enrichment_error = self._classify(enrichment_result, enrichment)

        record = build_crm_record(event, enrichment, qualification_status)
        upsert = CrmUpsert(
            business_key=event.business_key,
            event_id=event.event_id,
            received_at=event.received_at,
            record=record,
        )
        crm_result = await crm_adapter.upsert(
            upsert,
            run_id=claim.run_id,
            implementation=claim.implementation,
            deadline=deadline,
            correlation_id=claim.correlation_id,
            attempt_start=attempt_start,
            scenario=self._scenario,
        )
        self._record_adapter(claim.run_id, "crm", crm_result)
        return self._decide(crm_result, enrichment, enrichment_error)

    def _record_adapter(self, run_id: str, adapter: str, result: AdapterResult[object]) -> None:
        duration_seconds = sum(attempt.duration_ms for attempt in result.attempts) / 1000.0
        self._metrics.adapter_call(
            run_id=run_id,
            adapter=adapter,
            status=result.status.value,
            attempts=len(result.attempts),
            duration_seconds=duration_seconds,
            failure_kind=result.failure.kind.value if result.failure is not None else None,
        )

    def _classify(
        self,
        result: AdapterResult[EnrichmentResult],
        enrichment: EnrichmentResult | None,
    ) -> tuple[QualificationStatus, str | None]:
        if enrichment is not None:
            status: QualificationStatus = (
                "qualified" if qualify(enrichment).qualified else "not_qualified"
            )
            return status, None
        reason = _failure_label("enrichment", result)
        _log().warning("workflow.enrichment_unavailable", reason=reason)
        return "needs_review", reason

    def _decide(
        self,
        crm_result: AdapterResult[CrmOutcome],
        enrichment: EnrichmentResult | None,
        enrichment_error: str | None,
    ) -> PipelineOutcome:
        if not crm_result.completed or crm_result.value is None:
            return PipelineOutcome(
                ProcessResult.RETRY,
                error_class=_failure_label("crm", crm_result),
            )

        outcome = crm_result.value
        if isinstance(outcome, CrmRejection):
            if outcome.status == "stale_write":
                # Another event already owns this business key with a later
                # business time. The CRM is authoritative; nothing to retry.
                return PipelineOutcome(ProcessResult.SUCCESS, crm_status=outcome.status)
            return PipelineOutcome(
                ProcessResult.FAILED,
                error_class="crm:conflicting_duplicate",
                crm_status=outcome.status,
            )

        if enrichment is None:
            # The frozen degraded row was written; it needs a human, so the
            # receipt escalates rather than reporting a verified outcome.
            return PipelineOutcome(
                ProcessResult.ESCALATED,
                error_class=enrichment_error,
                crm_status=outcome.status,
            )
        return PipelineOutcome(ProcessResult.SUCCESS, crm_status=outcome.status)


def _failure_label(phase: str, result: AdapterResult[object]) -> str:
    """Stable ``<phase>:<status>[:<kind>]`` label for logs and evidence."""

    failure = result.failure
    if failure is None:
        return f"{phase}:{result.status.value}"
    return f"{phase}:{result.status.value}:{failure.kind.value}"
