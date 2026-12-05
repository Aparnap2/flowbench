"""Independent verifier core (task 4.1).

Reconciles authoritative evidence — ``bench.workload_events``,
``sim.crm_records``, ``sim.crm_audit_log``, ``sim.simulator_request_log`` —
against the frozen expected-outcome oracle (1.3) and the CRM
last-write-wins rules (3.2). The verifier connects **read-only**
(``flowbench_verifier``); verdicts are persisted separately through a
controller connection (:func:`persist_verdicts`). It never trusts
implementation-reported status, qualification, or CRM outcomes.

Evidence model highlights:

* Enrichment expectations come from the fixed catalogue
  (``mockoon/catalog/domains.json``) — successful attempts in the request
  log are paired with the catalogue payload for the event's domain, so
  expected enrichment never derives from the CRM row being checked.
* Client timeouts cannot be proven from Mockoon logs; inconclusive
  attempt histories surface as ``insufficient_evidence`` from the
  evaluator, never as fabricated attempts.
* Audit history is **replayed** through the pure CRM ``decide()`` core:
  every create/update/reject/duplicate entry must be the decision the
  rules produce at that point in the sequence.
* Business state, audit consistency, and telemetry completeness are
  separate dimensions: a correct final row with missing self-logged
  request telemetry is verified business-wise but flagged
  ``telemetry_incomplete``, never silently "fully verified".
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

import psycopg
from flowbench.contract import (
    CONTRACT_VERSION,
    EnrichmentAttempt,
    EnrichmentResult,
    InsufficientEnrichmentAttemptsError,
    LeadEvent,
    RetryBudget,
    ScenarioKind,
    parse_enrichment,
    scenario_expected_outcome,
    validate_lead_event,
)
from flowbench.contract.outcomes import ExpectedOutcome
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from simulator.crm.service import (
    OPERATION_BY_DECISION,
    OUTCOME_BY_DECISION,
    AcceptedRow,
    decide,
)

from benchmark.workload import WorkloadDataset, dataset_hash

__all__ = [
    "REPORT_SCHEMA_VERSION",
    "VERIFIER_VERSION",
    "AuditDimension",
    "BusinessDimension",
    "EventVerdict",
    "ReceiptState",
    "TelemetryDimension",
    "VerdictStatus",
    "VerificationReport",
    "VerifierInputError",
    "Violation",
    "canonical_report_json",
    "load_catalogue_domains",
    "main",
    "persist_verdicts",
    "report_acceptable",
    "verify_run",
]

VERIFIER_VERSION = "verifier/v1"
REPORT_SCHEMA_VERSION = "verification/v1"

_RECORD_FIELDS = (
    "email",
    "first_name",
    "last_name",
    "company_name",
    "company_domain",
    "country",
    "job_title",
    "source",
    "industry",
    "company_size",
    "confidence",
    "enrichment_status",
    "qualification_status",
)


class VerdictStatus(StrEnum):
    VERIFIED = "verified"
    MISMATCHED = "mismatched"
    UNRESOLVED = "unresolved"
    REJECTED = "rejected"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


class BusinessDimension(StrEnum):
    VERIFIED = "verified"
    MISMATCHED = "mismatched"
    MISSING = "missing"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    NOT_APPLICABLE = "not_applicable"


class AuditDimension(StrEnum):
    VERIFIED = "verified"
    MISMATCHED = "mismatched"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    NOT_APPLICABLE = "not_applicable"


class TelemetryDimension(StrEnum):
    COMPLETE = "complete"
    INCOMPLETE = "incomplete"
    UNAVAILABLE = "unavailable"


class VerifierInputError(ValueError):
    """Raised for missing runs or contract mismatches (explicit refusal)."""


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    event_id: str | None = None
    business_key: str | None = None
    expected: object = None
    actual: object = None

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "message": self.message,
            "event_id": self.event_id,
            "business_key": self.business_key,
            "expected": self.expected,
            "actual": self.actual,
        }


@dataclass(frozen=True)
class ReceiptState:
    """Controller-supplied receipt evidence (verifier has no app access)."""

    terminal_status: str | None


@dataclass(frozen=True)
class EventVerdict:
    event_id: str
    business_key: str | None
    status: VerdictStatus
    expected_terminal_state: str | None
    business: BusinessDimension
    audit: AuditDimension
    telemetry: TelemetryDimension
    record_created: bool
    duplicate_detected: bool
    data_correct: bool
    violations: tuple[Violation, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "business_key": self.business_key,
            "status": self.status.value,
            "expected_terminal_state": self.expected_terminal_state,
            "business": self.business.value,
            "audit": self.audit.value,
            "telemetry": self.telemetry.value,
            "record_created": self.record_created,
            "duplicate_detected": self.duplicate_detected,
            "data_correct": self.data_correct,
            "violations": [v.to_dict() for v in self.violations],
        }


@dataclass(frozen=True)
class VerificationReport:
    run_id: str
    scenario: str
    contract_version: str
    stored_dataset_hash: str
    dataset_hash_matches: bool | None
    receipt_evidence_available: bool
    events: tuple[EventVerdict, ...]
    report_violations: tuple[Violation, ...] = field(default_factory=tuple)

    @property
    def counts_by_status(self) -> dict[str, int]:
        counts: dict[str, int] = {s.value: 0 for s in VerdictStatus}
        for verdict in self.events:
            counts[verdict.status.value] += 1
        return counts

    def to_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "scenario": self.scenario,
            "contract_version": self.contract_version,
            "verifier_version": VERIFIER_VERSION,
            "stored_dataset_hash": self.stored_dataset_hash,
            "dataset_hash_matches": self.dataset_hash_matches,
            "receipt_evidence_available": self.receipt_evidence_available,
            "counts_by_status": self.counts_by_status,
            "report_violations": [v.to_dict() for v in self.report_violations],
            "events": [v.to_dict() for v in self.events],
        }


def load_catalogue_domains(path: Path) -> dict[str, EnrichmentResult]:
    """Load the fixed enrichment catalogue keyed by domain (3.1 output)."""
    items = json.loads(path.read_text(encoding="utf-8"))
    catalogue: dict[str, EnrichmentResult] = {}
    for item in items:
        parsed = parse_enrichment(item)
        catalogue[parsed.domain] = parsed
    return catalogue


class _CatalogueMissing(Exception):
    def __init__(self, domain: str) -> None:
        super().__init__(domain)
        self.domain = domain


def _attempts_from_logs(
    rows: Sequence[dict[str, Any]],
    catalogue: Mapping[str, EnrichmentResult],
    domain: str,
) -> tuple[EnrichmentAttempt, ...]:
    attempts: list[EnrichmentAttempt] = []
    for row in rows:
        status = row.get("status_code")
        if row.get("fault") == "malformed_response":
            attempts.append(EnrichmentAttempt.malformed())
        elif status == 200:
            enrichment = catalogue.get(domain)
            if enrichment is None:
                raise _CatalogueMissing(domain)
            attempts.append(EnrichmentAttempt.success(enrichment))
        else:
            attempts.append(EnrichmentAttempt.transient_failure())
    return tuple(attempts)


def _parse_iso(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
        except ValueError:
            return None
    return None


def _replay_audit(
    business_key: str, rows: Sequence[dict[str, Any]]
) -> tuple[list[Violation], AcceptedRow | None, int]:
    """Replay one key's audit entries through the CRM decision rules."""
    violations: list[Violation] = []
    accepted: AcceptedRow | None = None
    creates = 0
    for row in rows:
        payload = row.get("request_payload") or {}
        event_id = str(payload.get("event_id") or row.get("event_id") or "")
        received_at = _parse_iso(payload.get("received_at"))
        record = payload.get("record")
        if received_at is None or not isinstance(record, dict):
            violations.append(
                Violation(
                    code="audit_decision_mismatch",
                    message="audit payload missing received_at/record",
                    event_id=event_id or None,
                    business_key=business_key,
                )
            )
            continue
        expected = decide(accepted, event_id=event_id, received_at=received_at, record=record)
        expected_pair = (
            OPERATION_BY_DECISION[expected],
            OUTCOME_BY_DECISION[expected],
        )
        actual_pair = (str(row.get("operation")), str(row.get("outcome")))
        if actual_pair != expected_pair:
            violations.append(
                Violation(
                    code="audit_decision_mismatch",
                    message=(
                        f"audit entry {actual_pair} != replayed "
                        f"{expected_pair} at this sequence point"
                    ),
                    event_id=event_id or None,
                    business_key=business_key,
                    expected=list(expected_pair),
                    actual=list(actual_pair),
                )
            )
        if actual_pair[0] == "create":
            creates += 1
        if actual_pair[1] in ("created", "updated"):
            accepted = AcceptedRow(event_id=event_id, received_at=received_at, record=dict(record))
    if creates > 1:
        violations.append(
            Violation(
                code="duplicate_create",
                message=f"{creates} create outcomes for one business key",
                business_key=business_key,
                expected=1,
                actual=creates,
            )
        )
    return violations, accepted, creates


def verify_run(
    conn: psycopg.Connection[Any],
    run_id: str,
    *,
    catalogue: Mapping[str, EnrichmentResult],
    scenario: ScenarioKind | str = ScenarioKind.NONE,
    retry_budget: RetryBudget | None = None,
    receipts: Mapping[str, ReceiptState] | None = None,
    dataset: WorkloadDataset | None = None,
) -> VerificationReport:
    """Verify one run from read-only evidence. See module docstring."""
    budget = retry_budget if retry_budget is not None else RetryBudget()
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT contract_version, dataset_hash FROM bench.benchmark_runs WHERE run_id = %s",
            (run_id,),
        )
        run_row = cur.fetchone()
        if run_row is None:
            raise VerifierInputError(f"benchmark run not found: {run_id!r}")
        stored_version = str(run_row["contract_version"])
        if stored_version != CONTRACT_VERSION:
            raise VerifierInputError(
                f"contract version mismatch for run {run_id!r}: "
                f"stored {stored_version!r} != {CONTRACT_VERSION!r}"
            )
        stored_hash = str(run_row["dataset_hash"])

        cur.execute(
            "SELECT event_id, sequence, payload FROM bench.workload_events "
            "WHERE run_id = %s ORDER BY sequence",
            (run_id,),
        )
        event_rows = cur.fetchall()
        cur.execute(
            """
            SELECT business_key, accepted_event_id, accepted_received_at,
                   record_data FROM sim.crm_records WHERE run_id = %s
            """,
            (run_id,),
        )
        crm_rows = {str(r["business_key"]): r for r in cur.fetchall()}
        cur.execute(
            """
            SELECT business_key, event_id, operation, outcome, attempt,
                   request_payload FROM sim.crm_audit_log
            WHERE run_id = %s ORDER BY audit_id
            """,
            (run_id,),
        )
        audit_rows = cur.fetchall()
        cur.execute(
            """
            SELECT event_id, source, status_code, fault, requested_at,
                   request_id FROM sim.simulator_request_log
            WHERE run_id = %s ORDER BY requested_at, request_id
            """,
            (run_id,),
        )
        log_rows = cur.fetchall()

    report_violations: list[Violation] = []
    dataset_matches: bool | None = None
    if dataset is not None:
        dataset_matches = stored_hash == dataset_hash(dataset)
        if not dataset_matches:
            report_violations.append(
                Violation(
                    code="run_dataset_mismatch",
                    message="stored dataset hash does not match supplied dataset",
                    expected=dataset_hash(dataset),
                    actual=stored_hash,
                )
            )

    # --- expectations -------------------------------------------------------
    parsed_by_event: dict[str, LeadEvent] = {}
    invalid_events: set[str] = set()
    expected_by_event: dict[str, ExpectedOutcome] = {}
    insufficient: dict[str, str] = {}
    for row in event_rows:
        event_id = str(row["event_id"])
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        result = validate_lead_event(payload)
        if result.event is None:
            invalid_events.add(event_id)
            continue
        parsed_by_event[event_id] = result.event

    logs_by_event: dict[str, list[dict[str, Any]]] = {}
    for log_row in log_rows:
        logs_by_event.setdefault(str(log_row["event_id"]), []).append(log_row)

    for event_id, parsed in parsed_by_event.items():
        enrich_rows = [r for r in logs_by_event.get(event_id, []) if r["source"] == "enrichment"]
        try:
            attempts = _attempts_from_logs(enrich_rows, catalogue, parsed.company_domain)
        except _CatalogueMissing:
            insufficient[event_id] = "catalogue_missing_domain"
            continue
        try:
            expected_by_event[event_id] = scenario_expected_outcome(
                parsed, attempts, scenario, budget
            )
        except InsufficientEnrichmentAttemptsError:
            insufficient[event_id] = "insufficient_enrichment_attempts"

    winners: dict[str, LeadEvent] = {}
    for parsed in parsed_by_event.values():
        current = winners.get(parsed.business_key)
        if current is None or (parsed.received_at, parsed.event_id) > (
            current.received_at,
            current.event_id,
        ):
            winners[parsed.business_key] = parsed

    # --- audit replay per business key --------------------------------------
    audit_by_key: dict[str, list[dict[str, Any]]] = {}
    for row in audit_rows:
        audit_by_key.setdefault(str(row["business_key"]), []).append(row)
    replay_violations: dict[str, list[Violation]] = {}
    replay_accepted: dict[str, AcceptedRow | None] = {}
    for key in set(crm_rows) | set(audit_by_key):
        violations, accepted, _creates = _replay_audit(key, audit_by_key.get(key, []))
        replay_violations[key] = violations
        replay_accepted[key] = accepted

    # Orphan side effects: CRM/audit keys no workload event explains.
    known_keys = {parsed.business_key for parsed in parsed_by_event.values()}
    for orphan_key in sorted((set(crm_rows) | set(audit_by_key)) - known_keys):
        report_violations.append(
            Violation(
                code="unexpected_side_effect",
                message="CRM/audit activity for a business key outside the workload",
                business_key=orphan_key,
            )
        )

    crm_log_counts: dict[str, int] = {}
    for log_row in log_rows:
        if log_row["source"] == "crm":
            eid = str(log_row["event_id"])
            crm_log_counts[eid] = crm_log_counts.get(eid, 0) + 1
    audit_counts_by_event: dict[str, int] = {}
    for row in audit_rows:
        eid = str(row["event_id"])
        audit_counts_by_event[eid] = audit_counts_by_event.get(eid, 0) + 1

    def _telemetry(event_id: str) -> TelemetryDimension:
        audit_count = audit_counts_by_event.get(event_id, 0)
        if audit_count == 0:
            return TelemetryDimension.COMPLETE
        logged = crm_log_counts.get(event_id, 0)
        if logged == 0 and not any(r["source"] == "crm" for r in log_rows):
            return TelemetryDimension.UNAVAILABLE
        return (
            TelemetryDimension.COMPLETE if logged >= audit_count else TelemetryDimension.INCOMPLETE
        )

    # --- per-event verdicts ---------------------------------------------------
    verdicts: list[EventVerdict] = []
    for row in event_rows:
        event_id = str(row["event_id"])
        telemetry = _telemetry(event_id)
        key_violations = replay_violations.get(
            parsed_by_event[event_id].business_key if event_id in parsed_by_event else "",
            [],
        )

        if event_id in invalid_events:
            invalid_violations: list[Violation] = []
            if event_id in audit_counts_by_event:
                invalid_violations.append(
                    Violation(
                        code="invalid_event_accepted",
                        message="invalid event produced CRM audit writes",
                        event_id=event_id,
                    )
                )
            if logs_by_event.get(event_id):
                invalid_violations.append(
                    Violation(
                        code="unexpected_enrichment_call",
                        message="enrichment/CRM calls logged for an invalid event",
                        event_id=event_id,
                    )
                )
            verdicts.append(
                EventVerdict(
                    event_id=event_id,
                    business_key=None,
                    status=(
                        VerdictStatus.MISMATCHED if invalid_violations else VerdictStatus.REJECTED
                    ),
                    expected_terminal_state="rejected",
                    business=(
                        BusinessDimension.MISMATCHED
                        if invalid_violations
                        else BusinessDimension.NOT_APPLICABLE
                    ),
                    audit=(
                        AuditDimension.MISMATCHED if violations else AuditDimension.NOT_APPLICABLE
                    ),
                    telemetry=telemetry,
                    record_created=False,
                    duplicate_detected=False,
                    data_correct=not invalid_violations,
                    violations=tuple(invalid_violations),
                )
            )
            continue

        parsed = parsed_by_event[event_id]
        business_key = parsed.business_key
        crm_row = crm_rows.get(business_key)
        record_created = crm_row is not None
        duplicate_detected = any(
            str(r["outcome"]) == "duplicate"
            for r in audit_by_key.get(business_key, [])
            if str(r["event_id"]) == event_id
        ) or any(v.code == "duplicate_create" for v in key_violations)
        own_audit_violations = [v for v in key_violations if v.event_id in (None, event_id)]

        if event_id in insufficient:
            verdicts.append(
                EventVerdict(
                    event_id=event_id,
                    business_key=business_key,
                    status=VerdictStatus.INSUFFICIENT_EVIDENCE,
                    expected_terminal_state=None,
                    business=BusinessDimension.INSUFFICIENT_EVIDENCE,
                    audit=AuditDimension.VERIFIED
                    if not own_audit_violations
                    else AuditDimension.MISMATCHED,
                    telemetry=telemetry,
                    record_created=record_created,
                    duplicate_detected=duplicate_detected,
                    data_correct=False,
                    violations=(
                        Violation(
                            code="insufficient_evidence",
                            message=insufficient[event_id],
                            event_id=event_id,
                            business_key=business_key,
                        ),
                        *tuple(own_audit_violations),
                    ),
                )
            )
            continue

        expected = expected_by_event[event_id]
        is_winner = winners.get(business_key) is not None and (
            winners[business_key].event_id == event_id
        )
        # Audit replay is key-level evidence: the winner carries all of it.
        violations = list(key_violations)

        if is_winner:
            business_dim = BusinessDimension.VERIFIED
            if crm_row is None:
                receipt = receipts.get(event_id) if receipts else None
                if receipt is not None and receipt.terminal_status is None:
                    verdicts.append(
                        EventVerdict(
                            event_id=event_id,
                            business_key=business_key,
                            status=VerdictStatus.UNRESOLVED,
                            expected_terminal_state=expected.terminal_state,
                            business=BusinessDimension.MISSING,
                            audit=AuditDimension.VERIFIED
                            if not own_audit_violations
                            else AuditDimension.MISMATCHED,
                            telemetry=telemetry,
                            record_created=False,
                            duplicate_detected=duplicate_detected,
                            data_correct=False,
                            violations=tuple(
                                [
                                    *violations,
                                    Violation(
                                        code="interrupted_no_terminal_state",
                                        message="receipt open and no CRM row",
                                        event_id=event_id,
                                        business_key=business_key,
                                    ),
                                ]
                            ),
                        )
                    )
                    continue
                business_dim = BusinessDimension.MISSING
                violations.append(
                    Violation(
                        code="missing_crm_row",
                        message="expected CRM row is absent",
                        event_id=event_id,
                        business_key=business_key,
                    )
                )
            else:
                accepted_id = str(crm_row["accepted_event_id"])
                accepted_received = _parse_iso(crm_row["accepted_received_at"])
                exp_record = expected.crm_record
                if accepted_id != event_id or accepted_received != parsed.received_at:
                    business_dim = BusinessDimension.MISMATCHED
                    violations.append(
                        Violation(
                            code="wrong_winner",
                            message="authoritative row accepted a different event",
                            event_id=event_id,
                            business_key=business_key,
                            expected={
                                "event_id": event_id,
                                "received_at": parsed.received_at.isoformat(),
                            },
                            actual={
                                "event_id": accepted_id,
                                "received_at": (
                                    accepted_received.isoformat() if accepted_received else None
                                ),
                            },
                        )
                    )
                elif exp_record is not None:
                    actual_record = crm_row["record_data"] or {}
                    for field_name in _RECORD_FIELDS:
                        exp_value = getattr(exp_record, field_name)
                        act_value = (
                            actual_record.get(field_name)
                            if isinstance(actual_record, dict)
                            else None
                        )
                        if act_value != exp_value:
                            business_dim = BusinessDimension.MISMATCHED
                            violations.append(
                                Violation(
                                    code="field_mismatch",
                                    message=f"record field {field_name!r} differs",
                                    event_id=event_id,
                                    business_key=business_key,
                                    expected=exp_value,
                                    actual=act_value,
                                )
                            )
            audit_dim = AuditDimension.MISMATCHED if key_violations else AuditDimension.VERIFIED
            if business_key not in audit_by_key and crm_row is not None:
                audit_dim = AuditDimension.INSUFFICIENT_EVIDENCE
                violations.append(
                    Violation(
                        code="missing_audit_write",
                        message="CRM row exists but no audit entries for the key",
                        event_id=event_id,
                        business_key=business_key,
                    )
                )
            if telemetry is not TelemetryDimension.COMPLETE and audit_counts_by_event.get(
                event_id, 0
            ):
                violations.append(
                    Violation(
                        code="telemetry_incomplete",
                        message="CRM self-log rows do not cover all audit entries",
                        event_id=event_id,
                        business_key=business_key,
                    )
                )
            status = (
                VerdictStatus.VERIFIED
                if business_dim is BusinessDimension.VERIFIED
                and audit_dim is AuditDimension.VERIFIED
                else VerdictStatus.MISMATCHED
            )
            verdicts.append(
                EventVerdict(
                    event_id=event_id,
                    business_key=business_key,
                    status=status,
                    expected_terminal_state=expected.terminal_state,
                    business=business_dim,
                    audit=audit_dim,
                    telemetry=telemetry,
                    record_created=record_created,
                    duplicate_detected=duplicate_detected,
                    data_correct=business_dim is BusinessDimension.VERIFIED,
                    violations=tuple(violations),
                )
            )
        else:
            # Non-winner: correct when superseded by the LWW winner and its
            # own writes (if any) replay consistently.
            if crm_row is not None and str(crm_row["accepted_event_id"]) == event_id:
                # It unexpectedly became the accepted row: winner mismatch is
                # reported on the winner; this event took the row wrongly.
                violations.append(
                    Violation(
                        code="wrong_winner",
                        message="superseded event is the accepted row",
                        event_id=event_id,
                        business_key=business_key,
                        expected=winners[business_key].event_id,
                        actual=event_id,
                    )
                )
            audit_dim = (
                AuditDimension.MISMATCHED if own_audit_violations else AuditDimension.VERIFIED
            )
            verdicts.append(
                EventVerdict(
                    event_id=event_id,
                    business_key=business_key,
                    status=(VerdictStatus.MISMATCHED if violations else VerdictStatus.VERIFIED),
                    expected_terminal_state="superseded",
                    business=BusinessDimension.VERIFIED
                    if not violations
                    else BusinessDimension.MISMATCHED,
                    audit=audit_dim,
                    telemetry=telemetry,
                    record_created=record_created,
                    duplicate_detected=duplicate_detected,
                    data_correct=not violations,
                    violations=tuple(violations),
                )
            )

    by_id = {v.event_id: v for v in verdicts}
    ordered = [by_id[str(r["event_id"])] for r in event_rows]
    return VerificationReport(
        run_id=run_id,
        scenario=str(scenario.value if isinstance(scenario, ScenarioKind) else scenario),
        contract_version=stored_version,
        stored_dataset_hash=stored_hash,
        dataset_hash_matches=dataset_matches,
        receipt_evidence_available=receipts is not None,
        events=tuple(ordered),
        report_violations=tuple(report_violations),
    )


def persist_verdicts(controller_conn: psycopg.Connection[Any], report: VerificationReport) -> int:
    """Persist verdicts via the controller connection (verifier stays read-only)."""
    rows = [
        (
            report.run_id,
            verdict.event_id,
            verdict.status is VerdictStatus.VERIFIED,
            verdict.record_created,
            verdict.duplicate_detected,
            verdict.data_correct,
            Jsonb([v.to_dict() for v in verdict.violations]),
            VERIFIER_VERSION,
        )
        for verdict in report.events
    ]
    with controller_conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO bench.verification_results
                (run_id, event_id, verified, record_created, duplicate_detected,
                 data_correct, verification_errors, verifier_version)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, event_id) DO UPDATE SET
                verified = EXCLUDED.verified,
                record_created = EXCLUDED.record_created,
                duplicate_detected = EXCLUDED.duplicate_detected,
                data_correct = EXCLUDED.data_correct,
                verification_errors = EXCLUDED.verification_errors,
                verifier_version = EXCLUDED.verifier_version,
                checked_at = now()
            """,
            rows,
        )
    return len(rows)


def canonical_report_json(report: VerificationReport) -> str:
    """Byte-stable canonical JSON for ``verification/v1`` reports.

    Sorted keys, 2-space indent, trailing newline, events in workload
    sequence order (verifier builds them that way), no timestamps — the
    same evidence always renders identical bytes.
    """
    payload = {"schema_version": REPORT_SCHEMA_VERSION, **report.to_dict()}
    return json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def report_acceptable(report: VerificationReport) -> bool:
    """True iff the report can be accepted as a valid benchmark result.

    Requires zero violations at every level and every event verified or
    correctly rejected. Unresolved/insufficient-evidence events and
    incomplete telemetry keep their distinct statuses in the JSON but
    still make the report unacceptable (exit-code nuance: inconclusive
    is not the same as incorrect, yet neither passes automation).
    """
    if report.report_violations or report.dataset_hash_matches is False:
        return False
    return all(
        not verdict.violations
        and verdict.status in (VerdictStatus.VERIFIED, VerdictStatus.REJECTED)
        for verdict in report.events
    )


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: ``python -m benchmark.verifier --run-id RUN``.

    Exit codes (frozen): 0 = acceptable report; 1 = report generated but
    not acceptable (violations, unresolved, insufficient evidence,
    telemetry gaps, dataset mismatch); 2 = no valid report (bad input,
    unknown run, contract mismatch, database/env failure).
    """
    from flowbench.console import err, out
    from flowbench.db import (
        ROLE_CONTROLLER,
        ROLE_VERIFIER,
        DatabaseEnvError,
        ensure_env_loaded,
        role_dsn,
    )

    parser = argparse.ArgumentParser(
        prog="benchmark.verifier",
        description="Independent FlowBench verifier (verification/v1)",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scenario", default="none")
    parser.add_argument(
        "--catalogue",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "mockoon" / "catalog" / "domains.json",
    )
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help="manifest JSON file; its hash is checked against the run row",
    )
    parser.add_argument(
        "--persist",
        action="store_true",
        help="persist verdicts via a separate controller connection",
    )
    parser.add_argument(
        "--include-receipts",
        action="store_true",
        help="read ingest receipts via the controller connection",
    )
    parser.add_argument("--max-attempts", type=int, default=3)
    parser.add_argument("--malformed-max-retries", type=int, default=1)
    args = parser.parse_args(argv)

    # The JSON report owns stdout; structured logs go to stderr.
    import sys

    from flowbench.logging import configure_logging

    configure_logging(component="verifier", stream=sys.stderr)

    controller_conn: psycopg.Connection[Any] | None = None
    try:
        ensure_env_loaded()
        catalogue = load_catalogue_domains(args.catalogue)
        if args.persist or args.include_receipts:
            controller_conn = psycopg.connect(role_dsn(ROLE_CONTROLLER), autocommit=True)
        receipts: dict[str, ReceiptState] | None = None
        if args.include_receipts and controller_conn is not None:
            with controller_conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "SELECT event_id, terminal_status FROM app.ingest_receipts WHERE run_id = %s",
                    (args.run_id,),
                )
                receipts = {
                    str(r["event_id"]): ReceiptState(
                        terminal_status=(
                            str(r["terminal_status"]) if r["terminal_status"] is not None else None
                        )
                    )
                    for r in cur.fetchall()
                }
        with psycopg.connect(role_dsn(ROLE_VERIFIER)) as verifier_conn:
            report = verify_run(
                verifier_conn,
                args.run_id,
                catalogue=catalogue,
                scenario=args.scenario,
                retry_budget=RetryBudget(
                    max_attempts=args.max_attempts,
                    malformed_max_retries=args.malformed_max_retries,
                ),
                receipts=receipts,
            )
        if args.manifest is not None:
            from benchmark.workload import hash_manifest_text

            computed = hash_manifest_text(args.manifest.read_text(encoding="utf-8"))
            if computed != report.stored_dataset_hash:
                report = replace(
                    report,
                    dataset_hash_matches=False,
                    report_violations=(
                        *report.report_violations,
                        Violation(
                            code="run_dataset_mismatch",
                            message="manifest file hash does not match run row",
                            expected=computed,
                            actual=report.stored_dataset_hash,
                        ),
                    ),
                )
            else:
                report = replace(report, dataset_hash_matches=True)
        if args.persist and controller_conn is not None:
            persist_verdicts(controller_conn, report)
    except (VerifierInputError, DatabaseEnvError, OSError, ValueError, psycopg.Error) as exc:
        err(json.dumps({"error": str(exc), "exit_code": 2}, sort_keys=True))
        return 2
    finally:
        if controller_conn is not None:
            controller_conn.close()

    payload = canonical_report_json(report)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
    else:
        out(payload, end="")
    return 0 if report_acceptable(report) else 1


if __name__ == "__main__":
    raise SystemExit(main())
