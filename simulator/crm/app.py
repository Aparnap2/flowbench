"""Stateful CRM simulator (task 3.2).

``POST /crm/upsert`` applies deterministic last-write-wins by
``(received_at, event_id)`` (D27) against ``sim.crm_records`` with
``UNIQUE(run_id, business_key)`` (D10); every attempt — including stale
rejections and duplicates — appends to ``sim.crm_audit_log`` in the same
transaction. ``GET /crm/{business_key}`` is the implementation read-back
path (B4). The service connects only as ``flowbench_sim``; it has no
access to ``bench`` or ``app`` schemas (B2).

Frozen semantics are documented in ``docs/operations/crm-simulator.md``.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import psycopg
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse
from flowbench.contract.version import CONTRACT_VERSION
from flowbench.logging import (
    configure_logging,
    correlate,
    derive_correlation_id,
    from_headers,
    get_logger,
)
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, ConfigDict, field_validator
from starlette.middleware.base import BaseHTTPMiddleware

from simulator.crm.service import (
    OPERATION_BY_DECISION,
    OUTCOME_BY_DECISION,
    AcceptedRow,
    Decision,
    FaultRule,
    decide,
)
from simulator.ingest import classify_crm_fault, parse_attempt_header

log = get_logger("crm-simulator")

_OPERATION = OPERATION_BY_DECISION
_OUTCOME = OUTCOME_BY_DECISION


class UpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_key: str
    event_id: str
    received_at: datetime
    record: dict[str, Any]

    @field_validator("received_at", mode="after")
    @classmethod
    def _require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("received_at must carry a UTC offset")
        return value.astimezone(UTC)


def _normalize_key(value: str) -> str:
    return value.strip().casefold()


def _hash_key(business_key: str) -> str:
    return hashlib.sha256(business_key.encode("utf-8")).hexdigest()[:12]


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class FaultRuleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fault_id: str
    scenario: str
    run_id: str | None = None
    event_id: str | None = None
    attempt: int | None = None
    delay_ms: int | None = None
    status_code: int | None = None
    expires_at: datetime | None = None


def _rule_dict(rule: FaultRule) -> dict[str, Any]:
    return {
        "fault_id": rule.fault_id,
        "scenario": rule.scenario,
        "run_id": rule.run_id,
        "event_id": rule.event_id,
        "attempt": rule.attempt,
        "delay_ms": rule.delay_ms,
        "status_code": rule.status_code,
        "expires_at": _iso(rule.expires_at) if rule.expires_at else None,
        "expired": rule.expired(),
    }


def create_app(dsn: str | None = None) -> FastAPI:
    """Build the CRM simulator app. ``dsn`` defaults to CRM_DATABASE_URL."""
    configure_logging(component="crm-simulator")
    resolved = dsn or os.environ.get("CRM_DATABASE_URL") or ""
    pool: ConnectionPool | None = (
        ConnectionPool(resolved, min_size=1, max_size=8, open=False) if resolved else None
    )
    app = FastAPI(title="FlowBench CRM Simulator", version="0.1.0")
    fault_rules: list[FaultRule] = []
    app.state.fault_rules = fault_rules
    app.state.fault_lock = threading.Lock()

    class _SimulatorLogMiddleware(BaseHTTPMiddleware):
        """Self-log every /crm call (source='crm') with observed duration.

        Rows are skipped when correlation headers are absent (the handler
        still enforces its own validation). Logging failures are swallowed
        into structured logs: evidence capture must never break CRM calls.
        """

        async def dispatch(self, request: Request, call_next: Any) -> Any:
            started = time.monotonic()
            response = await call_next(request)
            if pool is not None and request.url.path.startswith("/crm/"):
                duration_ms = (time.monotonic() - started) * 1000.0
                run_id = request.headers.get("x-flowbench-run-id", "").strip()
                event_id = request.headers.get("x-flowbench-event-id", "").strip()
                if run_id and event_id:
                    try:
                        correlation = request.headers.get(
                            "x-flowbench-correlation-id"
                        ) or derive_correlation_id(run_id, event_id)
                        with pool.connection() as conn, conn.cursor() as cur:
                            cur.execute(
                                """
                                INSERT INTO sim.simulator_request_log
                                    (run_id, event_id, execution_id, implementation,
                                     attempt, source, method, path, status_code,
                                     duration_ms, configured_latency_ms, fault,
                                     correlation_id, requested_at, source_uuid)
                                VALUES (%s, %s, %s, %s, %s, 'crm', %s, %s, %s,
                                        %s, NULL, %s, %s, now(), NULL)
                                """,
                                (
                                    run_id,
                                    event_id,
                                    request.headers.get("x-flowbench-execution-id"),
                                    request.headers.get("x-flowbench-implementation", "unknown"),
                                    parse_attempt_header(
                                        request.headers.get("x-flowbench-attempt")
                                    ),
                                    request.method,
                                    request.url.path,
                                    response.status_code,
                                    round(duration_ms, 3),
                                    classify_crm_fault(response.status_code),
                                    correlation,
                                ),
                            )
                    except Exception:
                        log.exception("crm.self_log_failed")
            return response

    if pool is not None:
        app.add_middleware(_SimulatorLogMiddleware)

    @app.on_event("startup")
    def _open_pool() -> None:
        if pool is not None and pool.closed:
            pool.open()

    @app.on_event("shutdown")
    def _close_pool() -> None:
        if pool is not None and not pool.closed:
            pool.close()

    @contextmanager
    def _conn() -> Iterator[psycopg.Connection[Any]]:
        if pool is None:
            raise RuntimeError("database_not_configured")
        with pool.connection() as conn:
            yield conn

    def _selected(cur: psycopg.Cursor[Any], run_id: str, business_key: str) -> AcceptedRow | None:
        cur.execute(
            """
            SELECT event_id, received_at, record_data FROM sim.crm_records
            WHERE run_id = %s AND business_key = %s FOR UPDATE
            """,
            (run_id, business_key),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return AcceptedRow(event_id=str(row[0]), received_at=row[1], record=dict(row[2]))

    @app.get("/health")
    def health() -> JSONResponse:
        if pool is None:
            return JSONResponse(
                status_code=503,
                content={"status": "error", "detail": "database_not_configured"},
            )
        try:
            with _conn() as conn:
                conn.execute("SELECT 1")
        except Exception:
            return JSONResponse(
                status_code=503, content={"status": "error", "detail": "database_down"}
            )
        return JSONResponse(
            content={
                "status": "ok",
                "service": "crm-simulator",
                "contract_version": CONTRACT_VERSION,
                "database": "ok",
            }
        )

    def _admin_guard(request: Request) -> JSONResponse | None:
        token = os.environ.get("CRM_ADMIN_TOKEN", "")
        if not token:
            return JSONResponse(status_code=503, content={"error": "admin_disabled"})
        if request.headers.get("x-admin-token") != token:
            return JSONResponse(status_code=401, content={"error": "unauthorized"})
        return None

    @app.post("/admin/faults")
    def arm_fault(rule: FaultRuleRequest, request: Request) -> JSONResponse:
        denied = _admin_guard(request)
        if denied is not None:
            return denied
        if rule.delay_ms is None and rule.status_code is None:
            return JSONResponse(
                status_code=422, content={"error": "fault_requires_delay_or_status"}
            )
        if rule.expires_at is not None:
            expires_at = rule.expires_at
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=UTC)
            if expires_at <= datetime.now(UTC):
                return JSONResponse(status_code=422, content={"error": "fault_already_expired"})
        fault_rule = FaultRule(
            fault_id=rule.fault_id,
            scenario=rule.scenario,
            run_id=rule.run_id,
            event_id=rule.event_id,
            attempt=rule.attempt,
            delay_ms=rule.delay_ms,
            status_code=rule.status_code,
            expires_at=rule.expires_at,
        )
        with app.state.fault_lock:
            if any(r.fault_id == fault_rule.fault_id for r in app.state.fault_rules):
                return JSONResponse(status_code=409, content={"error": "fault_exists"})
            app.state.fault_rules.append(fault_rule)
        return JSONResponse(status_code=201, content=_rule_dict(fault_rule))

    @app.get("/admin/faults")
    def list_faults(request: Request) -> JSONResponse:
        denied = _admin_guard(request)
        if denied is not None:
            return denied
        with app.state.fault_lock:
            rules = list(app.state.fault_rules)
        return JSONResponse(content={"faults": [_rule_dict(r) for r in rules]})

    @app.delete("/admin/faults")
    def clear_all_faults(request: Request) -> JSONResponse:
        """Clear every armed rule (run-start isolation / post-run cleanup)."""
        denied = _admin_guard(request)
        if denied is not None:
            return denied
        with app.state.fault_lock:
            cleared = len(app.state.fault_rules)
            app.state.fault_rules = []
        return JSONResponse(content={"cleared": cleared})

    @app.delete("/admin/faults/{fault_id}")
    def clear_fault(fault_id: str, request: Request) -> JSONResponse:
        denied = _admin_guard(request)
        if denied is not None:
            return denied
        with app.state.fault_lock:
            before = len(app.state.fault_rules)
            app.state.fault_rules = [r for r in app.state.fault_rules if r.fault_id != fault_id]
            removed = len(app.state.fault_rules) < before
        if not removed:
            return JSONResponse(status_code=404, content={"error": "fault_not_found"})
        return JSONResponse(status_code=204, content=None)

    @app.post("/crm/upsert")
    def upsert(
        payload: UpsertRequest,
        request: Request,
        run_id: str = Header(alias="X-FlowBench-Run-Id"),
        attempt: int = Header(default=1, alias="X-FlowBench-Attempt"),
    ) -> JSONResponse:
        business_key = _normalize_key(payload.business_key)
        event_id = payload.event_id.strip()
        if not business_key:
            return JSONResponse(status_code=422, content={"error": "invalid_business_key"})
        if not event_id:
            return JSONResponse(status_code=422, content={"error": "invalid_event_id"})
        if attempt < 1:
            return JSONResponse(status_code=422, content={"error": "invalid_attempt"})
        with app.state.fault_lock:
            matched = next(
                (r for r in app.state.fault_rules if r.matches(run_id, event_id, attempt)),
                None,
            )
        if matched is not None:
            if matched.delay_ms:
                time.sleep(matched.delay_ms / 1000.0)
            if matched.status_code is not None:
                log.info(
                    "crm.fault_injected",
                    fault_id=matched.fault_id,
                    scenario=matched.scenario,
                    business_key_hash=_hash_key(business_key),
                )
                return JSONResponse(
                    status_code=matched.status_code,
                    content={
                        "error": "injected_fault",
                        "fault_id": matched.fault_id,
                        "scenario": matched.scenario,
                    },
                )
        received_at = payload.received_at.astimezone(UTC)
        record = payload.record

        fields = from_headers(request.headers)
        fields["attempt"] = attempt
        with correlate(**fields):
            try:
                with _conn() as conn, conn.transaction(), conn.cursor() as cur:
                    existing = _selected(cur, run_id, business_key)
                    decision = decide(
                        existing,
                        event_id=event_id,
                        received_at=received_at,
                        record=record,
                    )
                    if decision is Decision.CREATE:
                        cur.execute(
                            """
                            INSERT INTO sim.crm_records
                                (run_id, business_key, event_id, record_data,
                                 received_at, accepted_event_id, accepted_received_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s)
                            """,
                            (
                                run_id,
                                business_key,
                                event_id,
                                Jsonb(record),
                                received_at,
                                event_id,
                                received_at,
                            ),
                        )
                        accepted = AcceptedRow(event_id, received_at, dict(record))
                    elif decision is Decision.UPDATE:
                        cur.execute(
                            """
                            UPDATE sim.crm_records
                            SET record_data = %s, event_id = %s, received_at = %s,
                                accepted_event_id = %s, accepted_received_at = %s,
                                updated_at = now()
                            WHERE run_id = %s AND business_key = %s
                            """,
                            (
                                Jsonb(record),
                                event_id,
                                received_at,
                                event_id,
                                received_at,
                                run_id,
                                business_key,
                            ),
                        )
                        accepted = AcceptedRow(event_id, received_at, dict(record))
                    else:
                        assert existing is not None
                        accepted = existing

                    cur.execute(
                        """
                        INSERT INTO sim.crm_audit_log
                            (run_id, business_key, event_id, operation, outcome,
                             attempt, request_payload, observed_state)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            run_id,
                            business_key,
                            event_id,
                            _OPERATION[decision],
                            _OUTCOME[decision],
                            attempt,
                            Jsonb(
                                {
                                    "business_key": business_key,
                                    "event_id": event_id,
                                    "received_at": _iso(received_at),
                                    "record": record,
                                }
                            ),
                            Jsonb(
                                {
                                    "event_id": accepted.event_id,
                                    "received_at": _iso(accepted.received_at),
                                    "record": accepted.record,
                                }
                            ),
                        ),
                    )
            except RuntimeError as exc:
                if str(exc) == "database_not_configured":
                    return JSONResponse(
                        status_code=503, content={"error": "database_not_configured"}
                    )
                raise
            except psycopg.Error:
                log.exception(
                    "crm.upsert.database_error", business_key_hash=_hash_key(business_key)
                )
                return JSONResponse(status_code=503, content={"error": "database_error"})

            log.info(
                "crm.upsert.decided",
                decision=decision.value,
                business_key_hash=_hash_key(business_key),
            )
            if decision in (Decision.STALE, Decision.CONFLICT):
                return JSONResponse(
                    status_code=409,
                    content={
                        "error": _OUTCOME[decision],
                        "business_key": business_key,
                        "accepted_event_id": accepted.event_id,
                        "accepted_received_at": _iso(accepted.received_at),
                    },
                )
            return JSONResponse(
                content={
                    "status": _OUTCOME[decision],
                    "business_key": business_key,
                    "event_id": accepted.event_id,
                    "received_at": _iso(accepted.received_at),
                }
            )

    @app.get("/crm/{business_key}")
    def read_back(business_key: str, request: Request, run_id: str) -> JSONResponse:
        key = _normalize_key(business_key)
        fields = from_headers(request.headers)
        with correlate(**fields):
            try:
                with _conn() as conn, conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT event_id, received_at, accepted_event_id,
                               accepted_received_at, record_data
                        FROM sim.crm_records
                        WHERE run_id = %s AND business_key = %s
                        """,
                        (run_id, key),
                    )
                    row = cur.fetchone()
            except RuntimeError as exc:
                if str(exc) == "database_not_configured":
                    return JSONResponse(
                        status_code=503, content={"error": "database_not_configured"}
                    )
                raise
            except psycopg.Error:
                log.exception("crm.read.database_error", business_key_hash=_hash_key(key))
                return JSONResponse(status_code=503, content={"error": "database_error"})
            if row is None:
                return JSONResponse(
                    status_code=404,
                    content={"error": "not_found", "business_key": key, "run_id": run_id},
                )
            return JSONResponse(
                content={
                    "run_id": run_id,
                    "business_key": key,
                    "event_id": str(row[0]),
                    "received_at": _iso(row[1]),
                    "accepted_event_id": str(row[2]),
                    "accepted_received_at": _iso(row[3]),
                    "record": dict(row[4]),
                }
            )

    return app


app = create_app()
