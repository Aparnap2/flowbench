"""Integration tests for the Python workflow pipeline (task 5.3).

Real PostgreSQL scratch database, the real stateful CRM simulator app (with its
own lifespan), and an HTTP-boundary enrichment double that follows the frozen
Mockoon contract. No container and no live network is required, so the suite
runs in CI where only PostgreSQL is provisioned.

Covered claims:

* a validated event is enriched, qualified by the frozen rule, and written
  through the CRM API with the exact record the independent oracle expects;
* the durable receipt reaches a terminal state only through the real worker;
* transient enrichment failures recover inside the bounded budget and the
  attempt window is visible to the simulator;
* exhausted or permanently rejected enrichment writes the degraded row and
  escalates rather than reporting a verified outcome;
* a CRM transport failure asks the worker for a bounded retry and never
  fabricates a terminal success;
* repeat leads converge on CRM last-write-wins, and a conflicting duplicate is
  surfaced as a failure, not as success;
* concurrent duplicate deliveries produce exactly one business effect.
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import psycopg
import pytest
from flowbench.contract import base_expected_outcome, parse_lead_event
from flowbench.db import (
    ROLE_APP,
    ROLE_PASSWORD_ENV,
    ROLE_SIM,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    reset_env_cache,
    role_dsn,
)
from implementations.python.ingestion import (
    IngestionService,
    IngestionSettings,
    PostgresReceiptStore,
    ProcessResult,
    ReceiptWorker,
)
from psycopg import sql
from psycopg.rows import dict_row

from tests.helpers.workflow_harness import CATALOGUE, EVENT_ID, RUN_ID, Scratch
from tests.helpers.workflow_harness import claim as _claim
from tests.helpers.workflow_harness import event as _event
from tests.helpers.workflow_harness import pipeline as _pipeline

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[Scratch]:
    name = f"flowbench_wf_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield Scratch(
            name=name,
            admin_dsn=dsn,
            app_dsn=role_dsn(ROLE_APP, name),
            sim_dsn=role_dsn(ROLE_SIM, name),
        )
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _crm_row(scratch: Scratch, business_key: str = "ada@example.com") -> dict[str, Any] | None:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT business_key, event_id, accepted_event_id, accepted_received_at,
                   record_data
            FROM sim.crm_records
            WHERE run_id = %s AND business_key = %s
            """,
            (RUN_ID, business_key),
        ).fetchone()


def _audit(scratch: Scratch) -> list[dict[str, Any]]:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT event_id, operation, outcome, attempt
            FROM sim.crm_audit_log
            WHERE run_id = %s ORDER BY audit_id
            """,
            (RUN_ID,),
        ).fetchall()


def _execution_records(scratch: Scratch) -> list[dict[str, Any]]:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT event_id, attempt_number, status, error_class, recovery_action,
                   started_at, completed_at
            FROM app.execution_records
            WHERE run_id = %s ORDER BY started_at, attempt_number
            """,
            (RUN_ID,),
        ).fetchall()


def _assert_matches_oracle(
    row: Mapping[str, Any], event: Mapping[str, object], enrichment: Mapping[str, object] | None
) -> None:
    from flowbench.contract import parse_enrichment

    parsed = parse_lead_event(event)
    parsed_enrichment = parse_enrichment(enrichment) if enrichment is not None else None
    expected = base_expected_outcome(parsed, parsed_enrichment).crm_record
    assert expected is not None
    record = row["record_data"]
    assert isinstance(record, dict)
    for field in (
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
    ):
        assert record[field] == getattr(expected, field), field


def _wait_terminal(scratch: Scratch, event_id: str, timeout: float = 20.0) -> str | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with psycopg.connect(scratch.admin_dsn) as conn:
            row = conn.execute(
                "SELECT terminal_status FROM app.ingest_receipts WHERE run_id = %s AND event_id = %s",
                (RUN_ID, event_id),
            ).fetchone()
        if row is not None and row[0] is not None:
            return str(row[0])
        time.sleep(0.05)
    raise AssertionError("receipt did not reach a terminal state")


def test_worker_pipeline_writes_the_verified_crm_row(scratch: Scratch) -> None:
    with _pipeline(scratch) as harness:
        store = PostgresReceiptStore(harness.pool)
        service = IngestionService(store, IngestionSettings())
        worker = ReceiptWorker(
            store,
            harness.processor,
            IngestionSettings(
                worker_count=1,
                lease_seconds=30.0,
                poll_interval_seconds=0.05,
                max_attempts=3,
            ),
        )
        harness.processor.start()
        worker.start()
        try:
            accepted = service.accept(
                _event(),
                run_id=RUN_ID,
                implementation="python",
                correlation_id=None,
            )
            assert accepted.outcome == "accepted"
            assert _wait_terminal(scratch, EVENT_ID) == "success"
        finally:
            worker.stop()

        row = _crm_row(scratch)
        assert row is not None
        assert row["accepted_event_id"] == EVENT_ID
        _assert_matches_oracle(row, _event(), CATALOGUE["acme.example"])

        audit = _audit(scratch)
        assert [entry["outcome"] for entry in audit] == ["created"]

        executions = _execution_records(scratch)
        assert len(executions) == 1
        assert executions[0]["status"] == "success"
        assert executions[0]["attempt_number"] == 1
        assert executions[0]["error_class"] is None

        assert harness.enrichment_calls == [
            ("acme.example", 1, f"{RUN_ID}:{EVENT_ID}"),
        ]


def test_worker_pipeline_escalates_the_receipt_for_degraded_enrichment(
    scratch: Scratch,
) -> None:
    with _pipeline(scratch, failures={1: 503, 2: 503, 3: 503}) as harness:
        store = PostgresReceiptStore(harness.pool)
        service = IngestionService(store, IngestionSettings())
        worker = ReceiptWorker(
            store,
            harness.processor,
            IngestionSettings(
                worker_count=1,
                lease_seconds=30.0,
                poll_interval_seconds=0.05,
                max_attempts=3,
            ),
        )
        harness.processor.start()
        worker.start()
        try:
            service.accept(_event(), run_id=RUN_ID, implementation="python", correlation_id=None)
            assert _wait_terminal(scratch, EVENT_ID) == "escalated"
        finally:
            worker.stop()

        row = _crm_row(scratch)
        assert row is not None
        _assert_matches_oracle(row, _event(), None)


def test_transient_enrichment_failure_recovers_inside_the_attempt_window(
    scratch: Scratch,
) -> None:
    with _pipeline(scratch, failures={1: 503}) as harness:
        result = harness.processor(_claim(_event()))

        assert result is ProcessResult.SUCCESS
        assert [call[1] for call in harness.enrichment_calls] == [1, 2]
        row = _crm_row(scratch)
        assert row is not None
        _assert_matches_oracle(row, _event(), CATALOGUE["acme.example"])
        executions = _execution_records(scratch)
        assert executions[0]["status"] == "success"


def test_exhausted_enrichment_budget_escalates_the_degraded_row(scratch: Scratch) -> None:
    with _pipeline(scratch, failures={1: 503, 2: 503, 3: 503}) as harness:
        result = harness.processor(_claim(_event()))

        assert result is ProcessResult.ESCALATED
        assert [call[1] for call in harness.enrichment_calls] == [1, 2, 3]
        row = _crm_row(scratch)
        assert row is not None
        _assert_matches_oracle(row, _event(), None)
        executions = _execution_records(scratch)
        assert executions[0]["status"] == "escalated"
        assert str(executions[0]["error_class"]).startswith("enrichment:retries_exhausted")


def test_permanent_enrichment_rejection_escalates_without_retrying(scratch: Scratch) -> None:
    with _pipeline(scratch, failures={1: 401}) as harness:
        result = harness.processor(_claim(_event()))

        assert result is ProcessResult.ESCALATED
        assert [call[1] for call in harness.enrichment_calls] == [1]
        row = _crm_row(scratch)
        assert row is not None
        _assert_matches_oracle(row, _event(), None)
        executions = _execution_records(scratch)
        assert executions[0]["status"] == "escalated"
        assert str(executions[0]["error_class"]).startswith("enrichment:permanent_failure")


def test_crm_transport_failure_requests_a_bounded_worker_retry(scratch: Scratch) -> None:
    with _pipeline(scratch, crm_reachable=False) as harness:
        result = harness.processor(_claim(_event()))

        assert result is ProcessResult.RETRY
        assert len(harness.enrichment_calls) == 1
        assert _crm_row(scratch) is None
        executions = _execution_records(scratch)
        assert executions[0]["status"] == "retry"
        assert str(executions[0]["error_class"]).startswith("crm:retries_exhausted")


def test_competitor_industry_is_not_qualified_but_still_verified(scratch: Scratch) -> None:
    event = _event(
        email="grace@competitor.example",
        company_domain="competitor.example",
        event_id="evt-502",
    )
    with _pipeline(scratch) as harness:
        result = harness.processor(_claim(event))

        assert result is ProcessResult.SUCCESS
        row = _crm_row(scratch, "grace@competitor.example")
        assert row is not None
        _assert_matches_oracle(row, event, CATALOGUE["competitor.example"])
        record = row["record_data"]
        assert isinstance(record, dict)
        assert record["qualification_status"] == "not_qualified"


def test_repeat_lead_converges_on_the_later_business_time(scratch: Scratch) -> None:
    newer = _event(
        event_id="evt-600",
        received_at="2026-12-07T12:00:00Z",
        company_name="Analytical Engines (New)",
    )
    older = _event(
        event_id="evt-599",
        received_at="2026-12-07T10:00:00Z",
        company_name="Analytical Engines (Old)",
    )
    with _pipeline(scratch) as harness:
        assert harness.processor(_claim(newer)) is ProcessResult.SUCCESS
        assert harness.processor(_claim(older)) is ProcessResult.SUCCESS

        row = _crm_row(scratch)
        assert row is not None
        assert row["accepted_event_id"] == "evt-600"
        record = row["record_data"]
        assert isinstance(record, dict)
        assert record["company_name"] == "Analytical Engines (New)"

        audit = _audit(scratch)
        assert [entry["outcome"] for entry in audit] == ["created", "stale_write"]
        executions = {entry["event_id"]: entry for entry in _execution_records(scratch)}
        assert set(executions) == {"evt-599", "evt-600"}
        assert executions["evt-600"]["status"] == "success"
        assert executions["evt-599"]["recovery_action"] == "stale_write"


def test_conflicting_duplicate_is_not_reported_as_success(scratch: Scratch) -> None:
    first = _event()
    conflicting = _event(first_name="Grace")
    with _pipeline(scratch) as harness:
        assert harness.processor(_claim(first)) is ProcessResult.SUCCESS
        # A second generation carrying different content for the same identity
        # is the one state the CRM must reject rather than silently accept.
        assert harness.processor(_claim(conflicting, attempt=2)) is ProcessResult.FAILED

        row = _crm_row(scratch)
        assert row is not None
        record = row["record_data"]
        assert isinstance(record, dict)
        assert record["first_name"] == "Ada"

        executions = _execution_records(scratch)
        assert [entry["status"] for entry in executions] == ["success", "failed"]
        assert executions[0]["error_class"] is None
        assert executions[1]["error_class"] == "crm:conflicting_duplicate"


def test_concurrent_duplicate_delivery_produces_one_business_effect(
    scratch: Scratch,
) -> None:
    with _pipeline(scratch) as harness:
        claims = [_claim(_event(), attempt=1), _claim(_event(), attempt=2)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(harness.processor, claims))

        assert results == [ProcessResult.SUCCESS, ProcessResult.SUCCESS]
        row = _crm_row(scratch)
        assert row is not None
        _assert_matches_oracle(row, _event(), CATALOGUE["acme.example"])
        audit = _audit(scratch)
        assert sorted(entry["outcome"] for entry in audit) == ["created", "duplicate"]
        assert len(_execution_records(scratch)) == 2
