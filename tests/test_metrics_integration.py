"""Integration tests for Prometheus metrics (task 5.5).

Two things are proven here, and the second is the point:

1. a scrape works from the composed app and the bare ingestion app;
2. the scraped values reconcile with durable state — worker completions per
   status equal the receipt table's terminal counts, and adapter attempts equal
   the number of calls the enrichment double actually observed.

Metrics that merely exist are not evidence; metrics that agree with the
database are.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Iterator, Mapping

import psycopg
import pytest
from fastapi.testclient import TestClient
from flowbench.config import load_profile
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
    ClaimedReceipt,
    IngestionSettings,
    PostgresReceiptStore,
    ProcessResult,
    ReceiptWorker,
    create_app,
)
from implementations.python.metrics import Metrics
from implementations.python.workflow import create_workflow_app
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from tests.helpers.prometheus import value
from tests.helpers.workflow_harness import Scratch
from tests.helpers.workflow_harness import claim as _claim
from tests.helpers.workflow_harness import event as _event
from tests.helpers.workflow_harness import pipeline as _pipeline

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
RUN_ID = "run-metrics"


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[Scratch]:
    name = f"flowbench_met_{uuid.uuid4().hex[:10]}"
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


def _settings(*, max_attempts: int = 3) -> IngestionSettings:
    return IngestionSettings(
        worker_count=1,
        lease_seconds=30.0,
        poll_interval_seconds=0.05,
        max_attempts=max_attempts,
    )


def _headers(run_id: str = RUN_ID) -> dict[str, str]:
    return {"X-FlowBench-Run-Id": run_id, "X-FlowBench-Implementation": "python"}


def _terminal_counts(scratch: Scratch) -> dict[str, int]:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        rows = conn.execute(
            """
            SELECT terminal_status, count(*) AS total
            FROM app.ingest_receipts
            WHERE run_id = %s AND terminal_status IS NOT NULL
            GROUP BY terminal_status
            """,
            (RUN_ID,),
        ).fetchall()
    return {str(row["terminal_status"]): int(row["total"]) for row in rows}


def _wait_terminal_count(scratch: Scratch, expected: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if sum(_terminal_counts(scratch).values()) >= expected:
            return
        time.sleep(0.05)
    raise AssertionError("receipts did not all reach a terminal state")


def test_ingest_metrics_match_http_outcomes(scratch: Scratch) -> None:
    metrics = Metrics()
    app = create_app(dsn=scratch.app_dsn, settings=_settings(), metrics=metrics)

    with TestClient(app) as client:
        assert client.post("/webhook/lead", json=_event(), headers=_headers()).status_code == 202
        # Same identity and payload: a duplicate delivery, not new work.
        assert client.post("/webhook/lead", json=_event(), headers=_headers()).status_code == 202
        conflict = client.post("/webhook/lead", json=_event(first_name="Grace"), headers=_headers())
        assert conflict.status_code == 409
        invalid = client.post(
            "/webhook/lead", json=_event(email="not-an-email"), headers=_headers()
        )
        assert invalid.status_code == 422
        assert client.post("/webhook/lead", json=_event()).status_code == 400

        response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    body = response.content
    assert value(body, "flowbench_ingest_requests_total", run_id=RUN_ID, result="accepted") == 1
    assert value(body, "flowbench_ingest_requests_total", run_id=RUN_ID, result="duplicate") == 1
    assert value(body, "flowbench_ingest_requests_total", run_id=RUN_ID, result="conflict") == 1
    assert value(body, "flowbench_ingest_requests_total", run_id=RUN_ID, result="rejected") == 1
    # A delivery with no run id cannot be attributed to the run.
    assert value(body, "flowbench_ingest_requests_total", run_id="", result="rejected") == 1


def test_worker_metrics_reconcile_with_the_receipt_table(scratch: Scratch) -> None:
    metrics = Metrics()
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    outcomes = {
        "evt-801": ProcessResult.SUCCESS,
        "evt-802": ProcessResult.FAILED,
        "evt-803": ProcessResult.RETRY,
    }
    try:
        for index, event_id in enumerate(outcomes, start=1):
            event = _event(
                event_id=event_id,
                email=f"lead{index}@example.com",
                company_domain=f"lead{index}.example",
            )
            accepted = store.accept(
                run_id=RUN_ID,
                event_id=event_id,
                implementation="python",
                payload_hash=f"hash-{event_id}",
                payload_json=json.dumps(event),
                correlation_id=f"{RUN_ID}:{event_id}",
            )
            assert accepted.outcome == "accepted"

        def handler(claim: ClaimedReceipt) -> ProcessResult:
            return outcomes[claim.event_id]

        worker = ReceiptWorker(store, handler, _settings(max_attempts=1), metrics=metrics)
        worker.start()
        try:
            _wait_terminal_count(scratch, expected=3)
        finally:
            worker.stop()
    finally:
        pool.close()

    body = metrics.render()
    counts = _terminal_counts(scratch)
    assert counts == {"success": 1, "failed": 1, "escalated": 1}
    for status, expected in counts.items():
        assert (
            value(body, "flowbench_worker_completions_total", run_id=RUN_ID, status=status)
            == expected
        ), status
    assert value(body, "flowbench_worker_claims_total", run_id=RUN_ID) == 3
    assert value(body, "flowbench_worker_completions_total", run_id=RUN_ID) == 3
    assert value(body, "flowbench_worker_in_flight", run_id=RUN_ID) == 0


def test_adapter_metrics_reconcile_with_observed_calls(scratch: Scratch) -> None:
    metrics = Metrics()
    pipeline_scratch = Scratch(
        name=scratch.name,
        admin_dsn=scratch.admin_dsn,
        app_dsn=scratch.app_dsn,
        sim_dsn=scratch.sim_dsn,
    )
    with _pipeline(pipeline_scratch, failures={1: 503}, metrics=metrics) as harness:
        assert harness.processor(_claim(_event())) is ProcessResult.SUCCESS

        body = harness.metrics.render()
        observed = len(harness.enrichment_calls)

    assert observed == 2
    assert value(body, "flowbench_adapter_attempts_total", adapter="enrichment") == observed, (
        "enrichment attempts must equal the calls the simulator observed"
    )
    assert value(body, "flowbench_adapter_attempts_total", adapter="crm") == 1
    assert value(body, "flowbench_adapter_failures_total", adapter="enrichment") == 0
    assert value(body, "flowbench_adapter_call_seconds_count", adapter="enrichment") == 1


def test_permanent_adapter_failure_is_counted_by_kind(scratch: Scratch) -> None:
    metrics = Metrics()
    pipeline_scratch = Scratch(
        name=scratch.name,
        admin_dsn=scratch.admin_dsn,
        app_dsn=scratch.app_dsn,
        sim_dsn=scratch.sim_dsn,
    )
    with _pipeline(pipeline_scratch, failures={1: 401}, metrics=metrics) as harness:
        assert harness.processor(_claim(_event())) is ProcessResult.ESCALATED

        body = harness.metrics.render()
        observed = len(harness.enrichment_calls)

    assert observed == 1
    assert value(body, "flowbench_adapter_attempts_total", adapter="enrichment") == 1
    assert (
        value(
            body,
            "flowbench_adapter_failures_total",
            adapter="enrichment",
            kind="unauthorized",
        )
        == 1
    )


def test_composed_app_scrapes_and_reports_its_startup_sweep(scratch: Scratch) -> None:
    metrics = Metrics()
    app = create_workflow_app(
        dsn=scratch.app_dsn,
        profile=load_profile("small"),
        settings=_settings(),
        metrics=metrics,
    )

    with TestClient(app) as client:
        response = client.get("/metrics")

    assert response.status_code == 200
    body = response.content
    assert value(body, "flowbench_recovery_sweeps_total") == 1
    assert value(body, "flowbench_recovery_open_receipts") == 0
    for family in (
        "flowbench_ingest_requests_total",
        "flowbench_worker_claims_total",
        "flowbench_adapter_attempts_total",
    ):
        assert f"# HELP {family}".encode() in body


def test_metrics_survive_a_rejected_request_without_run_id(scratch: Scratch) -> None:
    metrics = Metrics()
    app = create_app(dsn=scratch.app_dsn, settings=_settings(), metrics=metrics)
    with TestClient(app) as client:
        response = client.post("/webhook/lead", json=_event())
        assert response.status_code == 400
        body = client.get("/metrics").content

    assert value(body, "flowbench_ingest_requests_total", run_id="", result="rejected") == 1


def test_adapter_metrics_are_attributed_to_the_claim_run(scratch: Scratch) -> None:
    metrics = Metrics()
    pipeline_scratch = Scratch(
        name=scratch.name,
        admin_dsn=scratch.admin_dsn,
        app_dsn=scratch.app_dsn,
        sim_dsn=scratch.sim_dsn,
    )
    with _pipeline(pipeline_scratch, metrics=metrics) as harness:
        payload: Mapping[str, object] = _event()
        assert harness.processor(_claim(payload, run_id=RUN_ID)) is ProcessResult.SUCCESS
        body = harness.metrics.render()

    assert value(body, "flowbench_adapter_attempts_total", run_id=RUN_ID, adapter="enrichment") == 1
