"""Integration: ingestion completeness/idempotency + CRM self-logging (3.4).

Mockoon-side checks need the live compose service and skip gracefully when
it is down. Counts are scoped by a unique run_id, so unrelated traffic
(healthchecks, earlier probes) cannot skew assertions.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from flowbench.db import (
    ROLE_CONTROLLER,
    ROLE_PASSWORD_ENV,
    ROLE_SIM,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    reset_env_cache,
    role_dsn,
)
from psycopg import sql
from simulator.crm import create_app
from simulator.ingest import (
    fetch_mockoon_transactions,
    ingest_transactions,
    load_configured_latencies,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[str]:
    name = f"flowbench_ing_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield name
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


@pytest.fixture(scope="module")
def mockoon_base() -> str:
    reset_env_cache()
    ensure_env_loaded()
    port = os.environ.get("MOCKOON_PORT", "18080")
    base = f"http://127.0.0.1:{port}"
    try:
        httpx.get(f"{base}/enrich/acme.example", timeout=3.0)
    except httpx.HTTPError:
        pytest.skip(f"mockoon not reachable at {base}")
    return base


def _count(conn: psycopg.Connection[Any], run_id: str) -> int:
    row = conn.execute(
        "SELECT count(*) FROM sim.simulator_request_log WHERE run_id = %s",
        (run_id,),
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_ingestion_is_complete_and_idempotent(scratch: str, mockoon_base: str) -> None:
    run_id = f"ingest-{uuid.uuid4().hex[:8]}"
    headers = {
        "X-FlowBench-Run-Id": run_id,
        "X-FlowBench-Event-Id": "evt-ingest-1",
        "X-FlowBench-Implementation": "python",
    }
    with httpx.Client(base_url=mockoon_base, timeout=15.0) as client:
        # Seven benchmark requests; Mockoon also logs the unknown-domain 404.
        client.get("/enrich/acme.example", headers={**headers, "X-FlowBench-Attempt": "1"})
        client.get("/enrich/acme.example", headers={**headers, "X-FlowBench-Attempt": "2"})
        client.get(
            "/enrich/acme.example",
            headers={
                **headers,
                "X-FlowBench-Attempt": "1",
                "X-FlowBench-Scenario": "rate-limit-spike",
            },
        )
        client.get(
            "/enrich/acme.example",
            headers={
                **headers,
                "X-FlowBench-Attempt": "1",
                "X-FlowBench-Scenario": "malformed-spike",
            },
        )
        client.get(
            "/enrich/acme.example",
            headers={
                **headers,
                "X-FlowBench-Attempt": "1",
                "X-FlowBench-Scenario": "slow-spike",
            },
        )
        client.get(
            "/enrich/competitor.example",
            headers={**headers, "X-FlowBench-Attempt": "1"},
        )
        assert client.get("/enrich/unknown-domain.example", headers=headers).status_code == 404

    token = os.environ.get("MOCKOON_ADMIN_API_TOKEN", "flowbench-local-admin-token")
    entries = fetch_mockoon_transactions(mockoon_base, token)
    latencies = load_configured_latencies([REPO_ROOT / "mockoon" / "environments" / "none.json"])

    controller_dsn = role_dsn(ROLE_CONTROLLER, scratch)
    with psycopg.connect(controller_dsn, autocommit=True) as conn:
        first = ingest_transactions(conn, entries, latencies)
        assert _count(conn, run_id) == 7
        assert first.inserted >= 7  # includes this run under its own id

        rows = conn.execute(
            """
            SELECT attempt, status_code, configured_latency_ms, fault, duration_ms
            FROM sim.simulator_request_log WHERE run_id = %s ORDER BY request_id
            """,
            (run_id,),
        ).fetchall()
        assert {r[1] for r in rows} == {200, 404, 429}
        assert any(r[2] == 1500 for r in rows)  # slow-spike configured latency
        assert any(r[3] == "malformed_response" for r in rows)
        assert all(r[4] is None for r in rows)  # Mockoon exposes no duration

        second = ingest_transactions(conn, entries, latencies)
        assert second.inserted == 0
        assert _count(conn, run_id) == 7  # unchanged: idempotent


def test_crm_middleware_self_logs(scratch: str) -> None:
    run_id = f"crm-log-{uuid.uuid4().hex[:8]}"
    sim_dsn = role_dsn(ROLE_SIM, scratch)
    with (
        TestClient(create_app(sim_dsn)) as client,
        psycopg.connect(sim_dsn, autocommit=True) as conn,
    ):
        headers = {
            "X-FlowBench-Run-Id": run_id,
            "X-FlowBench-Event-Id": "evt-crm-log",
            "X-FlowBench-Attempt": "2",
            "X-FlowBench-Execution-Id": "exec-9",
            "X-FlowBench-Implementation": "python",
        }
        created = client.post(
            "/crm/upsert",
            headers=headers,
            json={
                "business_key": "ada@analytical.example",
                "event_id": "evt-crm-log",
                "received_at": "2026-12-04T05:00:00Z",
                "record": {"v": 1},
            },
        )
        assert created.status_code == 200
        readback = client.get(
            "/crm/ada@analytical.example",
            params={"run_id": run_id},
            headers=headers,
        )
        assert readback.status_code == 200

        rows = conn.execute(
            """
            SELECT method, status_code, duration_ms, configured_latency_ms,
                   attempt, execution_id, fault
            FROM sim.simulator_request_log
            WHERE run_id = %s AND source = 'crm' ORDER BY request_id
            """,
            (run_id,),
        ).fetchall()
        assert len(rows) == 2
        assert rows[0][0] == "POST" and rows[0][1] == 200
        assert rows[0][2] is not None and rows[0][3] is None  # observed, not configured
        assert rows[0][4] == 2 and rows[0][5] == "exec-9"
        assert rows[1][0] == "GET"
