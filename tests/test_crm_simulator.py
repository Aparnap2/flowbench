"""Integration tests for the stateful CRM simulator (task 3.2).

Real PostgreSQL scratch database, app connecting as ``flowbench_sim``,
HTTP via FastAPI TestClient. Covers create/update, stale rejection,
idempotent duplicates, conflicting duplicates, tie-breaks, run isolation,
and that every attempt lands in the audit log without changing
authoritative state when it should not.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient
from flowbench.db import (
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

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
KEY = "ada@analytical.example"


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[tuple[str, str]]:
    name = f"flowbench_crm_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield name, role_dsn(ROLE_SIM, name)
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _upsert(
    client: TestClient,
    *,
    run_id: str = "run-1",
    key: str = KEY,
    event_id: str = "evt-1",
    received_at: str = "2026-12-04T05:00:00Z",
    record: dict[str, Any] | None = None,
    attempt: int = 1,
) -> Any:
    return client.post(
        "/crm/upsert",
        headers={
            "X-FlowBench-Run-Id": run_id,
            "X-FlowBench-Event-Id": event_id,
            "X-FlowBench-Attempt": str(attempt),
        },
        json={
            "business_key": key,
            "event_id": event_id,
            "received_at": received_at,
            "record": record if record is not None else {"company_size": "mid"},
        },
    )


def _audit(conn: psycopg.Connection[Any], run_id: str = "run-1") -> list[tuple[Any, ...]]:
    rows = conn.execute(
        "SELECT operation, outcome, event_id, attempt FROM sim.crm_audit_log "
        "WHERE run_id = %s ORDER BY audit_id",
        (run_id,),
    ).fetchall()
    return [tuple(r) for r in rows]


def test_health_and_create_readback(scratch: tuple[str, str]) -> None:
    _name, sim_dsn = scratch
    with TestClient(create_app(sim_dsn)) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["database"] == "ok"

        created = _upsert(client)
        assert created.status_code == 200
        assert created.json()["status"] == "created"

        readback = client.get(f"/crm/{KEY}", params={"run_id": "run-1"})
        assert readback.status_code == 200
        body = readback.json()
        assert body["record"] == {"company_size": "mid"}
        assert body["accepted_event_id"] == "evt-1"

        missing = client.get("/crm/nobody@example.com", params={"run_id": "run-1"})
        assert missing.status_code == 404


def test_update_stale_duplicate_and_conflict(scratch: tuple[str, str]) -> None:
    name, sim_dsn = scratch
    with (
        TestClient(create_app(sim_dsn)) as client,
        psycopg.connect(sim_dsn, autocommit=True) as conn,
    ):
        assert _upsert(client, record={"v": 1}).json()["status"] == "created"

        # Later received_at wins (arrival order irrelevant: send stale first).
        stale = _upsert(
            client,
            event_id="evt-0",
            received_at="2026-12-04T04:00:00Z",
            record={"v": 0},
        )
        assert stale.status_code == 409
        assert stale.json()["error"] == "stale_write"

        updated = _upsert(
            client,
            event_id="evt-2",
            received_at="2026-12-04T06:00:00Z",
            record={"v": 2},
        )
        assert updated.status_code == 200
        assert updated.json()["status"] == "updated"

        # Exact redelivery of the accepted write is an idempotent duplicate.
        duplicate = _upsert(
            client,
            event_id="evt-2",
            received_at="2026-12-04T06:00:00Z",
            record={"v": 2},
            attempt=2,
        )
        assert duplicate.status_code == 200
        assert duplicate.json()["status"] == "duplicate"

        # Same event identity, different payload: conflicting duplicate.
        conflict = _upsert(
            client,
            event_id="evt-2",
            received_at="2026-12-04T06:00:00Z",
            record={"v": 999},
        )
        assert conflict.status_code == 409
        assert conflict.json()["error"] == "conflicting_duplicate"

        readback = client.get(f"/crm/{KEY}", params={"run_id": "run-1"})
        assert readback.json()["record"] == {"v": 2}
        assert readback.json()["accepted_event_id"] == "evt-2"

        rows = conn.execute("SELECT count(*) FROM sim.crm_records").fetchone()
        assert rows is not None and rows[0] == 1
        assert _audit(conn) == [
            ("create", "created", "evt-1", 1),
            ("reject", "stale_write", "evt-0", 1),
            ("update", "updated", "evt-2", 1),
            ("duplicate", "duplicate", "evt-2", 2),
            ("reject", "conflicting_duplicate", "evt-2", 1),
        ]
        _ = name


def test_tie_break_and_run_isolation(scratch: tuple[str, str]) -> None:
    _name, sim_dsn = scratch
    with (
        TestClient(create_app(sim_dsn)) as client,
        psycopg.connect(sim_dsn, autocommit=True) as conn,
    ):
        _upsert(client, event_id="evt-1", record={"v": 1})
        # Same received_at: greater event_id wins, smaller is stale.
        assert _upsert(client, event_id="evt-2", record={"v": 2}).json()["status"] == "updated"
        assert _upsert(client, event_id="evt-0", record={"v": 0}).status_code == 409

        # Wrong key -> separate row; other run -> fully isolated.
        _upsert(client, key="other@example.com", event_id="evt-9", record={"v": 9})
        _upsert(client, run_id="run-2", event_id="evt-1", record={"v": 1})

        rows = conn.execute(
            "SELECT run_id, business_key, count(*) FROM sim.crm_records "
            "GROUP BY run_id, business_key ORDER BY run_id, business_key"
        ).fetchall()
        assert [tuple(r) for r in rows] == [
            ("run-1", KEY, 1),
            ("run-1", "other@example.com", 1),
            ("run-2", KEY, 1),
        ]
        isolated = client.get(f"/crm/{KEY}", params={"run_id": "run-2"})
        assert isolated.json()["record"] == {"v": 1}


def test_header_and_timestamp_validation(scratch: tuple[str, str]) -> None:
    _name, sim_dsn = scratch
    with TestClient(create_app(sim_dsn)) as client:
        no_run = client.post(
            "/crm/upsert",
            headers={"X-FlowBench-Event-Id": "evt-1"},
            json={
                "business_key": KEY,
                "event_id": "evt-1",
                "received_at": "2026-12-04T05:00:00Z",
                "record": {},
            },
        )
        assert no_run.status_code == 422

        naive = _upsert(client, received_at="2026-12-04T05:00:00")
        assert naive.status_code == 422

        no_query = client.get(f"/crm/{KEY}")
        assert no_query.status_code == 422
