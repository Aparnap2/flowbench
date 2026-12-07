"""Integration tests for the fault engine: lifecycle + CRM hooks (task 3.5)."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from benchmark.fault_engine import (
    FaultActivation,
    FaultLifecycleError,
    arm_crm_fault,
    clear_crm_fault,
    list_crm_faults,
    load_scenario_registry,
    record_activation,
    record_clearance,
    record_observation,
)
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

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
NOW = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[tuple[str, str, str]]:
    name = f"flowbench_flt_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield name, role_dsn(ROLE_CONTROLLER, name), role_dsn(ROLE_SIM, name)
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _seed_run(conn: psycopg.Connection[Any], run_id: str) -> None:
    conn.execute(
        """
        INSERT INTO bench.benchmark_runs
            (run_id, benchmark_name, implementation, workload_seed,
             contract_version, dataset_hash)
        VALUES (%s, 'fault-test', 'python', 42, 'lead-crm/v1', 'hash')
        """,
        (run_id,),
    )


def test_lifecycle_activation_observation_clearance(
    scratch: tuple[str, str, str],
) -> None:
    _name, controller_dsn, _sim_dsn = scratch
    activation = FaultActivation(
        fault_id="fault-abc123",
        run_id="run-fault",
        scenario="crm-timeout",
        target_service="crm",
        expected_behavior="Idempotent retry converges.",
        parameters={"delay_ms": 5000, "failure_status": 504},
        event_id="evt-1",
        attempt=1,
    )
    with psycopg.connect(controller_dsn, autocommit=True) as conn:
        _seed_run(conn, "run-fault")
        assert record_activation(conn, activation, injection_time=NOW) is True
        # Idempotent re-activation.
        assert record_activation(conn, activation, injection_time=NOW) is False

        record_observation(conn, "run-fault", "fault-abc123", {"attempts": 1})
        record_clearance(
            conn,
            "run-fault",
            "fault-abc123",
            duration_seconds=5.25,
            observed={"client_timeout": True},
        )
        row = conn.execute(
            "SELECT fault_type, target_service, duration_seconds, observed_behavior "
            "FROM bench.fault_events WHERE run_id = 'run-fault'"
        ).fetchone()
        assert row is not None
        assert row[0] == "crm-timeout"
        assert row[1] == "crm"
        assert row[2] == 5.25
        assert row[3] == {"attempts": 1, "client_timeout": True}

        with pytest.raises(FaultLifecycleError):
            record_clearance(conn, "run-fault", "fault-missing", duration_seconds=1.0)


def _upsert(client: TestClient, run_id: str, attempt: int = 1) -> Any:
    return client.post(
        "/crm/upsert",
        headers={
            "X-FlowBench-Run-Id": run_id,
            "X-FlowBench-Event-Id": "evt-fault-1",
            "X-FlowBench-Attempt": str(attempt),
        },
        json={
            "business_key": "ada@analytical.example",
            "event_id": "evt-fault-1",
            "received_at": "2026-12-04T05:00:00Z",
            "record": {"v": 1},
        },
    )


def test_crm_fault_hooks_arm_fire_clear(
    scratch: tuple[str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, sim_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", "test-admin-token")
    with (
        TestClient(create_app(sim_dsn)) as client,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
    ):
        transport = client._transport
        # Wrong token -> 401 (engine client surfaces HTTPStatusError).
        with pytest.raises(httpx.HTTPStatusError) as raised:
            arm_crm_fault(
                "http://crm.test",
                "wrong-token",
                fault_id="fault-1",
                scenario="crm-timeout",
                status_code=504,
                transport=transport,
            )
        assert raised.value.response.status_code == 401

        armed = arm_crm_fault(
            "http://crm.test",
            "test-admin-token",
            fault_id="fault-1",
            scenario="crm-timeout",
            event_id="evt-fault-1",
            attempt=1,
            status_code=504,
            transport=transport,
        )
        assert armed["fault_id"] == "fault-1"
        assert len(list_crm_faults("http://crm.test", "test-admin-token", transport=transport)) == 1

        injected = _upsert(client, "run-hook", attempt=1)
        assert injected.status_code == 504
        assert injected.json()["error"] == "injected_fault"
        # No business write happened; middleware still logged the attempt.
        record_count = sim.execute("SELECT count(*) FROM sim.crm_records").fetchone()
        audit_count = sim.execute("SELECT count(*) FROM sim.crm_audit_log").fetchone()
        assert record_count is not None and record_count[0] == 0
        assert audit_count is not None and audit_count[0] == 0
        log_rows = sim.execute(
            "SELECT status_code, fault FROM sim.simulator_request_log WHERE run_id = 'run-hook'"
        ).fetchall()
        assert log_rows == [(504, "http_504")]

        # Attempt 2 is unaffected by the attempt-1 rule.
        assert _upsert(client, "run-hook", attempt=2).status_code == 200

        assert (
            clear_crm_fault("http://crm.test", "test-admin-token", "fault-1", transport=transport)
            is True
        )
        assert (
            clear_crm_fault("http://crm.test", "test-admin-token", "fault-1", transport=transport)
            is False
        )
        assert list_crm_faults("http://crm.test", "test-admin-token", transport=transport) == []


def test_crm_fault_delay_and_disabled_admin(
    scratch: tuple[str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, sim_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", "test-admin-token")
    with TestClient(create_app(sim_dsn)) as client:
        transport = client._transport
        arm_crm_fault(
            "http://crm.test",
            "test-admin-token",
            fault_id="fault-delay",
            scenario="crm-timeout",
            delay_ms=300,
            transport=transport,
        )
        started = time.monotonic()
        resp = _upsert(client, "run-delay")
        elapsed_ms = (time.monotonic() - started) * 1000.0
        assert resp.status_code == 200  # delay-only: write lands after delay
        assert elapsed_ms >= 300

    monkeypatch.delenv("CRM_ADMIN_TOKEN", raising=False)
    with TestClient(create_app(sim_dsn)) as client:
        resp = client.post(
            "/admin/faults",
            headers={"X-Admin-Token": "anything"},
            json={"fault_id": "fault-x", "scenario": "crm-timeout", "status_code": 503},
        )
        assert resp.status_code == 503
        assert resp.json()["error"] == "admin_disabled"


def test_live_persistent_outage_env_always_fails() -> None:
    if shutil.which("docker") is None:
        pytest.skip("docker unavailable")
    env_file = REPO_ROOT / "mockoon" / "environments" / "persistent-outage.json"
    name = f"spike-persist-{uuid.uuid4().hex[:6]}"
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "-p",
            "18099:8080",
            "-v",
            f"{env_file}:/data/env.json:ro",
            "mockoon/cli:9.11.0",
            "-d",
            "/data/env.json",
            "-p",
            "8080",
        ],
        check=True,
        capture_output=True,
        timeout=120,
    )
    try:
        statuses = []
        for _ in range(20):
            try:
                resp = httpx.get(
                    "http://127.0.0.1:18099/enrich/acme.example",
                    headers={
                        "X-FlowBench-Run-Id": "run-persist",
                        "X-FlowBench-Event-Id": "evt-p",
                        "X-FlowBench-Attempt": "3",
                    },
                    timeout=5.0,
                )
                statuses.append(resp.status_code)
                break
            except httpx.HTTPError:
                time.sleep(0.5)
        assert statuses == [503]  # attempt 3 still fails: persistent
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60)


def test_registry_matches_scenario_kinds() -> None:
    from flowbench.contract import ScenarioKind

    registry = load_scenario_registry()
    assert set(registry) == {kind.value for kind in ScenarioKind}
