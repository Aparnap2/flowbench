"""Integration tests for durable ingestion and lease-fenced recovery (5.1).

Real PostgreSQL scratch database, the app role for receipt writes, and real
subprocesses for the two crash modes: API death after the receipt commits, and
worker death after a claim but before a business effect.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from flowbench.db import (
    ROLE_APP,
    ROLE_PASSWORD_ENV,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    reset_env_cache,
    role_dsn,
)
from implementations.python.ingestion import (
    ClaimedReceipt,
    IngestionService,
    IngestionSettings,
    PostgresReceiptStore,
    Processor,
    ProcessResult,
    ReceiptWorker,
    create_app,
)
from psycopg import sql
from psycopg_pool import ConnectionPool

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
RUN_ID = "run-ingest"
EVENT_ID = "evt-1"


@dataclass(frozen=True)
class Scratch:
    name: str
    admin_dsn: str
    app_dsn: str


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[Scratch]:
    name = f"flowbench_ing_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(
                """
                CREATE TABLE app.test_business_effects (
                    run_id text NOT NULL,
                    event_id text NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (run_id, event_id)
                )
                """
            )
            conn.execute("GRANT SELECT, INSERT ON app.test_business_effects TO flowbench_app")
        yield Scratch(
            name=name,
            admin_dsn=dsn,
            app_dsn=role_dsn(ROLE_APP, name),
        )
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _event(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": EVENT_ID,
        "contract_version": "lead-crm/v1",
        "email": "Ada@Example.com",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "company_name": "Analytical Engines",
        "company_domain": "www.analytical.example",
        "country": "GB",
        "job_title": "CTO",
        "source": "website",
        "received_at": "2026-12-07T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def _headers() -> dict[str, str]:
    return {
        "X-FlowBench-Run-Id": RUN_ID,
        "X-FlowBench-Implementation": "python",
    }


def _settings(**overrides: Any) -> IngestionSettings:
    values: dict[str, Any] = {
        "worker_count": 2,
        "lease_seconds": 5.0,
        "poll_interval_seconds": 0.05,
        "max_attempts": 2,
    }
    values.update(overrides)
    return IngestionSettings(**values)


def _handler(dsn: str) -> Processor:
    def handle(receipt: ClaimedReceipt) -> ProcessResult:
        with psycopg.connect(dsn) as conn, conn.transaction():
            conn.execute(
                """
                INSERT INTO app.test_business_effects (run_id, event_id)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING
                """,
                (receipt.run_id, receipt.event_id),
            )
        return ProcessResult.SUCCESS

    return handle


def _receipt(dsn: str) -> tuple[Any, ...] | None:
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            """
            SELECT receipt_id, terminal_status, payload_json, correlation_id
            FROM app.ingest_receipts
            WHERE run_id = %s AND event_id = %s
            """,
            (RUN_ID, EVENT_ID),
        ).fetchone()


def _execution(dsn: str) -> tuple[Any, ...] | None:
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            """
            SELECT state, attempt, worker_id, lease_expires_at
            FROM app.execution_state
            WHERE run_id = %s AND event_id = %s
            """,
            (RUN_ID, EVENT_ID),
        ).fetchone()


def _effect_count(dsn: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT count(*) FROM app.test_business_effects WHERE run_id = %s",
            (RUN_ID,),
        ).fetchone()
    return int(row[0]) if row is not None else 0


def _wait_until(
    predicate: Callable[[], bool], timeout: float = 20.0, message: str = "condition"
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {message}")


def _wait_terminal(dsn: str, timeout: float = 20.0) -> tuple[Any, ...]:
    def done() -> bool:
        row = _receipt(dsn)
        return row is not None and row[1] is not None

    _wait_until(done, timeout, "receipt terminal status")
    row = _receipt(dsn)
    assert row is not None
    return row


def test_http_semantics_and_durable_payload(scratch: Scratch) -> None:
    app = create_app(dsn=scratch.app_dsn, processor=None, settings=_settings())
    with TestClient(app) as client:
        created = client.post("/webhook/lead", json=_event(), headers=_headers())
        assert created.status_code == 202
        body = created.json()
        assert body["status"] == "accepted"

        row = _receipt(scratch.app_dsn)
        assert row is not None
        assert str(row[0]) == body["receipt_id"]
        assert row[1] is None
        assert row[3] == f"{RUN_ID}:{EVENT_ID}"
        assert '"email":"ada@example.com"' in str(row[2])

        duplicate = client.post("/webhook/lead", json=_event(), headers=_headers())
        assert duplicate.status_code == 202
        assert duplicate.json()["receipt_id"] == body["receipt_id"]

        conflict = client.post(
            "/webhook/lead",
            json=_event(email="grace@example.com"),
            headers=_headers(),
        )
        assert conflict.status_code == 409
        assert conflict.json()["reason"] == "conflicting_duplicate"

        invalid = client.post(
            "/webhook/lead",
            json=_event(email="not-an-email"),
            headers=_headers(),
        )
        assert invalid.status_code == 422
        assert invalid.json()["reason"] == "invalid_email"

    with psycopg.connect(scratch.app_dsn) as conn:
        count = conn.execute("SELECT count(*) FROM app.ingest_receipts").fetchone()
    assert count is not None and count[0] == 1


def test_worker_processes_durable_receipt_after_api_stops(scratch: Scratch) -> None:
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    try:
        service = IngestionService(store, _settings())
        service.accept(_event(), run_id=RUN_ID)
        assert _receipt(scratch.app_dsn) is not None

        worker = ReceiptWorker(store, _handler(scratch.app_dsn), _settings(worker_count=1))
        worker.start()
        try:
            terminal = _wait_terminal(scratch.app_dsn)
        finally:
            worker.stop()

        assert terminal[1] == "success"
        execution = _execution(scratch.app_dsn)
        assert execution is not None
        assert execution[0] == "completed"
        assert execution[1] == 1
        assert _effect_count(scratch.app_dsn) == 1

        # A second worker must not create a second business effect.
        second = ReceiptWorker(store, _handler(scratch.app_dsn), _settings(worker_count=1))
        second.start()
        time.sleep(0.3)
        second.stop()
        assert _effect_count(scratch.app_dsn) == 1
        final_execution = _execution(scratch.app_dsn)
        assert final_execution is not None
        assert final_execution[1] == 1
    finally:
        pool.close()


def test_stale_claim_completion_is_fenced(scratch: Scratch) -> None:
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    try:
        IngestionService(store, _settings()).accept(_event(), run_id=RUN_ID)

        first = store.claim(worker_id="worker-1", lease_seconds=0.05)
        assert first is not None
        assert first.attempt == 1
        time.sleep(0.1)

        second = store.claim(worker_id="worker-2", lease_seconds=30)
        assert second is not None
        assert second.attempt == 2

        assert store.complete(first, "success") is False
        fenced = _receipt(scratch.app_dsn)
        assert fenced is not None
        assert fenced[1] is None

        assert store.complete(second, "success") is True
        terminal = _receipt(scratch.app_dsn)
        assert terminal is not None and terminal[1] == "success"
        execution = _execution(scratch.app_dsn)
        assert execution is not None
        assert execution[0] == "completed"
        assert execution[1] == 2
    finally:
        pool.close()


def test_stale_worker_effect_does_not_duplicate_business_result(scratch: Scratch) -> None:
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    try:
        IngestionService(store, _settings()).accept(_event(), run_id=RUN_ID)
        first = store.claim(worker_id="worker-1", lease_seconds=0.05)
        assert first is not None
        time.sleep(0.1)
        second = store.claim(worker_id="worker-2", lease_seconds=30)
        assert second is not None
        assert second.attempt == 2

        handler = _handler(scratch.app_dsn)
        handler(first)
        assert store.complete(first, "success") is False
        handler(second)
        assert store.complete(second, "success") is True

        assert _effect_count(scratch.app_dsn) == 1
        terminal = _receipt(scratch.app_dsn)
        assert terminal is not None and terminal[1] == "success"
        execution = _execution(scratch.app_dsn)
        assert execution is not None
        assert execution[1] == 2
    finally:
        pool.close()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _spawn(args: list[str], dsn: str) -> subprocess.Popen[str]:
    env = {
        **os.environ,
        "FLOWBENCH_TEST_APP_DSN": dsn,
        "FLOWBENCH_TEST_RUN_ID": RUN_ID,
        "PYTHONPATH": str(REPO_ROOT),
    }
    return subprocess.Popen(
        [sys.executable, "-m", "tests.helpers.ingestion_process", *args],
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def _kill(proc: subprocess.Popen[str]) -> str:
    if proc.poll() is None:
        proc.kill()
    try:
        _, stderr = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.terminate()
        _, stderr = proc.communicate(timeout=5)
    return stderr or ""


def _wait_health(port: int, proc: subprocess.Popen[str], timeout: float = 20.0) -> None:
    url = f"http://127.0.0.1:{port}/health"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            _, stderr = proc.communicate(timeout=5)
            raise AssertionError(f"ingestion process exited early: {stderr}")
        try:
            response = httpx.get(url, timeout=0.5)
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise AssertionError("ingestion health endpoint did not become ready")


@contextmanager
def _process(args: list[str], dsn: str) -> Iterator[subprocess.Popen[str]]:
    proc = _spawn(args, dsn)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=10)


def test_sigkill_api_after_receipt_commit_then_drain(scratch: Scratch) -> None:
    port = _free_port()
    with _process(["serve", "--port", str(port)], scratch.app_dsn) as server:
        _wait_health(port, server)
        response = httpx.post(
            f"http://127.0.0.1:{port}/webhook/lead",
            json=_event(),
            headers=_headers(),
            timeout=5,
        )
        assert response.status_code == 202
        pending = _receipt(scratch.app_dsn)
        assert pending is not None
        assert pending[1] is None

        stderr = _kill(server)
        assert server.poll() is not None, stderr

    drain = _spawn(["drain", "--lease", "5", "--timeout", "30"], scratch.app_dsn)
    _, stderr = drain.communicate(timeout=40)
    assert drain.returncode == 0, stderr

    terminal = _wait_terminal(scratch.app_dsn)
    assert terminal[1] == "success"
    execution = _execution(scratch.app_dsn)
    assert execution is not None
    assert execution[0] == "completed"
    assert execution[1] == 1
    assert _effect_count(scratch.app_dsn) == 1

    # Draining again must not produce a second business effect.
    again = _spawn(["drain", "--lease", "5", "--timeout", "10"], scratch.app_dsn)
    _, stderr = again.communicate(timeout=20)
    assert again.returncode == 0, stderr
    assert _effect_count(scratch.app_dsn) == 1
    repeat_execution = _execution(scratch.app_dsn)
    assert repeat_execution is not None
    assert repeat_execution[1] == 1


def test_worker_killed_after_claim_is_reclaimed(scratch: Scratch) -> None:
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    try:
        IngestionService(store, _settings()).accept(_event(), run_id=RUN_ID)
    finally:
        pool.close()

    slow = _spawn(
        ["drain", "--lease", "1", "--delay", "30", "--timeout", "60"],
        scratch.app_dsn,
    )
    try:
        _wait_until(
            lambda: (_execution(scratch.app_dsn) or (None,))[0] == "claimed",
            timeout=20,
            message="first worker claim",
        )
    finally:
        stderr = _kill(slow)
    assert slow.poll() is not None, stderr
    assert _effect_count(scratch.app_dsn) == 0

    fast = _spawn(
        ["drain", "--lease", "1", "--delay", "0", "--timeout", "30"],
        scratch.app_dsn,
    )
    _, stderr = fast.communicate(timeout=40)
    assert fast.returncode == 0, stderr

    terminal = _wait_terminal(scratch.app_dsn)
    assert terminal[1] == "success"
    execution = _execution(scratch.app_dsn)
    assert execution is not None
    assert execution[0] == "completed"
    assert execution[1] == 2
    assert _effect_count(scratch.app_dsn) == 1
