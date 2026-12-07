"""Integration tests for recovery and escalation (task 5.4).

Real PostgreSQL scratch database and the real receipt worker. The claims being
tested are durable database facts, so a fake store would prove nothing about
the sweep's locking, atomicity, or generation arithmetic.

Covered claims:

* an event that has spent every allowed generation is escalated once, with the
  execution state and the receipt written in the same transaction;
* an in-flight claim is never escalated, even on its last generation;
* an abandoned claim becomes claimable again after its lease expires, and the
  next worker generation finishes the work exactly once;
* the sweep is idempotent and never touches terminal receipts;
* persistent handler failure ends `escalated`, never `success`;
* a business rejection still ends `failed`, so the two remain distinct.
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime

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
    RecoverySweeper,
)
from implementations.python.workflow import create_workflow_app
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
RUN_ID = "run-recovery"
EVENT_ID = "evt-701"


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
    name = f"flowbench_rec_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield Scratch(name=name, admin_dsn=dsn, app_dsn=role_dsn(ROLE_APP, name))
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
        "company_domain": "www.acme.example",
        "country": "GB",
        "job_title": "CTO",
        "source": "website",
        "received_at": "2026-12-07T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def _settings(*, max_attempts: int = 3) -> IngestionSettings:
    return IngestionSettings(
        worker_count=1,
        lease_seconds=30.0,
        poll_interval_seconds=0.05,
        max_attempts=max_attempts,
    )


def _accept(dsn: str) -> None:
    pool = ConnectionPool(dsn, min_size=1, max_size=2, open=True)
    try:
        IngestionService(PostgresReceiptStore(pool), _settings()).accept(
            _event(), run_id=RUN_ID, implementation="python", correlation_id=None
        )
    finally:
        pool.close()


def _state(scratch: Scratch, event_id: str = EVENT_ID) -> dict[str, object] | None:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT state, attempt, worker_id, lease_expires_at
            FROM app.execution_state
            WHERE run_id = %s AND event_id = %s
            """,
            (RUN_ID, event_id),
        ).fetchone()


def _receipt(scratch: Scratch, event_id: str = EVENT_ID) -> dict[str, object] | None:
    with psycopg.connect(scratch.admin_dsn, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT terminal_status, terminal_at
            FROM app.ingest_receipts
            WHERE run_id = %s AND event_id = %s
            """,
            (RUN_ID, event_id),
        ).fetchone()


def _seed_state(
    scratch: Scratch,
    *,
    state: str,
    attempt: int,
    lease_seconds: float | None = None,
    event_id: str = EVENT_ID,
) -> None:
    """Write execution state directly, as a crashed or paused worker would."""

    with psycopg.connect(scratch.admin_dsn) as conn:
        conn.execute(
            """
            INSERT INTO app.execution_state
                (run_id, event_id, implementation, state, attempt, worker_id,
                 claimed_at, lease_expires_at)
            VALUES (%s, %s, 'python', %s, %s, 'crashed-worker',
                    CASE WHEN %s::double precision IS NULL THEN NULL ELSE clock_timestamp() END,
                    CASE WHEN %s::double precision IS NULL THEN NULL
                         ELSE clock_timestamp() + make_interval(secs => %s::double precision) END)
            ON CONFLICT (run_id, event_id) DO UPDATE
            SET state = EXCLUDED.state,
                attempt = EXCLUDED.attempt,
                worker_id = EXCLUDED.worker_id,
                claimed_at = EXCLUDED.claimed_at,
                lease_expires_at = EXCLUDED.lease_expires_at
            """,
            (RUN_ID, event_id, state, attempt, lease_seconds, lease_seconds, lease_seconds or 0),
        )


def _wait_terminal(dsn: str, timeout: float = 20.0) -> str | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with psycopg.connect(dsn) as conn:
            row = conn.execute(
                """
                SELECT terminal_status FROM app.ingest_receipts
                WHERE run_id = %s AND event_id = %s
                """,
                (RUN_ID, EVENT_ID),
            ).fetchone()
        if row is not None and row[0] is not None:
            return str(row[0])
        time.sleep(0.05)
    raise AssertionError("receipt did not reach a terminal state")


def _run_worker(
    dsn: str,
    handler: Processor,
    *,
    max_attempts: int = 3,
    timeout: float = 20.0,
) -> None:
    pool = ConnectionPool(dsn, min_size=1, max_size=3, open=True)
    try:
        store = PostgresReceiptStore(pool)
        worker = ReceiptWorker(store, handler, _settings(max_attempts=max_attempts))
        worker.start()
        try:
            _wait_terminal(dsn, timeout=timeout)
        finally:
            worker.stop()
    finally:
        pool.close()


def test_sweep_escalates_an_exhausted_generation(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)
    _seed_state(scratch, state="queued", attempt=3)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        result = RecoverySweeper(PostgresReceiptStore(pool), max_attempts=3).run()

    assert result.escalated == 1
    assert result.open_total == 0
    receipt = _receipt(scratch)
    assert receipt is not None
    assert receipt["terminal_status"] == "escalated"
    assert receipt["terminal_at"] is not None
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "escalated"
    assert state["lease_expires_at"] is None


def test_sweep_never_escalates_an_active_claim(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)
    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        store = PostgresReceiptStore(pool)
        claim = store.claim(worker_id="live-worker", lease_seconds=30.0)
        assert claim is not None
        assert claim.attempt == 1
        # Even a claim on the last allowed generation is left alone while its
        # lease is live: it may still reach a terminal state.
        _seed_state(scratch, state="claimed", attempt=3, lease_seconds=30.0)

        result = RecoverySweeper(store, max_attempts=3).run()

    assert result.escalated == 0
    assert result.active_claims == 1
    assert result.claimable == 0
    receipt = _receipt(scratch)
    assert receipt is not None
    assert receipt["terminal_status"] is None


def test_sweep_reports_expired_claim_as_claimable(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)
    _seed_state(scratch, state="claimed", attempt=1, lease_seconds=-1.0)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        result = RecoverySweeper(PostgresReceiptStore(pool), max_attempts=3).run()

    assert result.escalated == 0
    assert result.stale_claims == 1
    assert result.claimable == 1
    assert result.open_total == 1


def test_sweep_is_idempotent_and_skips_terminal_receipts(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)
    _seed_state(scratch, state="queued", attempt=3)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        store = PostgresReceiptStore(pool)
        first = RecoverySweeper(store, max_attempts=3).run()
        second = RecoverySweeper(store, max_attempts=3).run()

    assert first.escalated == 1
    assert second.escalated == 0
    assert second.open_total == 0
    assert _receipt(scratch)["terminal_status"] == "escalated"  # type: ignore[index]


def test_persistent_handler_failure_ends_escalated(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)

    def handler(_claim: ClaimedReceipt) -> ProcessResult:
        return ProcessResult.RETRY

    _run_worker(scratch.app_dsn, handler, max_attempts=2)

    assert _wait_terminal(scratch.app_dsn) == "escalated"
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "escalated"
    assert state["attempt"] == 2
    # Escalation is not a business effect.
    with psycopg.connect(scratch.admin_dsn) as conn:
        assert conn.execute("SELECT count(*) FROM app.execution_records").fetchone() == (0,)


def test_business_rejection_still_ends_failed(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)

    def handler(_claim: ClaimedReceipt) -> ProcessResult:
        return ProcessResult.FAILED

    _run_worker(scratch.app_dsn, handler, max_attempts=3)

    assert _wait_terminal(scratch.app_dsn) == "failed"
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "failed"
    assert state["attempt"] == 1


def test_abandoned_claim_is_reclaimed_by_the_next_generation(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        store = PostgresReceiptStore(pool)
        crashed = store.claim(worker_id="crashed-worker", lease_seconds=30.0)
        assert crashed is not None
        assert crashed.attempt == 1

        # The process died without completing; its lease is now in the past.
        with psycopg.connect(scratch.admin_dsn) as conn:
            conn.execute(
                """
                UPDATE app.execution_state
                SET lease_expires_at = clock_timestamp() - make_interval(secs => 5)
                WHERE run_id = %s AND event_id = %s
                """,
                (RUN_ID, EVENT_ID),
            )

        sweep = RecoverySweeper(store, max_attempts=3).run()
        assert sweep.escalated == 0
        assert sweep.stale_claims == 1
        assert sweep.claimable == 1

    seen: list[int] = []

    def handler(claim: ClaimedReceipt) -> ProcessResult:
        seen.append(claim.attempt)
        return ProcessResult.SUCCESS

    _run_worker(scratch.app_dsn, handler, max_attempts=3)

    assert _wait_terminal(scratch.app_dsn) == "success"
    assert seen == [2]
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "completed"
    assert state["attempt"] == 2
    assert _receipt(scratch)["terminal_status"] == "success"  # type: ignore[index]


def test_crashed_final_generation_is_escalated_not_replayed(scratch: Scratch) -> None:
    """A crash on the last generation is escalated, not silently restarted."""

    _accept(scratch.app_dsn)
    _seed_state(scratch, state="claimed", attempt=3, lease_seconds=-1.0)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        result = RecoverySweeper(PostgresReceiptStore(pool), max_attempts=3).run()

    assert result.escalated == 1
    assert _receipt(scratch)["terminal_status"] == "escalated"  # type: ignore[index]
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "escalated"


@pytest.mark.parametrize("attempt", [1, 2])
def test_sweep_leaves_unexhausted_generations_claimable(scratch: Scratch, attempt: int) -> None:
    _accept(scratch.app_dsn)
    _seed_state(scratch, state="queued", attempt=attempt)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        result = RecoverySweeper(PostgresReceiptStore(pool), max_attempts=3).run()

    assert result.escalated == 0
    assert result.claimable == 1
    assert _receipt(scratch)["terminal_status"] is None  # type: ignore[index]


def test_sweep_rejects_an_invalid_generation_budget(scratch: Scratch) -> None:
    with (
        ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool,
        pytest.raises(ValueError),
    ):
        PostgresReceiptStore(pool).sweep_recovery(max_attempts=0)


def test_composed_app_sweeps_exhausted_receipts_at_startup(scratch: Scratch) -> None:
    """The composed deployment path runs the sweep before the worker starts."""

    _accept(scratch.app_dsn)
    _seed_state(scratch, state="queued", attempt=3)

    app = create_workflow_app(dsn=scratch.app_dsn, settings=_settings(max_attempts=3))
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200

    receipt = _receipt(scratch)
    assert receipt is not None
    assert receipt["terminal_status"] == "escalated"
    state = _state(scratch)
    assert state is not None
    assert state["state"] == "escalated"


def test_sweep_timestamp_is_the_sweep_time(scratch: Scratch) -> None:
    _accept(scratch.app_dsn)
    _seed_state(scratch, state="claimed", attempt=3, lease_seconds=-1.0)
    before = datetime.now(UTC)

    with ConnectionPool(scratch.app_dsn, min_size=1, max_size=2, open=True) as pool:
        RecoverySweeper(PostgresReceiptStore(pool), max_attempts=3).run()

    receipt = _receipt(scratch)
    assert receipt is not None
    terminal_at = receipt["terminal_at"]
    assert isinstance(terminal_at, datetime)
    assert terminal_at >= before
