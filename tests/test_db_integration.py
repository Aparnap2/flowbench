"""Integration tests for schemas, roles, migrations, and run isolation.

These use a throwaway database on the benchmark PostgreSQL 17 instance. Each
test creates the database, applies the real migrations, and drops it again.
Role checks connect as the actual role with its real password — they do not
rely on inspecting GRANT statements.
"""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pytest
import structlog
from flowbench.db import (
    MIGRATIONS_DIR,
    ROLE_APP,
    ROLE_CONTROLLER,
    ROLE_PASSWORD_ENV,
    ROLE_SIM,
    ROLE_VERIFIER,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    n8n_dsn,
    reset_env_cache,
    reset_run,
    role_dsn,
)
from flowbench.db.migrate import MigrationError
from flowbench.logging import correlate, from_receipt
from psycopg import sql

pytestmark = pytest.mark.integration

EXPECTED_TABLES = {
    ("bench", "benchmark_runs"),
    ("bench", "cost_records"),
    ("bench", "fault_events"),
    ("bench", "maintenance_records"),
    ("bench", "schema_migrations"),
    ("bench", "verification_results"),
    ("bench", "workload_events"),
    ("sim", "crm_audit_log"),
    ("sim", "crm_records"),
    ("sim", "simulator_request_log"),
    ("app", "execution_records"),
    ("app", "execution_state"),
    ("app", "ingest_receipts"),
}

REQUIRED_ENV = (
    "POSTGRES_PASSWORD",
    "N8N_DB_USER",
    "N8N_DB_PASSWORD",
    "N8N_DB_NAME",
    *ROLE_PASSWORD_ENV.values(),
)


@dataclass(frozen=True)
class Scratch:
    name: str
    admin_dsn: str
    controller_dsn: str
    sim_dsn: str
    app_dsn: str
    verifier_dsn: str


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


def _connect(dsn: str) -> psycopg.Connection[Any]:
    return psycopg.connect(dsn, autocommit=True, connect_timeout=10)


@pytest.fixture
def scratch(env_ready: None) -> Iterator[Scratch]:
    name = f"flowbench_it_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield Scratch(
            name=name,
            admin_dsn=dsn,
            controller_dsn=role_dsn(ROLE_CONTROLLER, name),
            sim_dsn=role_dsn(ROLE_SIM, name),
            app_dsn=role_dsn(ROLE_APP, name),
            verifier_dsn=role_dsn(ROLE_VERIFIER, name),
        )
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _scalar(conn: psycopg.Connection[Any], query: str, params: tuple[Any, ...] = ()) -> Any:
    row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0]


def _row(
    conn: psycopg.Connection[Any], query: str, params: tuple[Any, ...] = ()
) -> tuple[Any, ...]:
    row = conn.execute(query, params).fetchone()
    assert row is not None
    return tuple(row)


def _seed_bench(conn: psycopg.Connection[Any], run_id: str) -> None:
    conn.execute(
        """
        INSERT INTO bench.benchmark_runs
            (run_id, benchmark_name, implementation, workload_seed,
             contract_version, dataset_hash)
        VALUES (%s, 'db-test', 'python', 42, 'contract-v1', 'dataset-hash')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO bench.workload_events
            (run_id, event_id, sequence, payload, base_expected_outcome)
        VALUES (%s, 'e1', 0, '{}'::jsonb, 'created')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO bench.verification_results
            (run_id, event_id, verified, record_created, duplicate_detected,
             data_correct, verifier_version)
        VALUES (%s, 'e1', true, true, false, true, 'test-verifier')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO bench.cost_records
            (run_id, execution_id, event_id, cost_category, provider,
             quantity, unit_price, total_cost, currency)
        VALUES (%s, 'exec', 'e1', 'api', 'test', 1, 0.002, 0.002, 'USD')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO bench.fault_events
            (run_id, fault_id, fault_type, target_service, injection_time,
             expected_behavior)
        VALUES (%s, 'f1', 'none', 'implementation', now(), 'no fault')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO bench.maintenance_records
            (run_id, implementation, change_type, notes)
        VALUES (%s, 'python', 'none', 'test')
        """,
        (run_id,),
    )


def _seed_sim(conn: psycopg.Connection[Any], run_id: str) -> None:
    conn.execute(
        """
        INSERT INTO sim.crm_records
            (run_id, business_key, event_id, record_data, received_at,
             accepted_event_id, accepted_received_at)
        VALUES (%s, 'k1', 'e1', '{}'::jsonb, now(), 'e1', now())
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO sim.crm_audit_log
            (run_id, business_key, event_id, operation, outcome)
        VALUES (%s, 'k1', 'e1', 'create', 'created')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO sim.simulator_request_log
            (run_id, event_id, implementation, source, method, path, requested_at)
        VALUES (%s, 'e1', 'python', 'crm', 'POST', '/crm/records', now())
        """,
        (run_id,),
    )


def _seed_app(conn: psycopg.Connection[Any], run_id: str) -> None:
    conn.execute(
        """
        INSERT INTO app.ingest_receipts
            (run_id, event_id, implementation, payload_hash, correlation_id)
        VALUES (%s, 'e1', 'python', 'payload-hash', %s)
        """,
        (run_id, f"{run_id}:e1"),
    )
    conn.execute(
        """
        INSERT INTO app.execution_state
            (run_id, event_id, implementation, state)
        VALUES (%s, 'e1', 'python', 'received')
        """,
        (run_id,),
    )
    conn.execute(
        """
        INSERT INTO app.execution_records
            (execution_id, run_id, event_id, implementation, attempt_number,
             started_at, status)
        VALUES (%s, %s, 'e1', 'python', 1, now(), 'running')
        """,
        (f"exec-{run_id}", run_id),
    )


def _seed_all(scratch: Scratch, run_id: str) -> None:
    with _connect(scratch.controller_dsn) as controller:
        _seed_bench(controller, run_id)
    with _connect(scratch.sim_dsn) as sim:
        _seed_sim(sim, run_id)
    with _connect(scratch.app_dsn) as app:
        _seed_app(app, run_id)


def test_clean_database_initializes_on_postgres_17(scratch: Scratch) -> None:
    with _connect(scratch.admin_dsn) as conn:
        version = int(_scalar(conn, "SHOW server_version_num"))
        assert 170_000 <= version < 180_000

        tables = {
            (str(schema), str(table))
            for schema, table in conn.execute(
                """
                SELECT table_schema, table_name
                FROM information_schema.tables
                WHERE table_schema IN ('bench', 'sim', 'app')
                """
            ).fetchall()
        }
        assert tables == EXPECTED_TABLES

        app_can_connect, n8n_can_connect = _row(
            conn,
            """
            SELECT has_database_privilege(%s, current_database(), 'CONNECT'),
                   has_database_privilege(%s, current_database(), 'CONNECT')
            """,
            (ROLE_APP, os.environ["N8N_DB_USER"]),
        )
        assert app_can_connect is True
        assert n8n_can_connect is False


def test_migrations_are_repeatable(scratch: Scratch) -> None:
    result = apply_migrations(dsn=scratch.admin_dsn, provision=True)
    assert result.applied == ()
    assert result.already_applied == 8

    with _connect(scratch.admin_dsn) as conn:
        rows = conn.execute(
            "SELECT version, count(*) FROM bench.schema_migrations GROUP BY version ORDER BY version"
        ).fetchall()
    assert rows == [(version, 1) for version in range(1, 9)]


def test_changed_migration_is_rejected(scratch: Scratch) -> None:
    with _connect(scratch.admin_dsn) as conn:
        conn.execute("UPDATE bench.schema_migrations SET checksum = 'deadbeef' WHERE version = 1")
    with pytest.raises(MigrationError, match="changed after it was applied"):
        apply_migrations(dsn=scratch.admin_dsn)


def test_missing_migration_file_is_rejected(scratch: Scratch, tmp_path: Path) -> None:
    shutil.copy(
        MIGRATIONS_DIR / "0001_schemas_and_roles.sql",
        tmp_path / "0001_schemas_and_roles.sql",
    )
    with pytest.raises(MigrationError, match="file is missing"):
        apply_migrations(dsn=scratch.admin_dsn, migrations_dir=tmp_path)


def test_controller_can_write_bench_read_sim_but_not_modify_crm(scratch: Scratch) -> None:
    with _connect(scratch.controller_dsn) as conn:
        _seed_bench(conn, "run-a")
        conn.execute(
            """
            INSERT INTO sim.simulator_request_log
                (run_id, event_id, implementation, source, method, path, requested_at)
            VALUES ('run-a', 'e1', 'python', 'enrichment', 'POST', '/lookup', now())
            """
        )
        assert _scalar(conn, "SELECT count(*) FROM sim.crm_records") == 0

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                """
                INSERT INTO sim.crm_records
                    (run_id, business_key, event_id, record_data, received_at,
                     accepted_event_id, accepted_received_at)
                VALUES ('run-a', 'k1', 'e1', '{}'::jsonb, now(), 'e1', now())
                """
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE sim.crm_records SET record_data = '{}'::jsonb")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                "INSERT INTO bench.schema_migrations (version, name, checksum) "
                "VALUES (99, 'injected', 'x')"
            )


def test_simulator_owns_sim_and_cannot_touch_bench_or_app(scratch: Scratch) -> None:
    with _connect(scratch.admin_dsn) as admin:
        _seed_bench(admin, "run-a")

    with _connect(scratch.sim_dsn) as conn:
        _seed_sim(conn, "run-a")
        assert _scalar(conn, "SELECT count(*) FROM sim.crm_records") == 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT count(*) FROM bench.benchmark_runs")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT count(*) FROM app.ingest_receipts")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("CREATE TABLE sim.injected (id integer)")


def test_app_cannot_read_or_write_crm_state(scratch: Scratch) -> None:
    with _connect(scratch.sim_dsn) as sim:
        _seed_sim(sim, "run-a")
    with _connect(scratch.app_dsn) as conn:
        _seed_app(conn, "run-a")
        assert _scalar(conn, "SELECT count(*) FROM app.ingest_receipts") == 1

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT count(*) FROM sim.crm_records")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                """
                INSERT INTO sim.crm_records
                    (run_id, business_key, event_id, record_data, received_at,
                     accepted_event_id, accepted_received_at)
                VALUES ('run-a', 'k2', 'e2', '{}'::jsonb, now(), 'e2', now())
                """
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT count(*) FROM bench.benchmark_runs")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("CREATE TABLE app.injected (id integer)")


def test_verifier_reads_authoritative_state_and_writes_nothing(scratch: Scratch) -> None:
    with _connect(scratch.admin_dsn) as admin:
        _seed_bench(admin, "run-a")
    with _connect(scratch.sim_dsn) as sim:
        _seed_sim(sim, "run-a")
    with _connect(scratch.app_dsn) as app:
        _seed_app(app, "run-a")

    with _connect(scratch.verifier_dsn) as conn:
        assert _scalar(conn, "SELECT count(*) FROM sim.crm_records") == 1
        assert _scalar(conn, "SELECT count(*) FROM sim.crm_audit_log") == 1
        assert _scalar(conn, "SELECT count(*) FROM bench.workload_events") == 1

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                """
                INSERT INTO sim.crm_records
                    (run_id, business_key, event_id, record_data, received_at,
                     accepted_event_id, accepted_received_at)
                VALUES ('run-a', 'k3', 'e3', '{}'::jsonb, now(), 'e3', now())
                """
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE sim.crm_records SET record_data = '{}'::jsonb")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM sim.crm_records")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                """
                INSERT INTO bench.verification_results
                    (run_id, event_id, verified, record_created, duplicate_detected,
                     data_correct, verifier_version)
                VALUES ('run-a', 'e1', true, true, false, true, 'injected')
                """
            )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT count(*) FROM app.ingest_receipts")

    # The controller persists the verifier's verdict, not the verifier itself.
    with _connect(scratch.controller_dsn) as controller:
        controller.execute(
            """
            INSERT INTO bench.verification_results
                (run_id, event_id, verified, record_created, duplicate_detected,
                 data_correct, verifier_version)
            VALUES ('run-a', 'e1', true, true, false, true, 'test-verifier')
            ON CONFLICT (run_id, event_id) DO UPDATE SET verified = EXCLUDED.verified
            """
        )


def test_n8n_cannot_connect_to_benchmark_database(scratch: Scratch) -> None:
    try:
        conn = psycopg.connect(n8n_dsn(dbname=scratch.name), connect_timeout=10)
    except psycopg.OperationalError as exc:
        assert "permission denied for database" in str(exc)
    else:  # pragma: no cover - only reached if isolation is broken
        conn.close()
        pytest.fail("n8n was able to connect to the FlowBench database")


def test_n8n_database_and_credentials_are_unaffected(env_ready: None) -> None:
    with _connect(n8n_dsn()) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
        assert _scalar(conn, "SELECT to_regclass('probe.side_effect_attempt') IS NOT NULL") is True
        assert _scalar(conn, "SELECT count(*) FROM workflow_entity") >= 0


def test_two_runs_can_share_event_and_business_keys(scratch: Scratch) -> None:
    with _connect(scratch.controller_dsn) as controller:
        _seed_bench(controller, "run-a")
        _seed_bench(controller, "run-b")
    with _connect(scratch.sim_dsn) as sim:
        _seed_sim(sim, "run-a")
        _seed_sim(sim, "run-b")
        with pytest.raises(psycopg.errors.UniqueViolation):
            _seed_sim(sim, "run-a")
    with _connect(scratch.app_dsn) as app:
        _seed_app(app, "run-a")
        _seed_app(app, "run-b")
        with pytest.raises(psycopg.errors.UniqueViolation):
            _seed_app(app, "run-a")

    with _connect(scratch.admin_dsn) as admin:
        for table in ("bench.workload_events", "sim.crm_records", "app.ingest_receipts"):
            rows = admin.execute(
                sql.SQL("SELECT run_id, count(*) FROM {} GROUP BY run_id ORDER BY run_id").format(
                    sql.SQL(table)
                )
            ).fetchall()
            assert rows == [("run-a", 1), ("run-b", 1)]


def test_reset_run_removes_only_the_target_run(scratch: Scratch) -> None:
    _seed_all(scratch, "run-a")
    _seed_all(scratch, "run-b")

    dry = reset_run("run-a", dsn=scratch.controller_dsn, dry_run=True)
    assert dry["bench.benchmark_runs"] == 1
    assert dry["sim.crm_records"] == 1
    assert dry["app.execution_records"] == 1
    with _connect(scratch.admin_dsn) as admin:
        assert _scalar(admin, "SELECT count(*) FROM sim.crm_records WHERE run_id = 'run-a'") == 1

    removed = reset_run("run-a", dsn=scratch.controller_dsn)
    assert removed["bench.benchmark_runs"] == 1
    assert removed["bench.workload_events"] == 1
    assert removed["sim.crm_audit_log"] == 1
    assert removed["app.ingest_receipts"] == 1

    with _connect(scratch.admin_dsn) as admin:
        for table in (
            "bench.benchmark_runs",
            "bench.workload_events",
            "bench.verification_results",
            "bench.cost_records",
            "bench.fault_events",
            "bench.maintenance_records",
            "sim.crm_records",
            "sim.crm_audit_log",
            "sim.simulator_request_log",
            "app.ingest_receipts",
            "app.execution_state",
            "app.execution_records",
        ):
            counts = admin.execute(
                sql.SQL("SELECT run_id, count(*) FROM {} GROUP BY run_id ORDER BY run_id").format(
                    sql.SQL(table)
                )
            ).fetchall()
            assert counts == [("run-b", 1)], f"{table} was not isolated: {counts}"


def test_explicit_correlation_id_is_durable_across_worker_restart(scratch: Scratch) -> None:
    """The exact ingress -> persist -> crash -> redeliver sequence."""

    explicit = "caller-supplied-trace-abc"

    # 1-2: ingress accepts an explicit ID and the receipt persists it.
    with _connect(scratch.app_dsn) as app:
        app.execute(
            """
            INSERT INTO app.ingest_receipts
                (run_id, event_id, implementation, payload_hash, correlation_id)
            VALUES ('run-1', 'e1', 'python', 'payload-hash', %s)
            """,
            (explicit,),
        )

    # 3-4: the accepting worker is gone; no in-memory context survives.
    structlog.contextvars.clear_contextvars()

    # 5: a different worker reads the durable receipt.
    with _connect(scratch.controller_dsn) as controller:
        row = _row(
            controller,
            """
            SELECT run_id, event_id, correlation_id, implementation
            FROM app.ingest_receipts
            WHERE run_id = 'run-1' AND event_id = 'e1'
            """,
        )

    # 6: the redelivered attempt keeps the explicit ID, not the derived one.
    assert row[2] == explicit
    assert row[2] != f"{row[0]}:{row[1]}"
    receipt = {
        "run_id": row[0],
        "event_id": row[1],
        "correlation_id": row[2],
        "implementation": row[3],
        "attempt": 2,
    }
    with correlate(**from_receipt(receipt)) as resumed:
        assert resumed.correlation_id == explicit
        assert resumed.attempt == 2


def test_receipt_requires_a_correlation_id(scratch: Scratch) -> None:
    with _connect(scratch.app_dsn) as app, pytest.raises(psycopg.errors.NotNullViolation):
        app.execute(
            """
            INSERT INTO app.ingest_receipts
                (run_id, event_id, implementation, payload_hash)
            VALUES ('run-1', 'e1', 'python', 'payload-hash')
            """
        )
