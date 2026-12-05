"""Integration test: workload persistence into ``bench.workload_events`` (2.1)."""

from __future__ import annotations

import json
import os
import uuid
from collections import Counter
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from benchmark.workload import generate_workload, persist_workload_events
from flowbench.config.loader import load_profile
from flowbench.db import (
    ROLE_CONTROLLER,
    ROLE_PASSWORD_ENV,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    reset_env_cache,
    role_dsn,
)
from psycopg import sql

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
def scratch_db(env_ready: None) -> Iterator[str]:
    name = f"flowbench_wl_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield name
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _connect(dsn: str) -> psycopg.Connection[Any]:
    return psycopg.connect(dsn, autocommit=True, connect_timeout=10)


def test_persisted_dataset_matches_manifest(scratch_db: str) -> None:
    dataset = generate_workload(load_profile("small").workload)
    controller_dsn = role_dsn(ROLE_CONTROLLER, scratch_db)

    with _connect(controller_dsn) as conn:
        conn.execute(
            """
            INSERT INTO bench.benchmark_runs
                (run_id, benchmark_name, implementation, workload_seed,
                 contract_version, dataset_hash)
            VALUES (%s, 'workload-test', 'python', %s, 'lead-crm/v1', %s)
            """,
            (
                "run-1",
                dataset.seed,
                # Real dataset hashing is task 2.2; scratch rows only need NOT NULL.
                "scratch-dataset-hash",
            ),
        )
        inserted = persist_workload_events(conn, "run-1", dataset)
        assert inserted == 100

        count = conn.execute(
            "SELECT count(*) FROM bench.workload_events WHERE run_id = 'run-1'"
        ).fetchone()
        assert count is not None and count[0] == 100

        modes = conn.execute(
            """
            SELECT duplicate_mode, count(*) FROM bench.workload_events
            WHERE run_id = 'run-1' GROUP BY duplicate_mode ORDER BY duplicate_mode
            """
        ).fetchall()
        expected_modes = sorted(Counter(e.duplicate_mode.value for e in dataset.events).items())
        assert modes == expected_modes
        assert dict(modes)["duplicate_delivery"] == 10

        row = conn.execute(
            """
            SELECT payload, base_expected_outcome, duplicate_mode
            FROM bench.workload_events
            WHERE run_id = 'run-1' AND sequence = 0
            """
        ).fetchone()
        assert row is not None
        expected_event = dataset.events[0]
        assert row[0] == expected_event.payload
        stored_base = json.loads(row[1])
        assert stored_base == expected_event.base_outcome
        assert row[2] == expected_event.duplicate_mode.value

        # Run isolation: persisting under a second run does not leak rows.
        conn.execute(
            """
            INSERT INTO bench.benchmark_runs
                (run_id, benchmark_name, implementation, workload_seed,
                 contract_version, dataset_hash)
            VALUES ('run-2', 'workload-test', 'n8n', %s, 'lead-crm/v1', 'scratch')
            """,
            (dataset.seed,),
        )
        persist_workload_events(conn, "run-2", dataset)
        counts = conn.execute(
            "SELECT run_id, count(*) FROM bench.workload_events GROUP BY run_id ORDER BY run_id"
        ).fetchall()
        assert counts == [("run-1", 100), ("run-2", 100)]
