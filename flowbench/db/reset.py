"""Explicit, per-run cleanup.

A clean reset removes one run's rows and nothing else. It never drops tables or
schemas. The controller role has DELETE on run-scoped tables but cannot insert
or update CRM state, so resetting cannot fabricate a business outcome.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

import psycopg
from psycopg import sql

from flowbench.db.env import ROLE_CONTROLLER, ensure_env_loaded, role_dsn

#: Child tables before parents. Only run-scoped tables appear here.
RESET_ORDER: Final[tuple[str, ...]] = (
    "app.execution_records",
    "app.execution_state",
    "app.ingest_receipts",
    "sim.crm_audit_log",
    "sim.crm_records",
    "sim.simulator_request_log",
    "bench.verification_results",
    "bench.cost_records",
    "bench.fault_events",
    "bench.maintenance_records",
    "bench.workload_events",
    "bench.benchmark_runs",
)


class ResetError(RuntimeError):
    """Raised when a run reset cannot be performed safely."""


def reset_run(
    run_id: str,
    *,
    dsn: str | None = None,
    dry_run: bool = False,
) -> dict[str, int]:
    """Delete every row for ``run_id`` and return per-table counts.

    Runs in one transaction: either the whole run is removed or nothing is.
    Other runs are untouched by construction (every statement filters on
    ``run_id``).
    """

    if not run_id.strip():
        raise ResetError("run_id must not be empty")
    ensure_env_loaded()
    conninfo = dsn or role_dsn(ROLE_CONTROLLER)
    counts: dict[str, int] = {}

    with psycopg.connect(conninfo) as conn, conn.transaction():
        for qualified in RESET_ORDER:
            schema, table = qualified.split(".", 1)
            identifier = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(table))
            found = conn.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE run_id = %s").format(identifier),
                (run_id,),
            ).fetchone()
            counts[qualified] = int(found[0]) if found is not None else 0
            if not dry_run:
                conn.execute(
                    sql.SQL("DELETE FROM {} WHERE run_id = %s").format(identifier),
                    (run_id,),
                )
    return counts


def summarise(counts: Mapping[str, int]) -> str:
    """Human-readable one-line summary of a reset."""

    total = sum(counts.values())
    if total == 0:
        return "no rows found for that run"
    parts = ", ".join(f"{table}={count}" for table, count in counts.items() if count)
    return f"{total} rows: {parts}"
