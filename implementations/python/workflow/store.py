"""Durable per-attempt execution evidence for the Python implementation.

``app.execution_records`` already exists for exactly this purpose: one row per
processing attempt (worker claim generation), with start/completion timestamps
so latency and crash windows are reconstructable without trusting logs.
``(run_id, event_id, attempt_number)`` is unique, so a generation never
overwrites another generation's evidence.

The store is deliberately separate from :class:`PostgresReceiptStore`: the
worker owns claim lifecycle, the pipeline owns what the attempt produced.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

import psycopg
from psycopg_pool import ConnectionPool

__all__ = [
    "ExecutionRecord",
    "ExecutionRecordStore",
    "ExecutionRecordStoreError",
    "PostgresExecutionRecordStore",
]


class ExecutionRecordStoreError(RuntimeError):
    """Execution evidence could not be persisted."""


@dataclass(frozen=True)
class ExecutionRecord:
    """One processed attempt. ``status`` mirrors the worker's vocabulary."""

    execution_id: str
    run_id: str
    event_id: str
    implementation: str
    attempt_number: int
    started_at: datetime
    completed_at: datetime
    status: str
    error_class: str | None = None
    recovery_action: str | None = None

    def __post_init__(self) -> None:
        if self.attempt_number < 1:
            raise ValueError("attempt_number must be >= 1")
        if self.completed_at < self.started_at:
            raise ValueError("completed_at must not precede started_at")


class ExecutionRecordStore(Protocol):
    def record(self, record: ExecutionRecord) -> None: ...


class PostgresExecutionRecordStore:
    """Write execution evidence through the implementation's own connection."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def record(self, record: ExecutionRecord) -> None:
        try:
            with self._pool.connection() as conn, conn.transaction():
                conn.execute(
                    """
                    INSERT INTO app.execution_records
                        (execution_id, run_id, event_id, implementation,
                         attempt_number, started_at, completed_at, status,
                         error_class, recovery_action)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id, event_id, attempt_number) DO UPDATE
                    SET completed_at = EXCLUDED.completed_at,
                        status = EXCLUDED.status,
                        error_class = EXCLUDED.error_class,
                        recovery_action = EXCLUDED.recovery_action
                    """,
                    (
                        record.execution_id,
                        record.run_id,
                        record.event_id,
                        record.implementation,
                        record.attempt_number,
                        record.started_at,
                        record.completed_at,
                        record.status,
                        record.error_class,
                        record.recovery_action,
                    ),
                )
        except psycopg.Error as exc:
            raise ExecutionRecordStoreError("execution record write failed") from exc
