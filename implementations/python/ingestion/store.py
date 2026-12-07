"""PostgreSQL-backed receipt store with lease-fenced claims.

Every public method uses a short transaction. The claim transaction commits
before the handler is called; the completion transaction only succeeds while
the caller still owns the current fencing generation.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Final

import psycopg
from psycopg_pool import ConnectionPool

from implementations.python.ingestion.models import (
    AcceptOutcome,
    AcceptResult,
    ClaimedReceipt,
    ReceiptStoreError,
    TerminalStatus,
)

#: A candidate is an open receipt with no active claim and no terminal
#: execution state. The receipt row is locked with SKIP LOCKED so concurrent
#: workers do not fight over the same event.
_CLAIM_SQL: Final[str] = """
WITH candidate AS (
    SELECT r.run_id, r.event_id, r.implementation, r.correlation_id
    FROM app.ingest_receipts AS r
    WHERE r.terminal_status IS NULL
      AND NOT EXISTS (
          SELECT 1
          FROM app.execution_state AS s
          WHERE s.run_id = r.run_id
            AND s.event_id = r.event_id
            AND (
                s.state IN ('completed', 'failed', 'escalated')
                OR (
                    s.state = 'claimed'
                    AND s.lease_expires_at IS NOT NULL
                    AND s.lease_expires_at > clock_timestamp()
                )
            )
      )
    ORDER BY r.received_at, r.event_id
    FOR UPDATE OF r SKIP LOCKED
    LIMIT 1
), claimed AS (
    INSERT INTO app.execution_state
        (run_id, event_id, implementation, state, attempt, worker_id,
         claimed_at, lease_expires_at, updated_at)
    SELECT run_id, event_id, implementation, 'claimed', 1, %(worker_id)s,
           clock_timestamp(),
           clock_timestamp() + make_interval(secs => %(lease_seconds)s),
           clock_timestamp()
    FROM candidate
    ON CONFLICT (run_id, event_id) DO UPDATE
    SET state = 'claimed',
        attempt = app.execution_state.attempt + 1,
        worker_id = EXCLUDED.worker_id,
        claimed_at = EXCLUDED.claimed_at,
        lease_expires_at = EXCLUDED.lease_expires_at,
        updated_at = EXCLUDED.updated_at
    WHERE app.execution_state.state NOT IN ('completed', 'failed', 'escalated')
      AND (
          app.execution_state.lease_expires_at IS NULL
          OR app.execution_state.lease_expires_at <= clock_timestamp()
      )
    RETURNING run_id, event_id, implementation, attempt, worker_id,
              claimed_at, lease_expires_at
)
SELECT c.run_id, c.event_id, c.implementation, c.correlation_id,
       cl.attempt, cl.worker_id, cl.claimed_at, cl.lease_expires_at,
       r.payload_json
FROM candidate AS c
JOIN claimed AS cl USING (run_id, event_id)
JOIN app.ingest_receipts AS r USING (run_id, event_id)
"""

_TERMINAL_STATE: Final[dict[TerminalStatus, str]] = {
    "success": "completed",
    "failed": "failed",
    "escalated": "escalated",
}


class PostgresReceiptStore:
    """Durable receipt operations for the Python implementation."""

    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def accept(
        self,
        *,
        run_id: str,
        event_id: str,
        implementation: str,
        payload_hash: str,
        payload_json: str,
        correlation_id: str,
    ) -> AcceptResult:
        """Insert a receipt before acknowledging it, or classify the duplicate."""

        try:
            with self._pool.connection() as conn, conn.transaction():
                inserted = conn.execute(
                    """
                    INSERT INTO app.ingest_receipts
                        (run_id, event_id, implementation, payload_hash,
                         payload_json, correlation_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id, event_id) DO NOTHING
                    RETURNING receipt_id
                    """,
                    (
                        run_id,
                        event_id,
                        implementation,
                        payload_hash,
                        payload_json,
                        correlation_id,
                    ),
                ).fetchone()
                if inserted is not None:
                    return AcceptResult(
                        outcome="accepted",
                        receipt_id=str(inserted[0]),
                        run_id=run_id,
                        event_id=event_id,
                        correlation_id=correlation_id,
                        payload_hash=payload_hash,
                    )

                existing = conn.execute(
                    """
                    SELECT receipt_id, payload_hash, correlation_id
                    FROM app.ingest_receipts
                    WHERE run_id = %s AND event_id = %s
                    """,
                    (run_id, event_id),
                ).fetchone()
                if existing is None:
                    raise ReceiptStoreError("receipt disappeared after conflict")
                outcome: AcceptOutcome = "duplicate" if existing[1] == payload_hash else "conflict"
                return AcceptResult(
                    outcome=outcome,
                    receipt_id=str(existing[0]),
                    run_id=run_id,
                    event_id=event_id,
                    correlation_id=str(existing[2]),
                    payload_hash=payload_hash,
                )
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt persistence failed") from exc

    def claim(self, *, worker_id: str, lease_seconds: float) -> ClaimedReceipt | None:
        """Atomically claim one open receipt and commit the lease."""

        try:
            with self._pool.connection() as conn, conn.transaction():
                row = conn.execute(
                    _CLAIM_SQL,
                    {"worker_id": worker_id, "lease_seconds": lease_seconds},
                ).fetchone()
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt claim failed") from exc
        if row is None:
            return None
        payload = _decode_payload(row[8])
        return ClaimedReceipt(
            run_id=str(row[0]),
            event_id=str(row[1]),
            implementation=str(row[2]),
            correlation_id=str(row[3]),
            attempt=int(row[4]),
            worker_id=str(row[5]),
            claimed_at=_as_datetime(row[6]),
            lease_expires_at=_as_datetime(row[7]),
            payload=payload,
        )

    def complete(self, claim: ClaimedReceipt, terminal_status: TerminalStatus) -> bool:
        """Finish a claim. Returns False when the claim was fenced."""

        try:
            with self._pool.connection() as conn, conn.transaction():
                updated = conn.execute(
                    """
                    UPDATE app.execution_state
                    SET state = %s,
                        updated_at = clock_timestamp(),
                        lease_expires_at = NULL
                    WHERE run_id = %s
                      AND event_id = %s
                      AND attempt = %s
                      AND worker_id = %s
                      AND state = 'claimed'
                    RETURNING 1
                    """,
                    (
                        _TERMINAL_STATE[terminal_status],
                        claim.run_id,
                        claim.event_id,
                        claim.attempt,
                        claim.worker_id,
                    ),
                ).fetchone()
                if updated is None:
                    return False
                conn.execute(
                    """
                    UPDATE app.ingest_receipts
                    SET terminal_status = %s,
                        terminal_at = clock_timestamp()
                    WHERE run_id = %s
                      AND event_id = %s
                      AND terminal_status IS NULL
                    """,
                    (terminal_status, claim.run_id, claim.event_id),
                )
                return True
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt completion failed") from exc

    def release(self, claim: ClaimedReceipt) -> bool:
        """Return a retryable claim to the queue. Returns False when fenced."""

        try:
            with self._pool.connection() as conn, conn.transaction():
                updated = conn.execute(
                    """
                    UPDATE app.execution_state
                    SET state = 'queued',
                        updated_at = clock_timestamp(),
                        lease_expires_at = NULL
                    WHERE run_id = %s
                      AND event_id = %s
                      AND attempt = %s
                      AND worker_id = %s
                      AND state = 'claimed'
                    RETURNING 1
                    """,
                    (claim.run_id, claim.event_id, claim.attempt, claim.worker_id),
                ).fetchone()
                return updated is not None
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt release failed") from exc

    def open_receipt_count(self, run_id: str | None = None) -> int:
        """Number of receipts that have not reached a terminal status."""

        try:
            with self._pool.connection() as conn:
                row = conn.execute(
                    """
                    SELECT count(*)
                    FROM app.ingest_receipts
                    WHERE terminal_status IS NULL
                      AND (%s::text IS NULL OR run_id = %s::text)
                    """,
                    (run_id, run_id),
                ).fetchone()
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt count failed") from exc
        return int(row[0]) if row is not None else 0

    def check(self) -> None:
        """Raise if the database cannot answer a trivial query."""

        try:
            with self._pool.connection() as conn:
                conn.execute("SELECT 1")
        except psycopg.Error as exc:
            raise ReceiptStoreError("receipt store unavailable") from exc


def _decode_payload(raw: object) -> Mapping[str, object]:
    if raw is None:
        return {}
    if not isinstance(raw, str):
        raise ReceiptStoreError("stored payload is not text")
    try:
        decoded: Any = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ReceiptStoreError("stored payload is not valid JSON") from exc
    if not isinstance(decoded, dict):
        raise ReceiptStoreError("stored payload is not a JSON object")
    return decoded


def _as_datetime(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise ReceiptStoreError("claim timestamp is not a datetime")
    return value
