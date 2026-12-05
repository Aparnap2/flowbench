"""Simulator call-log ingestion (task 3.4).

Mockoon transaction logs are paged from the admin API and written to
``sim.simulator_request_log`` by the controller (D37/D39); the CRM
middleware writes its own rows with observed durations. The two evidence
sources stay separate rows from separate systems — reconciliation happens
in the verifier (4.x), never by trusting implementation-reported logs to
be the source of API cost.

Ingestion is idempotent: Mockoon's per-transaction UUID is stored in
``source_uuid`` under a partial unique index on ``(run_id, source_uuid)``
(migration 0007), so re-paging inserts nothing twice. Transactions
without ``X-FlowBench-Run-Id``/``X-FlowBench-Event-Id`` headers (for
example healthchecks) are skipped and counted, not stored.

Failure classification is deliberately narrow and server-side only:
HTTP status classes and malformed_response bodies. Client-observed
timeouts/connection failures cannot be proven from Mockoon logs (the
server may still complete the transaction); they belong to attempt
history assembled by the verifier from all evidence sources.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psycopg
from flowbench.logging import derive_correlation_id

__all__ = [
    "IngestStats",
    "ParsedTransaction",
    "classify_crm_fault",
    "classify_mockoon_fault",
    "fetch_mockoon_transactions",
    "ingest_transactions",
    "load_configured_latencies",
    "parse_attempt_header",
    "parse_mockoon_transaction",
]

_RUN_HEADER = "x-flowbench-run-id"
_EVENT_HEADER = "x-flowbench-event-id"
_EXECUTION_HEADER = "x-flowbench-execution-id"
_CORRELATION_HEADER = "x-flowbench-correlation-id"
_IMPLEMENTATION_HEADER = "x-flowbench-implementation"
_ATTEMPT_HEADER = "x-flowbench-attempt"


@dataclass(frozen=True)
class IngestStats:
    inserted: int
    duplicates: int
    skipped_no_correlation: int


@dataclass(frozen=True)
class ParsedTransaction:
    run_id: str
    event_id: str
    execution_id: str | None
    implementation: str
    attempt: int
    source: str
    method: str
    path: str
    status_code: int | None
    duration_ms: float | None
    configured_latency_ms: int | None
    fault: str | None
    correlation_id: str
    requested_at: datetime
    source_uuid: str | None


def parse_attempt_header(value: str | None) -> int:
    """Parse an attempt header; missing/invalid/non-positive defaults to 1."""
    if value is None:
        return 1
    try:
        parsed = int(value)
    except ValueError:
        return 1
    return parsed if parsed >= 1 else 1


def classify_mockoon_fault(source: str, status: int | None, body: str) -> str | None:
    """Server-side failure class for a Mockoon transaction (or None)."""
    if status is not None and status >= 400:
        return f"http_{status}"
    if source == "enrichment" and status == 200:
        try:
            json.loads(body)
        except (ValueError, TypeError):
            return "malformed_response"
    return None


def classify_crm_fault(status: int) -> str | None:
    """Failure class for a CRM self-logged call. 409 business rejections are not faults."""
    if status >= 500:
        return f"http_{status}"
    if status == 422:
        return "malformed_request"
    return None


def _headers_by_name(entry: Mapping[str, Any]) -> dict[str, str]:
    request = entry.get("request") or {}
    headers: dict[str, str] = {}
    for header in request.get("headers") or []:
        key = str(header.get("key", "")).casefold()
        if key and key not in headers:
            headers[key] = str(header.get("value", ""))
    return headers


def parse_mockoon_transaction(
    entry: Mapping[str, Any],
    configured_latencies: Mapping[str, int] | None = None,
) -> ParsedTransaction | None:
    """Map one Mockoon transaction to a log row, or None if not benchmark traffic."""
    headers = _headers_by_name(entry)
    run_id = headers.get(_RUN_HEADER, "").strip()
    event_id = headers.get(_EVENT_HEADER, "").strip()
    if not run_id or not event_id:
        return None

    request = entry.get("request") or {}
    response = entry.get("response") or {}
    path = str(request.get("urlPath") or "")
    source = "crm" if path.startswith("/crm") else "enrichment"
    status_raw = response.get("statusCode")
    status = int(status_raw) if isinstance(status_raw, int) else None
    body = str(response.get("body") or "")
    timestamp_ms = entry.get("timestampMs")
    requested_at = (
        datetime.fromtimestamp(int(timestamp_ms) / 1000.0, tz=UTC)
        if isinstance(timestamp_ms, (int, float))
        else datetime.now(UTC)
    )
    response_uuid = str(entry.get("routeResponseUUID") or "")
    return ParsedTransaction(
        run_id=run_id,
        event_id=event_id,
        execution_id=headers.get(_EXECUTION_HEADER) or None,
        implementation=headers.get(_IMPLEMENTATION_HEADER) or "unknown",
        attempt=parse_attempt_header(headers.get(_ATTEMPT_HEADER)),
        source=source,
        method=str(request.get("method") or "").upper(),
        path=path,
        status_code=status,
        duration_ms=None,  # Mockoon does not expose per-call duration.
        configured_latency_ms=(configured_latencies or {}).get(response_uuid),
        fault=classify_mockoon_fault(source, status, body),
        correlation_id=headers.get(_CORRELATION_HEADER) or derive_correlation_id(run_id, event_id),
        requested_at=requested_at,
        source_uuid=str(entry["uuid"]) if entry.get("uuid") else None,
    )


def fetch_mockoon_transactions(
    base_url: str,
    token: str,
    *,
    page_size: int = 100,
    timeout: float = 30.0,
) -> list[dict[str, Any]]:
    """Page the Mockoon admin transaction log until a short page arrives."""
    entries: list[dict[str, Any]] = []
    page = 1
    with httpx.Client(
        base_url=base_url,
        headers={"Authorization": f"Bearer {token}"},
        timeout=timeout,
    ) as client:
        while True:
            resp = client.get(
                "/mockoon-admin/logs",
                params={"page": page, "limit": page_size},
            )
            resp.raise_for_status()
            batch = resp.json()
            if not isinstance(batch, list) or not batch:
                break
            entries.extend(batch)
            if len(batch) < page_size:
                break
            page += 1
    return entries


def load_configured_latencies(
    env_paths: Sequence[Path],
) -> dict[str, int]:
    """Map Mockoon response UUID -> configured latency from environment files."""
    latencies: dict[str, int] = {}
    for path in env_paths:
        env = json.loads(path.read_text(encoding="utf-8"))
        for route in env.get("routes") or []:
            for response in route.get("responses") or []:
                uuid_value = response.get("uuid")
                latency = response.get("latency")
                if isinstance(uuid_value, str) and isinstance(latency, int):
                    latencies[uuid_value] = latency
    return latencies


def ingest_transactions(
    conn: psycopg.Connection[Any],
    entries: Sequence[Mapping[str, Any]],
    configured_latencies: Mapping[str, int] | None = None,
) -> IngestStats:
    """Insert parsed transactions idempotently. Returns per-outcome counts."""
    inserted = 0
    duplicates = 0
    skipped = 0
    with conn.cursor() as cur:
        for entry in entries:
            parsed = parse_mockoon_transaction(entry, configured_latencies)
            if parsed is None:
                skipped += 1
                continue
            cur.execute(
                """
                INSERT INTO sim.simulator_request_log
                    (run_id, event_id, execution_id, implementation, attempt,
                     source, method, path, status_code, duration_ms,
                     configured_latency_ms, fault, correlation_id, requested_at,
                     source_uuid)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, source_uuid) WHERE source_uuid IS NOT NULL
                DO NOTHING
                """,
                (
                    parsed.run_id,
                    parsed.event_id,
                    parsed.execution_id,
                    parsed.implementation,
                    parsed.attempt,
                    parsed.source,
                    parsed.method,
                    parsed.path,
                    parsed.status_code,
                    parsed.duration_ms,
                    parsed.configured_latency_ms,
                    parsed.fault,
                    parsed.correlation_id,
                    parsed.requested_at,
                    parsed.source_uuid,
                ),
            )
            if cur.rowcount == 1:
                inserted += 1
            else:
                duplicates += 1
    return IngestStats(inserted=inserted, duplicates=duplicates, skipped_no_correlation=skipped)
