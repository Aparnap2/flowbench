"""Unit tests for structured logging and correlation propagation (no network)."""

from __future__ import annotations

import io
import json
import re
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import structlog
from flowbench.logging import (
    BASE_FIELDS,
    CORRELATION_FIELDS,
    CORRELATION_HEADER,
    REDACTED,
    CorrelationMiddleware,
    configure_logging,
    correlate,
    current,
    derive_correlation_id,
    from_headers,
    from_receipt,
    get_logger,
    new_correlation_id,
    normalise,
    outbound_headers,
    redact,
    reset_logging,
)
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.types import ASGIApp

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _clean_logging() -> Iterator[None]:
    structlog.contextvars.clear_contextvars()
    reset_logging()
    yield
    structlog.contextvars.clear_contextvars()
    reset_logging()


def _records(buffer: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buffer.getvalue().splitlines() if line]


def test_log_line_is_json_with_a_stable_schema() -> None:
    buffer = io.StringIO()
    configure_logging(component="controller", stream=buffer)
    logger = get_logger("controller")

    logger.info("run.started", run_id="run-1")

    (record,) = _records(buffer)
    for field in BASE_FIELDS:
        assert field in record
    for field in CORRELATION_FIELDS:
        assert field in record
    assert record["component"] == "controller"
    assert record["event"] == "run.started"
    assert record["level"] == "info"
    assert record["run_id"] == "run-1"
    assert record["correlation_id"] is None


def test_timestamp_is_utc() -> None:
    buffer = io.StringIO()
    configure_logging(stream=buffer)

    get_logger().info("tick")

    (record,) = _records(buffer)
    timestamp = datetime.fromisoformat(str(record["timestamp"]).replace("Z", "+00:00"))
    assert timestamp.utcoffset() == timedelta(0)


def test_correlation_id_is_deterministic_for_an_event() -> None:
    first = derive_correlation_id("run-1", "event-1")
    second = derive_correlation_id("run-1", "event-1")

    assert first == second
    assert first != derive_correlation_id("run-1", "event-2")
    assert first != derive_correlation_id("run-2", "event-1")


def test_redelivery_after_restart_recomputes_the_same_correlation_id() -> None:
    # A restarted worker has no in-memory context, only the durable receipt.
    with correlate(run_id="run-1", event_id="event-1", attempt=1) as before:
        first = before.correlation_id
    structlog.contextvars.clear_contextvars()

    with correlate(run_id="run-1", event_id="event-1", attempt=2) as after:
        second = after.correlation_id

    assert first == second == "run-1:event-1"


def test_explicit_correlation_id_is_never_replaced() -> None:
    with correlate(run_id="run-1", event_id="event-1", correlation_id="trace-abc") as context:
        assert context.correlation_id == "trace-abc"
        assert current()["correlation_id"] == "trace-abc"


def test_missing_correlation_is_minted_once_per_context() -> None:
    with correlate(run_id="run-1") as context:
        assert context.correlation_id
        assert context.correlation_id != new_correlation_id()
        assert current()["correlation_id"] == context.correlation_id


def test_context_is_cleared_after_the_block() -> None:
    with correlate(run_id="run-1", event_id="event-1"):
        assert current()["run_id"] == "run-1"
    assert current() == {}


def test_headers_round_trip_case_insensitively() -> None:
    with correlate(
        run_id="run-1",
        event_id="event-1",
        implementation="python",
        attempt=3,
        scenario="none",
    ):
        headers = outbound_headers()

    assert headers["X-FlowBench-Run-Id"] == "run-1"
    assert headers["X-FlowBench-Event-Id"] == "event-1"
    assert headers["X-FlowBench-Correlation-Id"] == "run-1:event-1"
    assert headers["X-FlowBench-Attempt"] == "3"

    lowered = {key.lower(): value for key, value in headers.items()}
    parsed = from_headers(lowered)
    assert parsed["run_id"] == "run-1"
    assert parsed["attempt"] == 3
    assert parsed["correlation_id"] == "run-1:event-1"


def test_credential_and_pii_values_are_redacted_recursively() -> None:
    buffer = io.StringIO()
    configure_logging(stream=buffer)

    get_logger().info(
        "crm.call",
        dsn="postgresql://user:hunter2@localhost:5433/db",
        headers={"Authorization": "Bearer abc.def.ghi"},
        payload={
            "email": "lead@example.com",
            "phone": "+15551234567",
            "full_name": "Ada Lovelace",
            "company": "Analytical Engines",
        },
        api_token="super-secret",
    )

    (record,) = _records(buffer)
    assert REDACTED in str(record["dsn"])
    assert "hunter2" not in json.dumps(record)
    assert record["headers"]["Authorization"] == REDACTED
    assert record["payload"]["email"] == REDACTED
    assert record["payload"]["phone"] == REDACTED
    assert record["payload"]["full_name"] == REDACTED
    assert record["payload"]["company"] == "Analytical Engines"
    assert record["api_token"] == REDACTED


def test_redact_handles_lists_and_bearer_tokens() -> None:
    cleaned = redact(
        {
            "attempts": [
                {"authorization": "Bearer one"},
                {"authorization": "Bearer two"},
            ],
            "note": "Bearer top-secret",
        }
    )
    assert cleaned["attempts"][0]["authorization"] == REDACTED
    assert cleaned["attempts"][1]["authorization"] == REDACTED
    assert "top-secret" not in cleaned["note"]


def test_attempt_and_duration_are_coerced() -> None:
    cleaned = normalise(
        {"run_id": "run-1", "event_id": "event-1", "attempt": "4", "duration_ms": "12.5"}
    )
    assert cleaned["attempt"] == 4
    assert cleaned["duration_ms"] == 12.5
    assert normalise({"attempt": "not-a-number"}).get("attempt") is None


def _app() -> Starlette:
    async def work(request: Request) -> JSONResponse:
        return JSONResponse(current())

    return Starlette(routes=[Route("/work", work)])


async def _call(app: ASGIApp, headers: dict[str, str]) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get("/work", headers=headers)


async def test_middleware_reuses_an_incoming_correlation_id() -> None:
    app = CorrelationMiddleware(_app())

    response = await _call(
        app,
        {
            "X-FlowBench-Run-Id": "run-1",
            "X-FlowBench-Event-Id": "event-1",
            "X-FlowBench-Correlation-Id": "upstream-trace",
            "X-FlowBench-Implementation": "python",
            "X-FlowBench-Attempt": "2",
        },
    )

    assert response.headers[CORRELATION_HEADER] == "upstream-trace"
    body = response.json()
    assert body["correlation_id"] == "upstream-trace"
    assert body["attempt"] == 2
    assert body["implementation"] == "python"
    assert current() == {}


async def test_middleware_derives_correlation_when_absent() -> None:
    app = CorrelationMiddleware(_app())

    response = await _call(
        app,
        {"X-FlowBench-Run-Id": "run-1", "X-FlowBench-Event-Id": "event-1"},
    )

    assert response.headers[CORRELATION_HEADER] == "run-1:event-1"
    assert response.json()["correlation_id"] == "run-1:event-1"


async def test_middleware_mints_a_correlation_when_nothing_is_supplied() -> None:
    app = CorrelationMiddleware(_app())

    response = await _call(app, {})

    correlation_id = response.headers[CORRELATION_HEADER]
    assert correlation_id
    assert response.json()["correlation_id"] == correlation_id


def test_one_event_traces_end_to_end_across_components() -> None:
    """Simulate the propagation contract; live services arrive in phases 3-5."""

    buffer = io.StringIO()
    configure_logging(component="benchmark", stream=buffer)

    # Controller mints the context once.
    with correlate(run_id="run-1", event_id="event-1", implementation="python", attempt=1):
        get_logger("controller").info("event.dispatched")
        headers = outbound_headers()

    # Python implementation receives the headers instead of generating its own.
    with correlate(**from_headers(headers)):
        get_logger("python").info("event.processing")

    # The simulator receives the same propagated headers.
    with correlate(**from_headers(headers)):
        get_logger("crm-simulator").info("crm.write")

    # A worker restart loses in-memory state; the durable receipt rebuilds it.
    structlog.contextvars.clear_contextvars()
    with correlate(run_id="run-1", event_id="event-1", implementation="python", attempt=2):
        get_logger("python").info("event.retried")

    records = _records(buffer)
    assert [record["component"] for record in records] == [
        "controller",
        "python",
        "crm-simulator",
        "python",
    ]
    correlation_ids = {record["correlation_id"] for record in records}
    assert correlation_ids == {"run-1:event-1"}
    assert [record["attempt"] for record in records] == [1, 1, 1, 2]
    assert {record["event_id"] for record in records} == {"event-1"}


def test_source_code_contains_no_bare_print() -> None:
    pattern = re.compile(r"\bprint\s*\(")
    roots = ["flowbench", "benchmark", "simulator", "implementations", "scripts"]
    offenders: list[str] = []
    for root in roots:
        for path in (REPO_ROOT / root).rglob("*.py"):
            if path.name == "console.py":
                continue
            if pattern.search(path.read_text(encoding="utf-8")):
                offenders.append(str(path.relative_to(REPO_ROOT)))
    assert offenders == []


def test_explicit_correlation_id_survives_a_receipt_round_trip() -> None:
    """Ingress accepts an explicit ID; redelivery must reuse it verbatim."""

    with correlate(run_id="run-1", event_id="event-1", correlation_id="caller-trace"):
        receipt = {
            "run_id": "run-1",
            "event_id": "event-1",
            "correlation_id": current()["correlation_id"],
            "implementation": "python",
            "attempt": 1,
        }
    structlog.contextvars.clear_contextvars()

    rebuilt = from_receipt(receipt)
    assert rebuilt["correlation_id"] == "caller-trace"
    assert rebuilt["correlation_id"] != derive_correlation_id("run-1", "event-1")

    with correlate(**rebuilt) as resumed:
        assert resumed.correlation_id == "caller-trace"


def test_legacy_receipt_without_an_id_falls_back_to_derivation() -> None:
    rebuilt = from_receipt({"run_id": "run-1", "event_id": "event-1"})
    assert rebuilt["correlation_id"] == "run-1:event-1"
