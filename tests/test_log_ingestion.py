"""Unit tests for Mockoon transaction parsing and fault classification (3.4)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import respx
from simulator.ingest import (
    classify_crm_fault,
    classify_mockoon_fault,
    fetch_mockoon_transactions,
    load_configured_latencies,
    parse_attempt_header,
    parse_mockoon_transaction,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _entry(
    *,
    headers: list[tuple[str, str]] | None = None,
    status: int = 200,
    body: str = "{}",
    uuid: str = "txn-1",
    response_uuid: str = "resp-1",
) -> dict[str, Any]:
    hdrs = (
        headers
        if headers is not None
        else [
            ("X-FlowBench-Run-Id", "run-1"),
            ("X-FlowBench-Event-Id", "evt-1"),
            ("X-FlowBench-Attempt", "2"),
            ("X-FlowBench-Implementation", "python"),
            ("X-FlowBench-Execution-Id", "exec-1"),
            ("X-FlowBench-Correlation-Id", "corr-1"),
        ]
    )
    return {
        "uuid": uuid,
        "routeResponseUUID": response_uuid,
        "timestampMs": 1796449232542,
        "request": {
            "method": "get",
            "urlPath": "/enrich/acme.example",
            "headers": [{"key": k, "value": v} for k, v in hdrs],
        },
        "response": {"statusCode": status, "body": body},
    }


def test_parse_full_transaction() -> None:
    parsed = parse_mockoon_transaction(_entry(), {"resp-1": 1500})
    assert parsed is not None
    assert parsed.run_id == "run-1"
    assert parsed.event_id == "evt-1"
    assert parsed.execution_id == "exec-1"
    assert parsed.implementation == "python"
    assert parsed.attempt == 2
    assert parsed.source == "enrichment"
    assert parsed.method == "GET"
    assert parsed.status_code == 200
    assert parsed.duration_ms is None
    assert parsed.configured_latency_ms == 1500
    assert parsed.correlation_id == "corr-1"
    assert parsed.source_uuid == "txn-1"
    assert parsed.requested_at.tzinfo is not None


def test_correlation_id_derived_when_absent() -> None:
    entry = _entry(
        headers=[
            ("x-flowbench-run-id", "run-9"),
            ("X-FLOWBENCH-EVENT-ID", "evt-9"),
        ]
    )
    parsed = parse_mockoon_transaction(entry)
    assert parsed is not None
    assert parsed.correlation_id == "run-9:evt-9"
    assert parsed.attempt == 1
    assert parsed.implementation == "unknown"


def test_transactions_without_correlation_headers_are_skipped() -> None:
    entry = _entry(headers=[("host", "127.0.0.1:8080"), ("user-agent", "node")])
    assert parse_mockoon_transaction(entry) is None


def test_attempt_header_parsing() -> None:
    assert parse_attempt_header("3") == 3
    assert parse_attempt_header(None) == 1
    assert parse_attempt_header("junk") == 1
    assert parse_attempt_header("0") == 1
    assert parse_attempt_header("-2") == 1


def test_fault_classification_matrix() -> None:
    assert classify_mockoon_fault("enrichment", 429, "{}") == "http_429"
    assert classify_mockoon_fault("enrichment", 500, "{}") == "http_500"
    assert classify_mockoon_fault("enrichment", 200, "not-json{{{") == "malformed_response"
    assert classify_mockoon_fault("enrichment", 200, "{}") is None
    assert classify_mockoon_fault("crm", 200, "not-json") is None
    assert classify_mockoon_fault("enrichment", None, "") is None

    assert classify_crm_fault(200) is None
    assert classify_crm_fault(409) is None  # business rejection, not a fault
    assert classify_crm_fault(422) == "malformed_request"
    assert classify_crm_fault(503) == "http_503"


def test_configured_latencies_loaded_from_committed_env() -> None:
    latencies = load_configured_latencies([REPO_ROOT / "mockoon" / "environments" / "none.json"])
    assert 1500 in latencies.values()  # slow-spike responses
    assert 25 in latencies.values()  # catalogue responses


@respx.mock
def test_fetch_paginates_until_short_page() -> None:
    def page_handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        if page == 1:
            return httpx.Response(200, json=[{"uuid": "a"}, {"uuid": "b"}])
        if page == 2:
            return httpx.Response(200, json=[{"uuid": "c"}])
        return httpx.Response(200, json=[])

    respx.get("http://mockoon.test/mockoon-admin/logs").mock(side_effect=page_handler)
    entries = fetch_mockoon_transactions("http://mockoon.test", "token", page_size=2)
    assert [e["uuid"] for e in entries] == ["a", "b", "c"]
