"""Live Mockoon spike regression tests (task 3.1).

Require the compose ``mockoon`` service (``docker compose up -d mockoon``).
Skipped when unreachable so the PostgreSQL-only CI integration job stays
green; evidence from the 2026-12-05 spike run is recorded in
``docs/operations/mockoon-spike.md``.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

import httpx
import pytest
from flowbench.contract import EnrichmentValidationError, parse_enrichment
from flowbench.db import ensure_env_loaded, reset_env_cache
from simulator.ingest import fetch_mockoon_transactions

pytestmark = pytest.mark.integration

BASE_HEADERS = {
    "X-FlowBench-Run-Id": "spike-test-run",
    "X-FlowBench-Event-Id": "evt-spike-test",
    "X-FlowBench-Attempt": "1",
}


@pytest.fixture(scope="module")
def mockoon_base() -> str:
    reset_env_cache()
    ensure_env_loaded()
    port = os.environ.get("MOCKOON_PORT", "18080")
    base = f"http://127.0.0.1:{port}"
    try:
        httpx.get(f"{base}/enrich/acme.example", timeout=3.0)
    except httpx.HTTPError:
        pytest.skip(f"mockoon not reachable at {base}; run: docker compose up -d mockoon")
    return base


def _get(client: httpx.Client, path: str, headers: dict[str, str]) -> httpx.Response:
    return client.get(path, headers=headers)


def test_catalogue_payload_is_deterministic_and_contract_exact(
    mockoon_base: str,
) -> None:
    with httpx.Client(base_url=mockoon_base, timeout=10.0) as client:
        first = _get(client, "/enrich/acme.example", BASE_HEADERS)
        second = _get(client, "/enrich/acme.example", BASE_HEADERS)
    assert first.status_code == 200
    assert first.content == second.content
    parsed = parse_enrichment(first.json())
    assert parsed.domain == "acme.example"
    assert parsed.company_size == "mid"


def test_rate_limit_rule_targets_attempt(mockoon_base: str) -> None:
    with httpx.Client(base_url=mockoon_base, timeout=10.0) as client:
        statuses = []
        for attempt in ("1", "2", "3"):
            resp = _get(
                client,
                "/enrich/acme.example",
                {
                    **BASE_HEADERS,
                    "X-FlowBench-Scenario": "rate-limit-spike",
                    "X-FlowBench-Attempt": attempt,
                },
            )
            statuses.append(resp.status_code)
            if attempt == "1":
                assert resp.headers.get("retry-after") == "1"
    assert statuses == [429, 429, 200]


def test_malformed_rule_body_is_rejected_by_the_contract(mockoon_base: str) -> None:
    with httpx.Client(base_url=mockoon_base, timeout=10.0) as client:
        resp = _get(
            client,
            "/enrich/acme.example",
            {**BASE_HEADERS, "X-FlowBench-Scenario": "malformed-spike"},
        )
    assert resp.status_code == 200
    with pytest.raises((json.JSONDecodeError, EnrichmentValidationError)):
        parse_enrichment(json.loads(resp.text))


def test_slow_rule_latency_is_observable(mockoon_base: str) -> None:
    with httpx.Client(base_url=mockoon_base, timeout=15.0) as client:
        started = time.monotonic()
        resp = _get(
            client,
            "/enrich/acme.example",
            {**BASE_HEADERS, "X-FlowBench-Scenario": "slow-spike"},
        )
        elapsed_ms = (time.monotonic() - started) * 1000.0
    assert resp.status_code == 200
    assert elapsed_ms >= 1400


def test_unknown_domain_is_404(mockoon_base: str) -> None:
    with httpx.Client(base_url=mockoon_base, timeout=10.0) as client:
        resp = _get(client, "/enrich/unknown-domain.example", BASE_HEADERS)
    assert resp.status_code == 404


def test_transaction_logs_are_ingestible_with_attempt_headers(
    mockoon_base: str,
) -> None:
    token = os.environ.get("MOCKOON_ADMIN_API_TOKEN", "flowbench-local-admin-token")
    with httpx.Client(base_url=mockoon_base, timeout=10.0) as client:
        _get(client, "/enrich/acme.example", {**BASE_HEADERS, "X-FlowBench-Attempt": "3"})
    # Page through the whole ring: page 1 returns the oldest entries, and
    # healthchecks accumulate faster than benchmark traffic.
    entries = fetch_mockoon_transactions(mockoon_base, token, page_size=200)
    attempts_seen: set[Any] = set()
    for entry in entries:
        for header in entry.get("request", {}).get("headers", []):
            if str(header.get("key", "")).lower() == "x-flowbench-attempt":
                attempts_seen.add(header.get("value"))
    assert "3" in attempts_seen
