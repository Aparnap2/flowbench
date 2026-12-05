#!/usr/bin/env python3
"""Mockoon capability spike probe (task 3.1): empirical evidence, not vibes.

Probes the running enrichment simulator and prints one JSON evidence object
per check. Exit code 0 iff every check passes. Used to produce the spike
evidence table in ``docs/operations/mockoon-spike.md``; the same assertions
live in ``tests/test_mockoon_spike.py`` for regression coverage.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any

import httpx
from flowbench.console import out
from flowbench.contract import parse_enrichment


def _get(client: httpx.Client, path: str, headers: dict[str, str]) -> tuple[httpx.Response, float]:
    started = time.monotonic()
    response = client.get(path, headers=headers)
    return response, (time.monotonic() - started) * 1000.0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:18080")
    parser.add_argument("--admin-token", default=None)
    args = parser.parse_args(argv)
    from flowbench.db import ensure_env_loaded

    ensure_env_loaded()
    admin_token = args.admin_token or os.environ.get(
        "MOCKOON_ADMIN_API_TOKEN", "flowbench-local-admin-token"
    )

    results: list[dict[str, Any]] = []

    def record(name: str, ok: bool, **detail: Any) -> None:
        results.append({"check": name, "ok": ok, **detail})

    base_headers = {
        "X-FlowBench-Run-Id": "spike-run",
        "X-FlowBench-Event-Id": "evt-spike-1",
        "X-FlowBench-Attempt": "1",
    }
    with httpx.Client(base_url=args.base_url, timeout=10.0) as client:
        # 1. Catalogue determinism + contract-exact payload.
        first, _ = _get(client, "/enrich/acme.example", base_headers)
        second, elapsed_ms = _get(client, "/enrich/acme.example", base_headers)
        payload_ok = False
        try:
            parsed = parse_enrichment(first.json())
            payload_ok = parsed.domain == "acme.example"
        except Exception:
            payload_ok = False
        record(
            "catalogue_payload_contract_exact_and_repeatable",
            first.status_code == 200 and first.content == second.content and payload_ok,
            status=first.status_code,
            elapsed_ms=round(elapsed_ms, 1),
            body=first.text,
        )

        # 2. Rate-limit rule targets event+attempt (attempts 1-2 -> 429, 3 -> 200).
        limited = []
        for attempt in ("1", "2", "3"):
            headers = {
                **base_headers,
                "X-FlowBench-Scenario": "rate-limit-spike",
                "X-FlowBench-Attempt": attempt,
            }
            resp, _ = _get(client, "/enrich/acme.example", headers)
            limited.append((attempt, resp.status_code, resp.headers.get("retry-after")))
        record(
            "rate_limit_rule_targets_event_and_attempt",
            [s for _, s, _ in limited] == [429, 429, 200] and limited[0][2] == "1",
            attempts=limited,
        )

        # 3. Malformed rule returns a non-contract body.
        resp, _ = _get(
            client,
            "/enrich/acme.example",
            {**base_headers, "X-FlowBench-Scenario": "malformed-spike"},
        )
        malformed_rejected = True
        try:
            parse_enrichment(json.loads(resp.text))
            malformed_rejected = False
        except Exception:
            malformed_rejected = True
        record(
            "malformed_rule_body_rejected_by_contract",
            resp.status_code == 200 and malformed_rejected,
            status=resp.status_code,
            body=resp.text,
        )

        # 4. Slow rule latency is observable.
        resp, slow_ms = _get(
            client,
            "/enrich/acme.example",
            {**base_headers, "X-FlowBench-Scenario": "slow-spike"},
        )
        record(
            "slow_rule_latency_observable",
            resp.status_code == 200 and slow_ms >= 1400,
            elapsed_ms=round(slow_ms, 1),
        )

        # 5. Unknown domain is an honest 404 (no route, no invented data).
        resp, _ = _get(client, "/enrich/unknown-domain.example", base_headers)
        record("unknown_domain_404", resp.status_code == 404, status=resp.status_code)

        # 6. Transaction logs ingestible and attempts distinguishable.
        logs_resp = client.get(
            "/mockoon-admin/logs?limit=100",
            headers={"Authorization": f"Bearer {admin_token}"},
        )
        logs = logs_resp.json() if logs_resp.status_code == 200 else []
        attempts_seen = set()
        for entry in logs:
            for header in entry.get("request", {}).get("headers", []):
                if header.get("key", "").lower() == "x-flowbench-attempt":
                    attempts_seen.add(header.get("value"))
        record(
            "transaction_logs_ingestible_with_attempt_headers",
            logs_resp.status_code == 200 and len(logs) > 0 and "3" in attempts_seen,
            status=logs_resp.status_code,
            entries=len(logs),
            attempts_seen=sorted(attempts_seen),
        )

    for entry in results:
        out(json.dumps(entry, sort_keys=True))
    failed = [r["check"] for r in results if not r["ok"]]
    out(f"SPIKE: {len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
