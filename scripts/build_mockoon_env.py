#!/usr/bin/env python3
"""Build Mockoon environment files from the fixed enrichment catalogue (3.1/3.5).

Deterministic: fixed UUIDv5 identifiers, catalogue order preserved from
``domains.json``, canonical JSON output. Re-running reproduces the
committed environment files byte-for-byte.

Spike outcome (2026-12-05, mockoon/cli:9.11.0): hand-authored CRUD-route +
data-bucket environments returned empty 200 bodies across seven probed
variants, so the documented fallback is used — one regular route per
catalogue domain with the exact contract payload, plus header-rule
responses (429 / malformed / slow) layered on each route. See
``docs/operations/mockoon-spike.md``.

Scenario environments (fault configs in ``configs/faults``):

* ``none`` — catalogue routes + spike-probe rule responses keyed on
  ``X-FlowBench-Scenario`` (rate-limit / malformed / slow).
* ``rate-limit`` — attempt 1 → 429 + Retry-After (config fail_attempts=1).
* ``temp-outage`` — attempts 1-2 → 503 (config fail_attempts=2).
* ``timeout`` — attempt 1 delayed 5000 ms (config delay_ms), then catalogue.
* ``malformed`` — attempts 1-2 → invalid JSON (initial + one retry;
  the conforming degraded expectation per 1.3/H7).
* ``persistent-outage`` — every attempt → 503 (config always_fail).

Default responses carry the profile enrichment latency (25 ms, small
profile) so configured latency is observable end-to-end (0.5).
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from flowbench.console import out

REPO_ROOT = Path(__file__).resolve().parents[1]
CATALOGUE_PATH = REPO_ROOT / "mockoon" / "catalog" / "domains.json"
ENVIRONMENTS_DIR = REPO_ROOT / "mockoon" / "environments"
_NAMESPACE = uuid.UUID("9f1c2a4e-6b3d-4e5f-8a7b-1c2d3e4f5a6b")
DEFAULT_LATENCY_MS = 25
SLOW_LATENCY_MS = 1500
SCENARIOS = ("none", "rate-limit", "temp-outage", "timeout", "malformed", "persistent-outage")


def _uuid(key: str) -> str:
    return str(uuid.uuid5(_NAMESPACE, key))


def _response(
    key: str,
    *,
    body: str,
    status: int,
    default: bool,
    latency: int = 0,
    headers: list[dict[str, str]] | None = None,
    rules: list[dict[str, Any]] | None = None,
    rules_operator: str = "OR",
    disable_templating: bool = False,
) -> dict[str, Any]:
    return {
        "uuid": _uuid(f"response:{key}"),
        "body": body,
        "latency": latency,
        "statusCode": status,
        "label": key,
        "headers": headers or [{"key": "Content-Type", "value": "application/json"}],
        "filePath": "",
        "sendFileAsBody": False,
        "disableTemplating": disable_templating,
        "rules": rules or [],
        "rulesOperator": rules_operator,
        "fallbackTo404": False,
        "default": default,
        "databucketID": "",
        "bodyType": "INLINE",
        "crudKey": "id",
        "callbacks": [],
    }


def _header_rule(header: str, value: str, operator: str = "equals") -> dict[str, Any]:
    return {
        "target": "header",
        "modifier": header,
        "value": value,
        "operator": operator,
        "invert": False,
    }


def _fault_responses(domain: str, payload: str, scenario: str) -> list[dict[str, Any]]:
    """Scenario fault responses for one domain route (default excluded)."""
    if scenario == "none":
        return [
            _response(
                f"{domain}:spike-rate-limited",
                body='{"error": "rate_limited"}',
                status=429,
                default=False,
                headers=[
                    {"key": "Content-Type", "value": "application/json"},
                    {"key": "Retry-After", "value": "1"},
                ],
                rules=[
                    _header_rule("X-FlowBench-Scenario", "rate-limit-spike"),
                    _header_rule("X-FlowBench-Attempt", "^[12]$", "regex"),
                ],
                rules_operator="AND",
            ),
            _response(
                f"{domain}:spike-malformed",
                body="not-json{{{",
                status=200,
                default=False,
                rules=[_header_rule("X-FlowBench-Scenario", "malformed-spike")],
                disable_templating=True,
            ),
            _response(
                f"{domain}:spike-slow",
                body=payload,
                status=200,
                default=False,
                latency=SLOW_LATENCY_MS,
                rules=[_header_rule("X-FlowBench-Scenario", "slow-spike")],
            ),
        ]
    if scenario == "rate-limit":
        return [
            _response(
                f"{domain}:rate-limited",
                body='{"error": "rate_limited"}',
                status=429,
                default=False,
                headers=[
                    {"key": "Content-Type", "value": "application/json"},
                    {"key": "Retry-After", "value": "1"},
                ],
                rules=[_header_rule("X-FlowBench-Attempt", "^1$", "regex")],
            )
        ]
    if scenario == "temp-outage":
        return [
            _response(
                f"{domain}:temp-outage",
                body='{"error": "enrichment_unavailable"}',
                status=503,
                default=False,
                rules=[_header_rule("X-FlowBench-Attempt", "^[12]$", "regex")],
            )
        ]
    if scenario == "timeout":
        return [
            _response(
                f"{domain}:timeout",
                body=payload,
                status=200,
                default=False,
                latency=5000,
                rules=[_header_rule("X-FlowBench-Attempt", "^1$", "regex")],
            )
        ]
    if scenario == "malformed":
        return [
            _response(
                f"{domain}:malformed",
                body="not-json{{{",
                status=200,
                default=False,
                rules=[_header_rule("X-FlowBench-Attempt", "^[12]$", "regex")],
                disable_templating=True,
            )
        ]
    return []  # persistent-outage: the default response itself is the fault


def _domain_route(item: dict[str, Any], scenario: str) -> dict[str, Any]:
    domain = str(item["domain"])
    payload = json.dumps(item, ensure_ascii=False, sort_keys=True)
    if scenario == "persistent-outage":
        responses = [
            _response(
                f"{domain}:persistent-outage",
                body='{"error": "enrichment_unavailable"}',
                status=503,
                default=True,
            )
        ]
    else:
        responses = [
            _response(
                f"{domain}:catalogue",
                body=payload,
                status=200,
                default=True,
                latency=DEFAULT_LATENCY_MS,
            ),
            *_fault_responses(domain, payload, scenario),
        ]
    return {
        "uuid": _uuid(f"route:{domain}"),
        "type": "http",
        "documentation": f"Fixed catalogue enrichment for {domain}.",
        "method": "get",
        "endpoint": f"enrich/{domain}",
        "responses": responses,
        "responseMode": None,
        "streamingMode": None,
        "streamingInterval": 0,
    }


def build_environment(scenario: str) -> dict[str, Any]:
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario env: {scenario!r}")
    catalogue = json.loads(CATALOGUE_PATH.read_text(encoding="utf-8"))
    routes = [_domain_route(item, scenario) for item in catalogue]
    return {
        "uuid": _uuid(f"environment:{scenario}"),
        "lastMigration": 33,
        "name": f"flowbench-enrichment-{scenario}",
        "endpointPrefix": "",
        "latency": 0,
        "port": 8080,
        "routes": routes,
        "proxyMode": False,
        "proxyHost": "",
        "cors": True,
        "headers": [{"key": "Content-Type", "value": "application/json"}],
        "proxyReqHeaders": [],
        "proxyResHeaders": [],
        "proxyRemovePrefix": False,
        "hostname": "",
        "tlsOptions": {
            "enabled": False,
            "type": "CERT",
            "pfxPath": "",
            "certPath": "",
            "keyPath": "",
            "caPath": "",
            "passphrase": "",
        },
        "data": [],
        "folders": [],
        "rootChildren": [{"type": "route", "uuid": route["uuid"]} for route in routes],
        "callbacks": [],
    }


def write_environments() -> dict[str, Path]:
    written: dict[str, Path] = {}
    for scenario in SCENARIOS:
        env = build_environment(scenario)
        path = ENVIRONMENTS_DIR / f"{scenario}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(env, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        written[scenario] = path
    return written


def main() -> int:
    for scenario, path in sorted(write_environments().items()):
        out(f"wrote {path} ({scenario})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
