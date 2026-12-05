"""Static checks for Mockoon catalogue and environment files (task 3.1)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

from flowbench.contract import parse_enrichment

REPO_ROOT = Path(__file__).resolve().parents[1]
CATALOGUE = REPO_ROOT / "mockoon" / "catalog" / "domains.json"
ENVIRONMENTS = REPO_ROOT / "mockoon" / "environments"


def _load_builder() -> Any:
    spec = importlib.util.spec_from_file_location(
        "build_mockoon_env", REPO_ROOT / "scripts" / "build_mockoon_env.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _catalogue() -> list[dict[str, Any]]:
    data = json.loads(CATALOGUE.read_text(encoding="utf-8"))
    assert isinstance(data, list)
    return data


def _environment(name: str) -> dict[str, Any]:
    data = json.loads((ENVIRONMENTS / f"{name}.json").read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def test_catalogue_items_satisfy_the_frozen_enrichment_contract() -> None:
    catalogue = _catalogue()
    assert len(catalogue) >= 8
    for item in catalogue:
        parsed = parse_enrichment(item)  # raises if contract-exactness breaks
        assert parsed.domain == item["domain"]


def test_committed_environments_match_builder_output() -> None:
    builder = _load_builder()
    for scenario in ("none", "rate-limit"):
        committed = (ENVIRONMENTS / f"{scenario}.json").read_text(encoding="utf-8")
        rebuilt = (
            json.dumps(
                builder.build_environment(scenario),
                indent=2,
                sort_keys=True,
                ensure_ascii=False,
            )
            + "\n"
        )
        assert committed == rebuilt, f"{scenario}.json is stale; rerun the builder"


def test_no_randomness_sources_in_mockoon_artifacts() -> None:
    for path in [CATALOGUE, ENVIRONMENTS / "none.json", ENVIRONMENTS / "rate-limit.json"]:
        text = path.read_text(encoding="utf-8").casefold()
        assert "faker" not in text, f"{path.name} references faker"
        assert "oneof" not in text, f"{path.name} references oneOf"


def test_each_catalogue_domain_has_a_contract_exact_route() -> None:
    env = _environment("none")
    routes = {r["endpoint"]: r for r in env["routes"]}
    for item in _catalogue():
        route = routes[f"enrich/{item['domain']}"]
        defaults = [r for r in route["responses"] if r["default"]]
        assert len(defaults) == 1
        body = json.loads(defaults[0]["body"])
        assert body == item
        assert parse_enrichment(body).domain == item["domain"]


def test_none_environment_has_spike_rule_responses() -> None:
    env = _environment("none")
    route = env["routes"][0]
    labels = {r["label"].split(":")[-1] for r in route["responses"]}
    assert {"rate-limited", "malformed-spike", "slow-spike"} <= labels
    slow = next(r for r in route["responses"] if r["label"].endswith("slow-spike"))
    assert slow["latency"] >= 1000


def test_rate_limit_environment_limits_attempts_without_scenario_header() -> None:
    env = _environment("rate-limit")
    route = env["routes"][0]
    limited = [r for r in route["responses"] if r["statusCode"] == 429]
    assert len(limited) == 1
    assert limited[0]["rules"][0]["modifier"] == "X-FlowBench-Attempt"
