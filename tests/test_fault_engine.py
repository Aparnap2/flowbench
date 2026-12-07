"""Unit tests for the deterministic fault engine selection core (task 3.5)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from benchmark.fault_engine import (
    deliveries_for,
    fault_id_for,
    load_scenario_registry,
    mockoon_environment_path,
    plan_attempt_faults,
    select_attempt_fault,
)
from flowbench.config.models import FaultConfig
from flowbench.contract import ScenarioKind

REPO_ROOT = Path(__file__).resolve().parents[1]
ENVIRONMENTS = REPO_ROOT / "mockoon" / "environments"


@pytest.fixture(scope="module")
def registry() -> dict[str, FaultConfig]:
    return load_scenario_registry()


def test_registry_covers_every_scenario_kind(registry: dict[str, FaultConfig]) -> None:
    assert set(registry) == {kind.value for kind in ScenarioKind}
    assert len(registry) == 12


def test_temp_outage_attempt_window(registry: dict[str, FaultConfig]) -> None:
    config = registry["temp-enrichment-outage"]
    for attempt, inject in ((1, True), (2, True), (3, False)):
        decision = select_attempt_fault(config, 42, "evt-1", attempt)
        assert decision.inject is inject
        if inject:
            assert decision.kind == "transient_failure"
            assert decision.status_code == 500


def test_rate_limit_first_attempt_only(registry: dict[str, FaultConfig]) -> None:
    config = registry["rate-limit"]
    first = select_attempt_fault(config, 42, "evt-1", 1)
    assert first.inject is True
    assert first.kind == "rate_limited"
    assert first.status_code == 429
    assert first.retry_after_seconds == 1
    assert select_attempt_fault(config, 42, "evt-1", 2).inject is False


def test_timeout_and_malformed_windows(registry: dict[str, FaultConfig]) -> None:
    timeout = select_attempt_fault(registry["enrichment-timeout"], 42, "evt-1", 1)
    assert timeout.inject is True
    assert timeout.kind == "timeout"
    assert timeout.delay_ms == 5000
    assert select_attempt_fault(registry["enrichment-timeout"], 42, "evt-1", 2).inject is False

    malformed = registry["malformed-enrichment"]
    assert select_attempt_fault(malformed, 42, "evt-1", 1).kind == "malformed_response"
    assert select_attempt_fault(malformed, 42, "evt-1", 2).inject is True
    assert select_attempt_fault(malformed, 42, "evt-1", 3).inject is False


def test_persistent_outage_always_fails(registry: dict[str, FaultConfig]) -> None:
    config = registry["persistent-enrichment-outage"]
    for attempt in (1, 2, 3, 9):
        decision = select_attempt_fault(config, 42, "evt-1", attempt)
        assert decision.inject is True
        assert decision.status_code == 503


def test_crm_timeout_first_attempt_delayed_504(registry: dict[str, FaultConfig]) -> None:
    config = registry["crm-timeout"]
    first = select_attempt_fault(config, 42, "evt-1", 1)
    assert first.inject is True
    assert first.delay_ms == 5000
    assert first.status_code == 504
    assert select_attempt_fault(config, 42, "evt-1", 2).inject is False


def test_none_and_lifecycle_scenarios_do_not_inject_attempts(
    registry: dict[str, FaultConfig],
) -> None:
    for name in (
        "none",
        "duplicate-delivery",
        "worker-interruption",
        "main-interruption",
        "redis-interruption",
        "crash-after-crm-write",
    ):
        for attempt in (1, 2, 3):
            assert select_attempt_fault(registry[name], 42, "evt-1", attempt).inject is False


def test_plan_is_deterministic_and_seed_stamps_fault_ids(
    registry: dict[str, FaultConfig],
) -> None:
    config = registry["temp-enrichment-outage"]
    first = plan_attempt_faults(config, 42, ["evt-1", "evt-2"])
    second = plan_attempt_faults(config, 42, ["evt-1", "evt-2"])
    assert first == second
    assert len(first) == 6
    other_seed = plan_attempt_faults(config, 43, ["evt-1", "evt-2"])
    assert [d.inject for d in first] == [d.inject for d in other_seed]
    assert first[0].fault_id != other_seed[0].fault_id
    assert first[0].fault_id == fault_id_for("temp-enrichment-outage", 42, "evt-1", 1)


def test_deliveries_for_duplicate_scenario(registry: dict[str, FaultConfig]) -> None:
    assert deliveries_for(registry["duplicate-delivery"], 1) == 2
    assert deliveries_for(registry["none"], 1) == 1
    assert deliveries_for(registry["none"], 2) == 2


def test_mockoon_environment_mapping_exists_for_all_configs() -> None:
    registry = load_scenario_registry()
    env_names = {config.mockoon_env for config in registry.values()}
    for env_name in env_names:
        config = next(c for c in registry.values() if c.mockoon_env == env_name)
        path = mockoon_environment_path(config.name, ENVIRONMENTS)
        assert path.exists(), f"missing env file for {env_name}"


def test_persistent_environment_default_response_is_503() -> None:
    env = json.loads((ENVIRONMENTS / "persistent-outage.json").read_text(encoding="utf-8"))
    for route in env["routes"]:
        defaults = [r for r in route["responses"] if r["default"]]
        assert len(defaults) == 1
        assert defaults[0]["statusCode"] == 503
