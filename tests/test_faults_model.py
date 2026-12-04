"""Unit tests for the fault-experiment model and probe definitions.

These do not touch Docker. The Docker-facing scenarios are integration work and
are exercised by ``python -m flowbench.faults run``; the logic that turns raw
rows into verdicts is tested here so a wrong classification cannot hide behind a
green container.
"""

from __future__ import annotations

import pytest
from flowbench.faults.model import (
    BusinessOutcome,
    ExecutionOutcome,
    Observation,
    QueueSnapshot,
    SideEffectOutcome,
    classify_execution,
    classify_group,
    classify_side_effect,
    summarise,
)
from flowbench.faults.scenarios import SCENARIOS, scenario_names
from flowbench.faults.workflows import ProbeKind, definition, probe_name, probe_path


@pytest.mark.parametrize(
    ("status", "finished", "expected"),
    [
        ("success", True, ExecutionOutcome.SUCCESS),
        ("success", False, ExecutionOutcome.PENDING),
        ("crashed", False, ExecutionOutcome.CRASHED),
        ("crashed", True, ExecutionOutcome.CRASHED),
        ("error", False, ExecutionOutcome.FAILED),
        ("canceled", True, ExecutionOutcome.CANCELED),
        ("new", False, ExecutionOutcome.PENDING),
        ("running", False, ExecutionOutcome.PENDING),
        ("waiting", False, ExecutionOutcome.PENDING),
        ("something-new", False, ExecutionOutcome.UNRESOLVED),
        (None, None, ExecutionOutcome.UNRESOLVED),
        ("success", None, ExecutionOutcome.UNRESOLVED),
    ],
)
def test_execution_classification(
    status: str | None, finished: bool | None, expected: ExecutionOutcome
) -> None:
    assert classify_execution(status, finished) is expected


@pytest.mark.parametrize(
    ("attempts", "expected"),
    [
        (None, SideEffectOutcome.NOT_MEASURED),
        (0, SideEffectOutcome.ABSENT),
        (1, SideEffectOutcome.EXACTLY_ONCE),
        (2, SideEffectOutcome.DUPLICATED),
    ],
)
def test_side_effect_classification(attempts: int | None, expected: SideEffectOutcome) -> None:
    assert classify_side_effect(attempts) is expected


def test_group_classification_uses_worst_outcome() -> None:
    assert classify_group([]) is ExecutionOutcome.UNRESOLVED
    assert classify_group(["success", "success"]) is ExecutionOutcome.SUCCESS
    assert classify_group(["success", "running"]) is ExecutionOutcome.PENDING
    assert classify_group(["success", "error"]) is ExecutionOutcome.FAILED
    assert classify_group(["success", "error", "crashed"]) is ExecutionOutcome.CRASHED
    assert classify_group(["success", "canceled"]) is ExecutionOutcome.CANCELED


def test_summary_counts_every_dimension() -> None:
    observation = Observation(
        scenario="worker-interruption",
        repetition=1,
        event_id="e",
        execution_id=1,
        execution_status="crashed",
        execution_outcome=ExecutionOutcome.CRASHED,
        business_outcome=BusinessOutcome.NOT_MEASURED,
        side_effect_attempts=None,
        side_effect_outcome=SideEffectOutcome.NOT_MEASURED,
        queue_during=QueueSnapshot(wait=1),
        queue_after=QueueSnapshot(),
    )
    summary = summarise((observation,))
    assert summary["execution"] == {"crashed": 1}
    assert summary["business"] == {"not_measured": 1}
    assert summary["side_effect"] == {"not_measured": 1}


def test_observation_serialises_enums_as_strings() -> None:
    observation = Observation(
        scenario="crash-after-crm-write",
        repetition=1,
        event_id="e",
        execution_id=2,
        execution_status="crashed",
        execution_outcome=ExecutionOutcome.CRASHED,
        business_outcome=BusinessOutcome.NOT_MEASURED,
        side_effect_attempts=1,
        side_effect_outcome=SideEffectOutcome.EXACTLY_ONCE,
        queue_during=QueueSnapshot(),
        queue_after=QueueSnapshot(wait=0, active=0),
    )
    payload = observation.to_dict()
    assert payload["execution_outcome"] == "crashed"
    assert payload["business_outcome"] == "not_measured"
    assert payload["side_effect_outcome"] == "exactly_once"


def test_probe_names_are_versioned_and_paths_match() -> None:
    for kind in ProbeKind:
        name = probe_name(kind)
        assert name.startswith(f"fbprobe-{kind.value}-v")
        assert probe_path(kind) == name


def test_probe_definitions_have_the_expected_node_chain() -> None:
    chains = {
        ProbeKind.FAST: ["Webhook", "Done"],
        ProbeKind.SINK: ["Webhook", "Sink", "Done"],
        ProbeKind.HOLD: ["Webhook", "Hold", "Done"],
        ProbeKind.SINK_HOLD: ["Webhook", "Sink", "Hold", "Done"],
    }
    for kind, expected in chains.items():
        payload = definition(kind)[0]
        assert [node["name"] for node in payload["nodes"]] == expected
        assert payload["active"] is False
        assert payload["settings"] == {"executionOrder": "v1"}


def test_sink_probe_writes_only_to_the_probe_schema() -> None:
    payload = definition(ProbeKind.SINK)[0]
    sink = next(node for node in payload["nodes"] if node["name"] == "Sink")
    query = sink["parameters"]["query"]
    assert "probe.side_effect_attempt" in query
    assert "$json.body.event_id" in query


def test_scenario_registry_is_complete_and_consistent() -> None:
    assert set(scenario_names()) == {
        "worker-interruption",
        "main-interruption",
        "crash-after-crm-write",
        "redis-interruption",
    }
    for name, spec in SCENARIOS.items():
        assert spec.name == name
        assert spec.injected
        assert spec.probes
