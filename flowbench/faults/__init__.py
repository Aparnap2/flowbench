"""Queue-mode fault experiments (mechanism probes).

Run ``python -m flowbench.faults list`` for the scenario names and
``python -m flowbench.faults run --scenario worker-interruption`` to execute
one. These probes measure the native n8n queue deployment; they do not claim a
verified business outcome.
"""

from __future__ import annotations

from flowbench.faults.model import (
    BusinessOutcome,
    ExecutionOutcome,
    Observation,
    QueueSnapshot,
    SideEffectOutcome,
    classify_execution,
    classify_side_effect,
    summarise,
)
from flowbench.faults.scenarios import SCENARIOS, ScenarioSpec, run_scenario, scenario_names

__all__ = [
    "SCENARIOS",
    "BusinessOutcome",
    "ExecutionOutcome",
    "Observation",
    "QueueSnapshot",
    "ScenarioSpec",
    "SideEffectOutcome",
    "classify_execution",
    "classify_side_effect",
    "run_scenario",
    "scenario_names",
    "summarise",
]
