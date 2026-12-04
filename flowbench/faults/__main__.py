"""CLI for the queue-mode fault experiments.

Usage::

    python -m flowbench.faults list
    python -m flowbench.faults run --scenario worker-interruption --repetitions 2
    python -m flowbench.faults run --scenario all --output reports/tmp/faults.json
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from flowbench.console import out
from flowbench.faults.docker import Docker
from flowbench.faults.harness import ProbeHarness, StackConfig
from flowbench.faults.model import FaultReport, Observation, summarise
from flowbench.faults.scenarios import SCENARIOS, run_scenario, scenario_names


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="flowbench.faults")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list", help="list the available scenarios")

    run = sub.add_parser("run", help="inject one fault or all of them")
    run.add_argument(
        "--scenario",
        default="all",
        help="scenario name or 'all'",
    )
    run.add_argument("--repetitions", type=int, default=1, help="runs per scenario")
    run.add_argument(
        "--phase",
        choices=["both", "enqueue", "execution"],
        default="both",
        help="redis-interruption only: run one sub-probe or both",
    )
    run.add_argument(
        "--output",
        type=Path,
        default=None,
        help="write the JSON report here (default: reports/tmp/faults-<utc>.json)",
    )
    return parser


def _print_observation(observation: Observation) -> None:
    recovery = (
        "-" if observation.recovery_seconds is None else f"{observation.recovery_seconds:.1f}s"
    )
    side_effect = "-"
    if observation.side_effect_attempts is not None:
        side_effect = f"{observation.side_effect_attempts}x"
    out(
        f"  rep {observation.repetition}: execution={observation.execution_outcome}"
        f" status={observation.execution_status!r} business={observation.business_outcome}"
        f" side_effect={observation.side_effect_outcome}({side_effect})"
        f" recovery={recovery} retries={observation.retry_attempts}"
    )
    if observation.notes:
        for note in observation.notes:
            out(f"    note: {note}")


def _run_one(
    harness: ProbeHarness,
    scenario: str,
    repetitions: int,
    *,
    phase: str = "both",
) -> FaultReport:
    spec = SCENARIOS[scenario]
    started_at = datetime.now(UTC).isoformat()
    stack = harness.describe_stack()
    observations: list[Observation] = []

    for repetition in range(1, repetitions + 1):
        reset_notes = harness.reset_between_runs()
        if reset_notes:
            out(f"  reset: {'; '.join(reset_notes)}")
        observations.extend(run_scenario(harness, scenario, repetition, phase=phase))

    finished_at = datetime.now(UTC).isoformat()
    report = FaultReport(
        scenario=scenario,
        injected=spec.injected,
        description=spec.description,
        started_at=started_at,
        finished_at=finished_at,
        stack=stack,
        observations=tuple(observations),
    )
    out(f"{scenario}: {spec.injected}")
    for observation in observations:
        _print_observation(observation)
    out(f"  summary: {summarise(tuple(observations))}")
    return report


def _resolve_targets(selected: str) -> list[str]:
    available = scenario_names()
    if selected == "all":
        return available
    if selected not in available:
        raise SystemExit(f"unknown scenario {selected!r}; available: {', '.join(available)}")
    return [selected]


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)

    if args.command == "list":
        for name in scenario_names():
            spec = SCENARIOS[name]
            out(f"{name}: {spec.injected}")
            out(f"    {spec.description}")
        return 0

    if args.repetitions < 1:
        raise SystemExit("--repetitions must be at least 1")

    if args.phase != "both" and args.scenario != "redis-interruption":
        raise SystemExit("--phase only applies to --scenario redis-interruption")

    targets = _resolve_targets(args.scenario)
    docker = Docker()
    harness = ProbeHarness(docker, StackConfig.from_env())

    reports = [
        _run_one(harness, scenario, args.repetitions, phase=args.phase) for scenario in targets
    ]

    output = args.output
    if output is None:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        output = Path("reports/tmp") / f"faults-{stamp}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now(UTC).isoformat(),
        "business_outcome_note": (
            "business outcome is not_measured: the CRM simulator (task 3.2) and "
            "independent verifier (task 4.1) do not exist yet"
        ),
        "reports": [report.to_dict() for report in reports],
    }
    output.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    out(f"report written to {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
