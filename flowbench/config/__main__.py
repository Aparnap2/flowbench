"""Command line entry point for validating and inspecting configuration."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict

from flowbench.config.loader import (
    ConfigError,
    config_hash,
    list_faults,
    list_profiles,
    load_benchmark_config,
    load_real_world,
    validate_all,
)
from flowbench.research.economics import EconomicsResult, evaluate_all


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="flowbench.config",
        description="Validate and inspect FlowBench benchmark configuration.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("validate", help="validate all profiles, faults, costs, and research")
    subparsers.add_parser("profiles", help="list benchmark profiles")
    subparsers.add_parser("faults", help="list fault scenarios")

    show = subparsers.add_parser("show", help="print a resolved benchmark configuration")
    show.add_argument("--profile", default="small")
    show.add_argument("--scenario", default="none")

    economics = subparsers.add_parser(
        "economics",
        help="print Layer B (researched) cost estimates; never measured results",
    )
    economics.add_argument("--json", action="store_true", help="emit JSON instead of a table")
    economics.add_argument(
        "--scenario",
        action="append",
        default=None,
        help="limit to a scenario id (repeatable)",
    )
    return parser


def _money(value: float | None) -> str:
    return "n/a" if value is None else f"${value:,.4f}"


def _print_economics(results: list[EconomicsResult], meta: str) -> None:
    print(f"Layer B estimates (USD, {meta}) — modelled, not measured.")
    header = (
        f"{'scenario':<22} {'calls/evt':>9} {'billable':>9} {'api':>10} "
        f"{'infra':>9} {'seat':>8} {'total':>10} {'verified':>9} "
        f"{'$/verified':>12} {'queue s':>8}"
    )
    print(header)
    print("-" * len(header))
    for row in results:
        print(
            f"{row.scenario_id:<22} {row.expected_calls_per_event:>9.4f} "
            f"{row.billable_calls:>9.1f} {_money(row.api_cost):>10} "
            f"{_money(row.infra_cost):>9} {_money(row.crm_seat_cost):>8} "
            f"{_money(row.total_cost):>10} {row.verified_outcomes:>9.0f} "
            f"{_money(row.cost_per_verified_outcome):>12} {row.queue_seconds:>8.1f}"
        )
    print()
    print("retry cost is a subset of api cost and is not added to the total.")


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    try:
        if args.command == "validate":
            counts = validate_all()
            print(
                "OK: "
                f"{counts['profiles']} profiles, "
                f"{counts['faults']} fault scenarios, "
                f"{counts['cost_models']} cost model, "
                f"{counts['real_world_prices']} researched prices, "
                f"{counts['real_world_rate_limits']} rate-limit profiles, "
                f"{counts['real_world_scenarios']} economics scenarios"
            )
        elif args.command == "profiles":
            for profile in list_profiles():
                aliases = f" (aliases: {', '.join(profile.aliases)})"
                print(
                    f"{profile.name}{aliases}: "
                    f"events={profile.workload.events} "
                    f"concurrency={profile.workload.concurrency} "
                    f"repetitions={profile.repetitions}"
                )
        elif args.command == "faults":
            for fault in list_faults():
                print(
                    f"{fault.name}: target={fault.target} "
                    f"mockoon_env={fault.mockoon_env} "
                    f"verified={str(fault.verified_outcome).lower()}"
                )
        elif args.command == "economics":
            real_world = load_real_world()
            selected = set(args.scenario or [])
            scenarios = [
                scenario
                for scenario in real_world.scenarios
                if not selected or scenario.id in selected
            ]
            if not scenarios:
                raise ConfigError(f"no economics scenario matches {sorted(selected)}")
            results = evaluate_all(scenarios)
            if args.json:
                payload = {
                    "layer": "B",
                    "research_version": real_world.research_version,
                    "accessed_on": real_world.accessed_on.isoformat(),
                    "currency": real_world.currency,
                    "measured": False,
                    "fx": real_world.fx.model_dump(mode="json"),
                    "scenarios": [asdict(row) for row in results],
                }
                print(json.dumps(payload, indent=2, sort_keys=True))
            else:
                _print_economics(
                    results,
                    f"research {real_world.research_version}, accessed "
                    f"{real_world.accessed_on.isoformat()}",
                )
        else:
            config = load_benchmark_config(args.profile, args.scenario)
            print(json.dumps(config.model_dump(mode="json"), indent=2, sort_keys=True))
            print(f"\nconfig_hash: {config_hash(config)}")
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
