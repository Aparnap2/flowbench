"""Deterministic fault engine (task 3.5).

One condition, injected identically for both implementations — the engine
never encodes how an implementation *should* recover (retry policy lives
in the profile configs and each platform). Fault ownership (D38):

| Target | Mechanism | Selection semantics |
|---|---|---|
| enrichment | Mockoon scenario environment (restart) | attempt-window rules on `X-FlowBench-Attempt` |
| crm | CRM admin hooks (`POST /admin/faults`) armed by this engine | per (event, attempt) rules from the frozen configs |
| controller | delivery multiplication (duplicate-delivery) | factor from config, applied to every event |
| implementation | container/process lifecycle (interruptions, crash-after-write) | recorded lifecycle; executed by the controller harness (7.x/10.x) |

Selection is a pure function of ``(scenario, seed, event_id, attempt)``:
attempt-window rules for enrichment/CRM faults (identical for every
event, hence scheduling-independent), so asynchronous completion order
cannot change which conditions an event faced. ``seed`` is bound into
fault IDs and lifecycle records for provenance.

Lifecycle: *selected* (pure plan) → *activated* (CRM rule armed /
Mockoon env loaded / delivery duplicated, recorded in
``bench.fault_events``) → *observed* (controller-side evidence merged
into the record) → *cleared* (duration + final observed behavior).
Activation never mutates the frozen workload, qualification rules, or
expected-outcome oracle (fault isolation).
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psycopg
from flowbench.config.loader import load_fault
from flowbench.config.models import FaultConfig
from flowbench.contract import ScenarioKind
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

__all__ = [
    "FaultActivation",
    "FaultDecision",
    "FaultLifecycleError",
    "arm_crm_fault",
    "clear_crm_fault",
    "deliveries_for",
    "fault_id_for",
    "list_crm_faults",
    "load_scenario_registry",
    "mockoon_environment_path",
    "plan_attempt_faults",
    "record_activation",
    "record_clearance",
    "record_observation",
    "select_attempt_fault",
]

_TARGET_SERVICE = {
    "enrichment": "enrichment",
    "crm": "crm",
    "controller": "controller",
    "implementation": "implementation",
    "none": "none",
}


class FaultLifecycleError(ValueError):
    """Raised when a lifecycle transition targets an unknown fault_id."""


@dataclass(frozen=True)
class FaultDecision:
    """Pure selection result for one (event, attempt)."""

    scenario: str
    seed: int
    event_id: str
    attempt: int
    inject: bool
    kind: str | None = None
    status_code: int | None = None
    delay_ms: int | None = None
    retry_after_seconds: int | None = None

    @property
    def fault_id(self) -> str | None:
        if not self.inject:
            return None
        return fault_id_for(self.scenario, self.seed, self.event_id, self.attempt)


@dataclass(frozen=True)
class FaultActivation:
    """One activated fault instance, persisted in ``bench.fault_events``."""

    fault_id: str
    run_id: str
    scenario: str
    target_service: str
    expected_behavior: str
    parameters: dict[str, Any]
    event_id: str | None = None
    attempt: int | None = None


def load_scenario_registry(
    faults_dir: Path | None = None,
) -> dict[str, FaultConfig]:
    """Load every frozen fault config keyed by scenario name."""
    from flowbench.config.loader import config_dir

    directory = faults_dir or (config_dir() / "faults")
    registry: dict[str, FaultConfig] = {}
    for path in sorted(directory.glob("*.yaml")):
        config = load_fault(path)
        registry[config.name] = config
    unknown = set(registry) - {kind.value for kind in ScenarioKind}
    if unknown:
        raise ValueError(f"fault configs outside ScenarioKind: {sorted(unknown)}")
    return registry


def fault_id_for(scenario: str, seed: int, event_id: str, attempt: int) -> str:
    """Deterministic fault identity from (scenario, seed, event, attempt)."""
    digest = hashlib.sha256(f"{scenario}|{seed}|{event_id}|{attempt}".encode()).hexdigest()
    return f"fault-{digest[:16]}"


def _param_int(config: FaultConfig, name: str, default: int) -> int:
    value = config.parameters.get(name, default)
    return (
        int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else default
    )


def select_attempt_fault(
    config: FaultConfig,
    seed: int,
    event_id: str,
    attempt: int,
    *,
    malformed_max_retries: int = 1,
) -> FaultDecision:
    """Pure deterministic fault selection for one (event, attempt)."""
    base = FaultDecision(
        scenario=config.name,
        seed=seed,
        event_id=event_id,
        attempt=attempt,
        inject=False,
    )

    def hit(**kwargs: Any) -> FaultDecision:
        return FaultDecision(
            scenario=config.name,
            seed=seed,
            event_id=event_id,
            attempt=attempt,
            inject=True,
            **kwargs,
        )

    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    name = config.name
    if name == "none":
        return base
    if name == "temp-enrichment-outage":
        if attempt <= _param_int(config, "fail_attempts", 2):
            return hit(
                kind="transient_failure", status_code=_param_int(config, "failure_status", 500)
            )
        return base
    if name == "rate-limit":
        if attempt <= _param_int(config, "fail_attempts", 1):
            return hit(
                kind="rate_limited",
                status_code=_param_int(config, "failure_status", 429),
                retry_after_seconds=_param_int(config, "retry_after_seconds", 1),
            )
        return base
    if name == "enrichment-timeout":
        if attempt <= _param_int(config, "fail_attempts", 1):
            return hit(kind="timeout", delay_ms=_param_int(config, "delay_ms", 5000))
        return base
    if name == "malformed-enrichment":
        if attempt <= 1 + malformed_max_retries:
            return hit(kind="malformed_response")
        return base
    if name == "persistent-enrichment-outage":
        return hit(
            kind="transient_failure",
            status_code=_param_int(config, "failure_status", 503),
        )
    if name == "crm-timeout":
        if attempt == 1:
            return hit(
                kind="timeout",
                status_code=_param_int(config, "failure_status", 504),
                delay_ms=_param_int(config, "delay_ms", 5000),
            )
        return base
    # Delivery/lifecycle scenarios (duplicate-delivery, interruptions,
    # crash-after-write) have no per-attempt fault; see deliveries_for
    # and the lifecycle records.
    return base


def plan_attempt_faults(
    config: FaultConfig,
    seed: int,
    event_ids: Sequence[str],
    *,
    max_attempt: int = 3,
    malformed_max_retries: int = 1,
) -> tuple[FaultDecision, ...]:
    """Deterministic fault plan for a dataset (event-major, attempt order)."""
    decisions: list[FaultDecision] = []
    for event_id in event_ids:
        for attempt in range(1, max_attempt + 1):
            decisions.append(
                select_attempt_fault(
                    config,
                    seed,
                    event_id,
                    attempt,
                    malformed_max_retries=malformed_max_retries,
                )
            )
    return tuple(decisions)


def deliveries_for(config: FaultConfig, workload_deliveries: int) -> int:
    """Delivery count under a scenario (duplicate-delivery multiplies all)."""
    if config.name == "duplicate-delivery":
        return _param_int(config, "duplicate_factor", 2)
    return workload_deliveries


def mockoon_environment_path(scenario_name: str, environments_dir: Path) -> Path:
    """Resolve the Mockoon env file for a scenario (restart selection)."""
    config = load_fault(scenario_name)
    path = environments_dir / f"{config.mockoon_env}.json"
    if not path.exists():
        raise FileNotFoundError(
            f"Mockoon environment for scenario {scenario_name!r} missing: {path}"
        )
    return path


def record_activation(
    conn: psycopg.Connection[Any],
    activation: FaultActivation,
    *,
    injection_time: datetime,
) -> bool:
    """Persist an activated fault (idempotent). Returns True if inserted."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO bench.fault_events
                (run_id, fault_id, fault_type, target_service, injection_time,
                 expected_behavior, parameters)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, fault_id) DO NOTHING
            """,
            (
                activation.run_id,
                activation.fault_id,
                activation.scenario,
                activation.target_service,
                injection_time.astimezone(UTC),
                activation.expected_behavior,
                Jsonb(activation.parameters),
            ),
        )
        return cur.rowcount == 1


def record_observation(
    conn: psycopg.Connection[Any],
    run_id: str,
    fault_id: str,
    observed: Mapping[str, Any],
) -> None:
    """Merge controller-side observed evidence into the fault record."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT observed_behavior FROM bench.fault_events WHERE run_id = %s AND fault_id = %s",
            (run_id, fault_id),
        )
        row = cur.fetchone()
        if row is None:
            raise FaultLifecycleError(f"unknown fault {fault_id!r} for run {run_id!r}")
        merged = dict(row["observed_behavior"] or {})
        merged.update(observed)
        cur.execute(
            "UPDATE bench.fault_events SET observed_behavior = %s "
            "WHERE run_id = %s AND fault_id = %s",
            (Jsonb(merged), run_id, fault_id),
        )


def record_clearance(
    conn: psycopg.Connection[Any],
    run_id: str,
    fault_id: str,
    *,
    duration_seconds: float,
    observed: Mapping[str, Any] | None = None,
) -> None:
    """Mark a fault cleared with its duration and final observed evidence."""
    if observed is not None:
        record_observation(conn, run_id, fault_id, observed)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bench.fault_events SET duration_seconds = %s "
            "WHERE run_id = %s AND fault_id = %s",
            (round(duration_seconds, 3), run_id, fault_id),
        )
        if cur.rowcount != 1:
            raise FaultLifecycleError(f"unknown fault {fault_id!r} for run {run_id!r}")


def arm_crm_fault(
    base_url: str,
    token: str,
    *,
    fault_id: str,
    scenario: str,
    run_id: str | None = None,
    event_id: str | None = None,
    attempt: int | None = None,
    delay_ms: int | None = None,
    status_code: int | None = None,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Arm one CRM fault rule via the token-protected admin hook."""
    with httpx.Client(
        base_url=base_url,
        headers={"X-Admin-Token": token},
        timeout=timeout,
        transport=transport,
    ) as client:
        resp = client.post(
            "/admin/faults",
            json={
                "fault_id": fault_id,
                "scenario": scenario,
                "run_id": run_id,
                "event_id": event_id,
                "attempt": attempt,
                "delay_ms": delay_ms,
                "status_code": status_code,
            },
        )
        resp.raise_for_status()
        result: dict[str, Any] = resp.json()
        return result


def clear_crm_fault(
    base_url: str,
    token: str,
    fault_id: str,
    *,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> bool:
    """Clear one armed CRM fault. Returns False when it did not exist."""
    with httpx.Client(
        base_url=base_url,
        headers={"X-Admin-Token": token},
        timeout=timeout,
        transport=transport,
    ) as client:
        resp = client.delete(f"/admin/faults/{fault_id}")
        return resp.status_code == 204


def list_crm_faults(
    base_url: str,
    token: str,
    *,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> list[dict[str, Any]]:
    """List armed CRM fault rules."""
    with httpx.Client(
        base_url=base_url,
        headers={"X-Admin-Token": token},
        timeout=timeout,
        transport=transport,
    ) as client:
        resp = client.get("/admin/faults")
        resp.raise_for_status()
        faults: list[dict[str, Any]] = resp.json()["faults"]
        return faults
