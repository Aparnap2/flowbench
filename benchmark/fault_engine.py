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
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
    "FaultLifecycleRow",
    "FaultReconciliation",
    "FaultStateUnavailableError",
    "LifecycleReport",
    "arm_crm_fault",
    "clear_all_crm_faults",
    "clear_crm_fault",
    "crm_fault_expiry",
    "deliveries_for",
    "fault_id_for",
    "list_crm_faults",
    "load_lifecycle",
    "load_scenario_registry",
    "mockoon_environment_path",
    "plan_attempt_faults",
    "reconcile_crm_faults",
    "record_activation",
    "record_clearance",
    "record_observation",
    "require_clean_crm_faults",
    "select_attempt_fault",
    "validate_lifecycle",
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
    """Persist an activated fault (idempotent). Returns True if inserted.

    Idempotency must not hide contradictory transitions (task 3.6): a repeat
    activation for the same ``(run_id, fault_id)`` is accepted only when every
    immutable field matches. Conflicting content raises
    :class:`FaultLifecycleError` instead of being silently discarded.
    """
    expected = {
        "fault_type": activation.scenario,
        "target_service": activation.target_service,
        "expected_behavior": activation.expected_behavior,
        "parameters": activation.parameters,
    }
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT fault_type, target_service, expected_behavior, parameters "
            "FROM bench.fault_events WHERE run_id = %s AND fault_id = %s",
            (activation.run_id, activation.fault_id),
        )
        existing = cur.fetchone()
        if existing is not None:
            actual = {
                "fault_type": str(existing["fault_type"]),
                "target_service": str(existing["target_service"]),
                "expected_behavior": str(existing["expected_behavior"]),
                "parameters": existing["parameters"] or {},
            }
            if actual != expected:
                raise FaultLifecycleError(
                    f"conflicting activation for fault {activation.fault_id!r}: "
                    f"existing {actual!r} != new {expected!r}"
                )
            return False
        cur.execute(
            """
            INSERT INTO bench.fault_events
                (run_id, fault_id, fault_type, target_service, injection_time,
                 expected_behavior, parameters)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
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
        return True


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


@dataclass(frozen=True)
class FaultLifecycleRow:
    """Persisted lifecycle state of one activated fault (task 3.6)."""

    fault_id: str
    fault_type: str
    target_service: str
    injection_time: datetime
    expected_behavior: str
    parameters: dict[str, Any]
    observed_behavior: dict[str, Any]
    duration_seconds: float | None
    created_at: datetime

    @property
    def observed(self) -> bool:
        return bool(self.observed_behavior)

    @property
    def cleared(self) -> bool:
        return self.duration_seconds is not None


@dataclass(frozen=True)
class LifecycleReport:
    """Completeness/consistency verdict over one run's fault lifecycle."""

    planned: frozenset[str]
    activated: frozenset[str]
    observed: frozenset[str]
    cleared: frozenset[str]
    missing_activation: tuple[str, ...] = ()
    missing_observation: tuple[str, ...] = ()
    missing_clearance: tuple[str, ...] = ()
    unplanned: tuple[str, ...] = ()
    contradictions: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        return not (
            self.missing_activation
            or self.missing_observation
            or self.missing_clearance
            or self.unplanned
            or self.contradictions
        )

    def gaps(self) -> tuple[str, ...]:
        items = [
            *(f"missing_activation:{fault_id}" for fault_id in self.missing_activation),
            *(f"missing_observation:{fault_id}" for fault_id in self.missing_observation),
            *(f"missing_clearance:{fault_id}" for fault_id in self.missing_clearance),
            *(f"unplanned:{fault_id}" for fault_id in self.unplanned),
            *(f"contradiction:{detail}" for detail in self.contradictions),
        ]
        return tuple(items)


def load_lifecycle(conn: psycopg.Connection[Any], run_id: str) -> tuple[FaultLifecycleRow, ...]:
    """Read every fault lifecycle row for one run, ordered by fault id."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fault_id, fault_type, target_service, injection_time,
                   expected_behavior, parameters, observed_behavior,
                   duration_seconds, created_at
            FROM bench.fault_events WHERE run_id = %s ORDER BY fault_id
            """,
            (run_id,),
        )
        return tuple(
            FaultLifecycleRow(
                fault_id=str(row["fault_id"]),
                fault_type=str(row["fault_type"]),
                target_service=str(row["target_service"]),
                injection_time=row["injection_time"],
                expected_behavior=str(row["expected_behavior"]),
                parameters=dict(row["parameters"] or {}),
                observed_behavior=dict(row["observed_behavior"] or {}),
                duration_seconds=(
                    float(row["duration_seconds"]) if row["duration_seconds"] is not None else None
                ),
                created_at=row["created_at"],
            )
            for row in cur.fetchall()
        )


def validate_lifecycle(
    planned: Iterable[str],
    rows: Sequence[FaultLifecycleRow],
    *,
    require_observation: bool = True,
) -> LifecycleReport:
    """Detect missing lifecycle stages and contradictory transitions.

    Selected faults that never reach activation are a hard gap — a fault that
    was planned but not injected makes the run's conditions unknowable. Every
    activated fault must be observed by the controller (evidence independent
    of simulator logs) and cleared before the run is considered closed.
    """
    planned_ids = frozenset(planned)
    by_id = {row.fault_id: row for row in rows}
    activated = frozenset(by_id)
    observed = frozenset(
        fault_id for fault_id, row in by_id.items() if require_observation is False or row.observed
    )
    cleared = frozenset(fault_id for fault_id, row in by_id.items() if row.cleared)

    contradictions: list[str] = []
    for fault_id, row in by_id.items():
        if row.duration_seconds is not None and row.duration_seconds < 0:
            contradictions.append(f"{fault_id}: negative_duration")
        if row.cleared and not row.observed and require_observation:
            contradictions.append(f"{fault_id}: cleared_without_observation")
        if row.created_at is not None and row.injection_time > row.created_at:
            contradictions.append(f"{fault_id}: activation_after_persist")

    return LifecycleReport(
        planned=planned_ids,
        activated=activated,
        observed=observed,
        cleared=cleared,
        missing_activation=tuple(sorted(planned_ids - activated)),
        missing_observation=tuple(sorted(activated - observed)) if require_observation else (),
        missing_clearance=tuple(sorted(activated - cleared)),
        unplanned=tuple(sorted(activated - planned_ids)),
        contradictions=tuple(contradictions),
    )


class FaultStateUnavailableError(RuntimeError):
    """Raised when active fault state cannot be established (fail closed)."""


@dataclass(frozen=True)
class FaultReconciliation:
    """Observed-vs-expected CRM fault state after reconciliation."""

    expected: frozenset[str]
    active: tuple[str, ...]
    expired: tuple[str, ...]
    stale: tuple[str, ...]
    missing: tuple[str, ...]
    cleared: tuple[str, ...]

    @property
    def clean(self) -> bool:
        """Post-reconciliation state: armed rules exactly match expectations."""
        return frozenset(self.active) == self.expected


def crm_fault_expiry(
    *, hold_seconds: float, now: datetime | None = None, margin_seconds: float = 30.0
) -> datetime:
    """Deadline for a scenario hook: hold window plus a safety margin.

    The TTL makes controller failure survivable: a stale hook expires on its
    own instead of contaminating later events or runs.
    """
    base = now or datetime.now(UTC)
    return base + timedelta(seconds=hold_seconds + margin_seconds)


def _fetch_crm_fault_state(
    base_url: str,
    token: str,
    *,
    timeout: float,
    transport: httpx.BaseTransport | None,
) -> list[dict[str, Any]]:
    try:
        return list_crm_faults(base_url, token, timeout=timeout, transport=transport)
    except httpx.HTTPStatusError as exc:
        raise FaultStateUnavailableError(
            f"cannot establish CRM fault state (HTTP {exc.response.status_code})"
        ) from exc
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        raise FaultStateUnavailableError(f"cannot establish CRM fault state: {exc}") from exc


def _delete_crm_fault(
    base_url: str,
    token: str,
    fault_id: str,
    *,
    timeout: float,
    transport: httpx.BaseTransport | None,
) -> bool:
    try:
        return clear_crm_fault(base_url, token, fault_id, timeout=timeout, transport=transport)
    except httpx.HTTPStatusError as exc:
        raise FaultStateUnavailableError(
            f"cannot clear CRM fault {fault_id!r} (HTTP {exc.response.status_code})"
        ) from exc
    except httpx.HTTPError as exc:
        raise FaultStateUnavailableError(f"cannot clear CRM fault {fault_id!r}: {exc}") from exc


def reconcile_crm_faults(
    base_url: str,
    token: str,
    expected: Iterable[str] = (),
    *,
    clear_stale: bool = True,
    clear_expired: bool = True,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> FaultReconciliation:
    """Reconcile armed CRM rules against the faults this run expects.

    Fails closed (:class:`FaultStateUnavailableError`) when state cannot be
    read, so a missing/unauthorized admin endpoint can never be mistaken for
    "no stale hooks". With ``clear_stale`` the unexpected and expired rules
    are deleted and reported; otherwise they are surfaced and left in place.
    """
    expected_ids = frozenset(expected)
    rules = _fetch_crm_fault_state(base_url, token, timeout=timeout, transport=transport)
    active_ids = frozenset(
        str(rule["fault_id"]) for rule in rules if not rule.get("expired", False)
    )
    expired_ids = frozenset(str(rule["fault_id"]) for rule in rules if rule.get("expired", False))
    stale = tuple(sorted(active_ids - expected_ids))
    missing = tuple(sorted(expected_ids - active_ids))

    cleared: list[str] = []
    if clear_stale:
        for fault_id in stale:
            if _delete_crm_fault(base_url, token, fault_id, timeout=timeout, transport=transport):
                cleared.append(fault_id)
    if clear_expired:
        for fault_id in sorted(expired_ids):
            if _delete_crm_fault(base_url, token, fault_id, timeout=timeout, transport=transport):
                cleared.append(fault_id)

    remaining = _fetch_crm_fault_state(base_url, token, timeout=timeout, transport=transport)
    remaining_active = tuple(
        sorted(str(rule["fault_id"]) for rule in remaining if not rule.get("expired", False))
    )
    return FaultReconciliation(
        expected=expected_ids,
        active=remaining_active,
        expired=tuple(sorted(expired_ids)),
        stale=stale,
        missing=missing,
        cleared=tuple(cleared),
    )


def require_clean_crm_faults(
    base_url: str,
    token: str,
    *,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> FaultReconciliation:
    """Run-start guard: no armed rules may survive into a new run."""
    reconciled = reconcile_crm_faults(
        base_url,
        token,
        expected=(),
        clear_stale=True,
        clear_expired=True,
        timeout=timeout,
        transport=transport,
    )
    if reconciled.active:
        raise FaultStateUnavailableError(
            f"CRM fault state not clean: active={list(reconciled.active)}"
        )
    return reconciled


def clear_all_crm_faults(
    base_url: str,
    token: str,
    *,
    timeout: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> int:
    """Delete every armed CRM rule. Returns the number the server removed."""
    with httpx.Client(
        base_url=base_url,
        headers={"X-Admin-Token": token},
        timeout=timeout,
        transport=transport,
    ) as client:
        resp = client.delete("/admin/faults")
        resp.raise_for_status()
        cleared: int = int(resp.json()["cleared"])
        return cleared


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
    expires_at: datetime | None = None,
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
                "expires_at": (
                    expires_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
                    if expires_at is not None
                    else None
                ),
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
    """Clear one armed CRM fault. Returns False when it did not exist.

    Any other non-204 response raises so cleanup failures are observable
    rather than silently treated as "already gone" (task 3.6 fail-closed).
    """
    with httpx.Client(
        base_url=base_url,
        headers={"X-Admin-Token": token},
        timeout=timeout,
        transport=transport,
    ) as client:
        resp = client.delete(f"/admin/faults/{fault_id}")
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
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
