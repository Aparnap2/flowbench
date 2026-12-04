"""The four queue-mode fault experiments.

Each scenario injects one fault, then records what it could observe. Nothing is
declared successful in advance: a scenario that has no contract-backed expected
outcome is recorded as an observation, not a pass.

Scope note: these are **mechanism probes** on the native n8n queue deployment
(D54 keeps that baseline unmodified). The business dimension is
``not_measured`` because the CRM simulator and independent verifier do not
exist yet; a crashed execution may or may not have produced the intended
business state, and this package does not guess.
"""

from __future__ import annotations

import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial

from flowbench.faults.harness import (
    WEBHOOK_PROPAGATION_SECONDS,
    DeliveryResult,
    ExecutionRow,
    ProbeHarness,
)
from flowbench.faults.model import (
    BusinessOutcome,
    Observation,
    QueueSnapshot,
    Scalar,
    classify_execution,
    classify_group,
    classify_side_effect,
    is_terminal,
)
from flowbench.faults.workflows import ProbeKind


@dataclass(frozen=True, slots=True)
class ScenarioSpec:
    """Static identity of a scenario, used by the CLI and the report."""

    name: str
    injected: str
    description: str
    probes: tuple[ProbeKind, ...] = field(default_factory=tuple)


SCENARIOS: dict[str, ScenarioSpec] = {
    "worker-interruption": ScenarioSpec(
        name="worker-interruption",
        injected="SIGKILL the n8n worker during an active execution",
        description=(
            "A Code-node hold keeps the execution in flight; the worker is killed "
            "before any external write. Measures queue state, execution state and "
            "whether n8n ever re-runs the job."
        ),
        probes=(ProbeKind.HOLD,),
    ),
    "main-interruption": ScenarioSpec(
        name="main-interruption",
        injected="SIGKILL the n8n main process while webhook requests are in flight",
        description=(
            "A burst of webhook deliveries races a main kill. Measures accepted "
            "requests, executions created, side effects committed and the gap "
            "between acknowledgement and delivery."
        ),
        probes=(ProbeKind.SINK,),
    ),
    "crash-after-crm-write": ScenarioSpec(
        name="crash-after-crm-write",
        injected="SIGKILL the worker after the durable write, before completion",
        description=(
            "The probe commits a row to a durable sink and then holds. The worker "
            "is killed only after the row is visible. Measures duplicate writes "
            "and whether the side effect survives a crashed execution. The sink "
            "stands in for the CRM until the CRM simulator exists."
        ),
        probes=(ProbeKind.SINK_HOLD,),
    ),
    "redis-interruption": ScenarioSpec(
        name="redis-interruption",
        injected="SIGKILL Redis during enqueue and during execution",
        description=(
            "Two sub-probes: killing Redis before a webhook is accepted, and "
            "killing it while an execution holds a worker slot. Measures lost "
            "enqueues, execution state and the AOF persistence window."
        ),
        probes=(ProbeKind.SINK, ProbeKind.HOLD),
    ),
}


REDIS_OUTAGE_SECONDS = 15.0


def _observation(
    *,
    scenario: str,
    repetition: int,
    event_id: str,
    row: ExecutionRow | None,
    side_effect_attempts: int | None,
    queue_during: QueueSnapshot,
    queue_after: QueueSnapshot,
    recovery_seconds: float | None = None,
    retry_attempts: int | None = None,
    intervention_required: bool = False,
    metrics: dict[str, Scalar] | None = None,
    notes: tuple[str, ...] = (),
    group_statuses: list[str | None] | None = None,
) -> Observation:
    status: str | None
    if group_statuses is not None:
        outcome = classify_group(group_statuses)
        counts = Counter(status_value or "unknown" for status_value in group_statuses)
        detail = ",".join(f"{key}={value}" for key, value in sorted(counts.items()))
        status = f"group:{len(group_statuses)}:{detail}"
    else:
        status = row.status if row is not None else None
        outcome = classify_execution(status, row.finished if row is not None else None)

    return Observation(
        scenario=scenario,
        repetition=repetition,
        event_id=event_id,
        execution_id=row.id if row is not None else None,
        execution_status=status,
        execution_outcome=outcome,
        business_outcome=BusinessOutcome.NOT_MEASURED,
        side_effect_attempts=side_effect_attempts,
        side_effect_outcome=classify_side_effect(side_effect_attempts),
        queue_during=queue_during,
        queue_after=queue_after,
        recovery_seconds=None if recovery_seconds is None else round(recovery_seconds, 3),
        retry_attempts=retry_attempts,
        intervention_required=intervention_required,
        metrics=metrics or {},
        notes=notes,
    )


def _kill_during_execution(
    harness: ProbeHarness,
    repetition: int,
    *,
    scenario: str,
    kind: ProbeKind,
    wait_for_write: bool,
) -> Observation:
    """Shared worker-kill path, optionally keyed on the durable write."""

    workflow_id = harness.prepare([kind])[kind]
    event_id = str(uuid.uuid4())
    baseline = harness.max_execution_id(workflow_id)
    notes: list[str] = []

    delivery = harness.deliver(kind, event_id)
    if not delivery.acknowledged:
        notes.append(f"delivery not acknowledged: {delivery.status_code} {delivery.error}")

    row = harness.wait_for_new_execution(workflow_id, after_id=baseline, timeout=30)
    if row is None:
        return _observation(
            scenario=scenario,
            repetition=repetition,
            event_id=event_id,
            row=None,
            side_effect_attempts=None,
            queue_during=harness.queue(),
            queue_after=harness.queue(),
            notes=(*notes, "no execution row appeared after delivery"),
        )

    harness.wait_status(row.id, frozenset({"running"}), timeout=30)

    if wait_for_write:
        wrote = harness.wait_until(
            lambda: harness.side_effect_attempts(event_id) >= 1, timeout=30, interval=0.25
        )
        if not wrote:
            notes.append("side effect was not observed before the kill")
    else:
        # Keep the kill inside the hold window rather than racing its start.
        time.sleep(2.0)

    queue_during = harness.queue()
    attempts_at_kill = harness.side_effect_attempts(event_id)
    killed_at = time.monotonic()
    harness.docker.kill(harness.stack.worker)
    after_kill = harness.execution(row.id)
    worker_status = harness.docker.status(harness.stack.worker)

    harness.docker.start(harness.stack.worker)
    healthy = harness.wait_healthy(harness.stack.worker, timeout=180)
    if not healthy:
        notes.append("worker did not become healthy after restart")

    final = harness.wait_terminal(row.id, timeout=150)
    recovery = time.monotonic() - killed_at if final and is_terminal(final.status) else None
    attempts_final = harness.side_effect_attempts(event_id) if wait_for_write else None
    retries = max(harness.count_executions(workflow_id, after_id=baseline) - 1, 0)
    queue_at_terminal = harness.queue()
    # The dead worker's Bull lock survives for its 60 s lease and is only
    # reaped by the 30 s stalled check, so cleanup can take ~90-120 s. Record
    # how long it really took instead of sampling too early and calling it a leak.
    settled = harness.wait_queue_idle(timeout=150.0)
    queue_after = harness.queue()
    if not settled:
        notes.append(f"queue did not settle after 150 s: {queue_after.to_dict()}")

    metrics: dict[str, Scalar] = {
        "delivery_status": delivery.status_code,
        "status_after_kill": after_kill.status if after_kill is not None else None,
        "worker_state_after_kill": worker_status,
        "side_effect_attempts_at_kill": attempts_at_kill if wait_for_write else None,
        "executions_created": harness.count_executions(workflow_id, after_id=baseline),
        "queue_wait_at_kill": queue_during.wait,
        "queue_active_at_kill": queue_during.active,
        "queue_active_at_terminal": queue_at_terminal.active,
        "queue_settle_seconds": round(time.monotonic() - killed_at, 1) if settled else None,
    }

    return _observation(
        scenario=scenario,
        repetition=repetition,
        event_id=event_id,
        row=final,
        side_effect_attempts=attempts_final,
        queue_during=queue_during,
        queue_after=queue_after,
        recovery_seconds=recovery,
        retry_attempts=retries,
        intervention_required=not healthy,
        metrics=metrics,
        notes=tuple(notes),
    )


def run_worker_interruption(harness: ProbeHarness, repetition: int) -> list[Observation]:
    return [
        _kill_during_execution(
            harness,
            repetition,
            scenario="worker-interruption",
            kind=ProbeKind.HOLD,
            wait_for_write=False,
        )
    ]


def run_crash_after_crm_write(harness: ProbeHarness, repetition: int) -> list[Observation]:
    return [
        _kill_during_execution(
            harness,
            repetition,
            scenario="crash-after-crm-write",
            kind=ProbeKind.SINK_HOLD,
            wait_for_write=True,
        )
    ]


def run_main_interruption(harness: ProbeHarness, repetition: int) -> list[Observation]:
    workflow_id = harness.prepare([ProbeKind.SINK])[ProbeKind.SINK]
    # A large burst keeps intake in progress long enough for the kill to land
    # inside it rather than after it. With a small burst every request had
    # already been accepted by the time the kill fired, which measured
    # durability-after-intake instead of interruption-during-intake.
    burst = 100
    event_ids = [str(uuid.uuid4()) for _ in range(burst)]
    baseline = harness.max_execution_id(workflow_id)

    notes: list[str] = []
    with ThreadPoolExecutor(max_workers=burst) as pool:
        futures = [
            pool.submit(partial(harness.deliver, ProbeKind.SINK, event_id, timeout=15.0))
            for event_id in event_ids
        ]
        # Kill once intake is demonstrably under way. A fixed sleep raced thread
        # start-up and sometimes killed main before any request arrived, which
        # measures nothing about interruption during intake.
        intake_started = harness.wait_until(
            lambda: harness.count_executions(workflow_id, after_id=baseline) >= 10,
            timeout=3.0,
            interval=0.05,
        )
        if not intake_started:
            notes.append("intake was not observed before the kill")
        executions_before_kill = harness.count_executions(workflow_id, after_id=baseline)
        harness.docker.kill(harness.stack.main)
        results: list[DeliveryResult] = [future.result() for future in futures]

    queue_during = harness.queue()
    main_status = harness.docker.status(harness.stack.main)
    harness.docker.start(harness.stack.main)
    healthy = harness.wait_healthy(harness.stack.main, timeout=180)
    if not healthy:
        notes.append("main did not become healthy after restart")

    # Webhook routes are re-registered after start-up; give them the documented
    # propagation window before declaring any delivery lost.
    time.sleep(WEBHOOK_PROPAGATION_SECONDS)
    idle = harness.wait_queue_idle(timeout=120)
    if not idle:
        notes.append(f"queue did not drain: {harness.queue().to_dict()}")

    accepted = sum(1 for result in results if result.acknowledged)
    failed = sum(1 for result in results if result.status_code is None)
    rows = harness.executions_after(workflow_id, after_id=baseline)
    per_event = [harness.side_effect_attempts(event_id) for event_id in event_ids]
    completed = sum(1 for attempts in per_event if attempts > 0)
    duplicate_events = sum(1 for attempts in per_event if attempts > 1)
    max_attempts = max(per_event) if per_event else 0

    if accepted > completed:
        notes.append(f"{accepted - completed} acknowledged deliveries produced no side effect")
    if completed > accepted:
        notes.append(f"{completed - accepted} side effects came from unacknowledged deliveries")

    metrics: dict[str, Scalar] = {
        "burst_size": burst,
        "acknowledged": accepted,
        "connection_failures": failed,
        "non_2xx": burst - accepted - failed,
        "executions_created": len(rows),
        "executions_before_kill": executions_before_kill,
        "side_effects_committed": completed,
        "duplicate_side_effects": duplicate_events,
        "lost_acknowledgements": max(accepted - completed, 0),
        "delivered_without_ack": max(completed - accepted, 0),
        "main_state_after_kill": main_status,
    }

    return [
        _observation(
            scenario="main-interruption",
            repetition=repetition,
            event_id=f"burst-{burst}-{event_ids[0][:8]}",
            row=None,
            side_effect_attempts=max_attempts,
            queue_during=queue_during,
            queue_after=harness.queue(),
            retry_attempts=None,
            intervention_required=not healthy,
            metrics=metrics,
            notes=tuple(notes),
            group_statuses=[row.status for row in rows],
        )
    ]


def _ensure_serving(harness: ProbeHarness, notes: list[str], *, timeout: float = 90.0) -> bool:
    """Wait for the app tier to serve again; record rather than hide a failure."""

    healthy = True
    for container in (harness.stack.redis, harness.stack.main, harness.stack.worker):
        if not harness.wait_healthy(container, timeout=timeout):
            notes.append(f"{container} not healthy after {timeout:.0f}s")
            healthy = False
    return healthy


def _redis_enqueue_phase(harness: ProbeHarness, repetition: int) -> Observation:
    workflow_id = harness.prepare([ProbeKind.SINK])[ProbeKind.SINK]
    event_id = str(uuid.uuid4())
    baseline = harness.max_execution_id(workflow_id)
    main_restarts = harness.docker.restart_count(harness.stack.main)
    worker_restarts = harness.docker.restart_count(harness.stack.worker)

    harness.docker.kill(harness.stack.redis)
    time.sleep(1.0)
    delivery = harness.deliver(ProbeKind.SINK, event_id, timeout=20.0)
    redis_status = harness.docker.status(harness.stack.redis)
    harness.docker.start(harness.stack.redis)

    notes: list[str] = []
    if not harness.wait_healthy(harness.stack.redis, timeout=90.0):
        notes.append("redis did not become healthy after restart")
    serving = _ensure_serving(harness, notes)
    time.sleep(5.0)

    row = harness.newest_execution(workflow_id, after_id=baseline)
    attempts = harness.side_effect_attempts(event_id)
    if not delivery.acknowledged:
        notes.append(f"webhook not acknowledged while Redis was down: {delivery.status_code}")
    if attempts == 0:
        notes.append("no side effect: the event was not processed")
    if not serving:
        notes.append("app tier was still recovering when the sink was read")

    return _observation(
        scenario="redis-interruption",
        repetition=repetition,
        event_id=event_id,
        row=row,
        side_effect_attempts=attempts,
        queue_during=QueueSnapshot(),
        queue_after=harness.queue(),
        retry_attempts=None,
        intervention_required=not serving,
        metrics={
            "phase": "enqueue",
            "delivery_status": delivery.status_code,
            "delivery_error": delivery.error,
            "redis_state_after_kill": redis_status,
            "main_restarts_caused": (
                harness.docker.restart_count(harness.stack.main) - main_restarts
            ),
            "worker_restarts_caused": (
                harness.docker.restart_count(harness.stack.worker) - worker_restarts
            ),
            "executions_created": harness.count_executions(workflow_id, after_id=baseline),
        },
        notes=tuple(notes),
    )


def _redis_execution_phase(harness: ProbeHarness, repetition: int) -> Observation:
    workflow_id = harness.prepare([ProbeKind.HOLD])[ProbeKind.HOLD]
    event_id = str(uuid.uuid4())
    baseline = harness.max_execution_id(workflow_id)
    main_restarts = harness.docker.restart_count(harness.stack.main)
    worker_restarts = harness.docker.restart_count(harness.stack.worker)

    delivery = harness.deliver(ProbeKind.HOLD, event_id)
    row = harness.wait_for_new_execution(workflow_id, after_id=baseline, timeout=30)
    notes: list[str] = []
    if not delivery.acknowledged:
        notes.append(f"delivery not acknowledged: {delivery.status_code}")
    if row is None:
        notes.append("no execution row appeared after delivery")
    else:
        harness.wait_status(row.id, frozenset({"running"}), timeout=30)

    queue_during = harness.queue()
    killed_at = time.monotonic()
    harness.docker.kill(harness.stack.redis)
    # A short outage is tolerated. Hold Redis down past the point where the app
    # tier gives up (observed at ~12 s) so the interruption is real, not a
    # three-second blip that proves nothing about loss.
    time.sleep(REDIS_OUTAGE_SECONDS)
    mid = harness.execution(row.id) if row is not None else None
    harness.docker.start(harness.stack.redis)
    if not harness.wait_healthy(harness.stack.redis, timeout=90.0):
        notes.append("redis did not become healthy after restart")
    serving = _ensure_serving(harness, notes)

    final = harness.wait_terminal(row.id, timeout=150) if row is not None else None
    recovery = time.monotonic() - killed_at if final and is_terminal(final.status) else None
    queue_at_terminal = harness.queue() if serving else QueueSnapshot()
    settled = True
    if serving:
        settled = harness.wait_queue_idle(timeout=150.0)
        if not settled:
            notes.append("queue did not settle after 150 s")

    return _observation(
        scenario="redis-interruption",
        repetition=repetition,
        event_id=event_id,
        row=final,
        side_effect_attempts=None,
        queue_during=queue_during,
        queue_after=harness.queue() if serving else QueueSnapshot(),
        recovery_seconds=recovery,
        retry_attempts=max(harness.count_executions(workflow_id, after_id=baseline) - 1, 0),
        intervention_required=not serving,
        metrics={
            "phase": "execution",
            "outage_seconds": REDIS_OUTAGE_SECONDS,
            "delivery_status": delivery.status_code,
            "status_during_outage": mid.status if mid is not None else None,
            "queue_active_at_terminal": queue_at_terminal.active,
            "queue_settle_seconds": round(time.monotonic() - killed_at, 1) if settled else None,
            "main_restarts_caused": (
                harness.docker.restart_count(harness.stack.main) - main_restarts
            ),
            "worker_restarts_caused": (
                harness.docker.restart_count(harness.stack.worker) - worker_restarts
            ),
            "executions_created": harness.count_executions(workflow_id, after_id=baseline),
        },
        notes=tuple(notes),
    )


def run_redis_interruption(
    harness: ProbeHarness, repetition: int, *, phase: str = "both"
) -> list[Observation]:
    if phase not in {"both", "enqueue", "execution"}:
        raise ValueError(f"unknown redis phase {phase!r}; use both, enqueue or execution")
    observations: list[Observation] = []
    if phase in {"both", "enqueue"}:
        observations.append(_redis_enqueue_phase(harness, repetition))
    if phase in {"both", "execution"}:
        harness.reset_between_runs()
        observations.append(_redis_execution_phase(harness, repetition))
    return observations


SCENARIO_ORDER = (
    "worker-interruption",
    "main-interruption",
    "crash-after-crm-write",
    "redis-interruption",
)

_RUNNERS = {
    "worker-interruption": run_worker_interruption,
    "main-interruption": run_main_interruption,
    "crash-after-crm-write": run_crash_after_crm_write,
}


def run_scenario(
    harness: ProbeHarness, name: str, repetition: int, *, phase: str = "both"
) -> list[Observation]:
    if name == "redis-interruption":
        return run_redis_interruption(harness, repetition, phase=phase)
    try:
        runner = _RUNNERS[name]
    except KeyError as exc:
        raise KeyError(f"unknown scenario {name!r}; available: {scenario_names()}") from exc
    return runner(harness, repetition)


def scenario_names() -> list[str]:
    return list(SCENARIO_ORDER)


__all__ = [
    "SCENARIOS",
    "ScenarioSpec",
    "classify_execution",
    "classify_side_effect",
    "run_scenario",
    "scenario_names",
]
