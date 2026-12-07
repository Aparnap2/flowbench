"""Phase 3 exit gate: the consolidated fault-scenario matrix (task 3.6).

One run executes every frozen scenario end to end against real PostgreSQL and
the real CRM simulator:

1. reconcile CRM fault state (fail closed, no stale hooks),
2. build the implementation-blind fault plan,
3. record selected -> activated -> observed -> cleared lifecycle evidence,
4. simulate controller/simulator evidence for a conforming outcome,
5. run the independent verifier and validate ``verification/v1``,
6. prove clean state before the next scenario.

Additional tests cover the operational failure modes: controller restart
during an active fault, simulator restart (in-memory hooks lost), cleanup
failure (fail closed), fault expiry, and run scoping of lifecycle records.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import psycopg
import pytest
from benchmark.fault_engine import (
    FaultActivation,
    FaultLifecycleError,
    FaultStateUnavailableError,
    arm_crm_fault,
    crm_fault_expiry,
    fault_id_for,
    list_crm_faults,
    load_lifecycle,
    load_scenario_registry,
    reconcile_crm_faults,
    record_activation,
    record_clearance,
    require_clean_crm_faults,
    validate_lifecycle,
)
from benchmark.fault_suite import (
    INJECTION_ATTEMPT_WINDOW,
    INJECTION_CONTROLLER_DELIVERY,
    INJECTION_CRM_RULE,
    INJECTION_LIFECYCLE,
    INJECTION_NONE,
    scenario_matrix,
    scenario_plan,
    scenario_spec,
)
from benchmark.verifier import (
    ReceiptState,
    canonical_report_json,
    report_acceptable,
    verify_run,
)
from benchmark.workload import WorkloadDataset, generate_workload
from fastapi.testclient import TestClient
from flowbench.contract import EnrichmentResult
from flowbench.contract.models import LeadEvent
from flowbench.db import (
    ROLE_CONTROLLER,
    ROLE_PASSWORD_ENV,
    ROLE_SIM,
    ROLE_VERIFIER,
    admin_dsn,
    apply_migrations,
    ensure_env_loaded,
    reset_env_cache,
    role_dsn,
)
from psycopg import sql
from psycopg.types.json import Jsonb
from simulator.crm import create_app

from tests.test_verifier import (
    _catalogue_for,
    _cfg,
    _expected_record,
    _parsed,
    _seed_logs,
    _seed_run,
    _upsert,
)
from tests.test_verifier_cli import SCHEMA_PATH, _check

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
TOKEN = "scenario-admin-token"
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[tuple[str, str, str, str]]:
    name = f"flowbench_scn_{uuid.uuid4().hex[:10]}"
    admin = psycopg.connect(admin_dsn(), autocommit=True)
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = admin_dsn(name)
    try:
        apply_migrations(dsn=dsn, provision=True)
        yield (
            name,
            role_dsn(ROLE_CONTROLLER, name),
            role_dsn(ROLE_SIM, name),
            role_dsn(ROLE_VERIFIER, name),
        )
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _success_logs(conn: psycopg.Connection[Any], run_id: str, event_id: str) -> None:
    _seed_logs(conn, run_id, event_id, ["success"])


def _attempt_logs(
    conn: psycopg.Connection[Any],
    run_id: str,
    event_id: str,
    decisions: Sequence[Any],
) -> list[tuple[int, str | None]]:
    """Write the enrichment log an implementation would have produced."""
    rows: list[tuple[int, str | None]] = []
    for decision in decisions:
        if not decision.inject:
            rows.append((200, None))
            break  # success ends retries
        if decision.kind == "malformed_response":
            rows.append((200, "malformed_response"))
        elif decision.kind == "timeout":
            # Server finished late; the client-side timeout is controller
            # evidence and must not be fabricated from this log (D39).
            rows.append((200, None))
        else:
            status = decision.status_code or 500
            rows.append((status, f"http_{status}"))
    base = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)
    for index, (status, fault) in enumerate(rows):
        conn.execute(
            """
            INSERT INTO sim.simulator_request_log
                (run_id, event_id, implementation, attempt, source, method, path,
                 status_code, configured_latency_ms, fault, correlation_id,
                 requested_at, source_uuid)
            VALUES (%s, %s, 'python', %s, 'enrichment', 'GET', %s, %s, 25, %s, %s, %s, %s)
            """,
            (
                run_id,
                event_id,
                index + 1,
                "/enrich/x.example",
                status,
                fault,
                f"{run_id}:{event_id}",
                base.replace(microsecond=index),
                f"txn-{run_id}-{event_id}-{index}-{uuid.uuid4().hex[:6]}",
            ),
        )
    return rows


def _enrichment_for(
    rows: Sequence[tuple[int, str | None]], catalogue: dict[str, EnrichmentResult], domain: str
) -> EnrichmentResult | None:
    """Successful attempt means the catalogue payload is the expected result."""
    if any(status == 200 and fault is None for status, fault in rows):
        return catalogue[domain]
    return None


def _direct_crash_write(
    sim: psycopg.Connection[Any],
    run_id: str,
    parsed: LeadEvent,
    record: dict[str, Any],
) -> None:
    """Committed CRM write with no self-log (process died before telemetry)."""
    sim.execute(
        """
        INSERT INTO sim.crm_records
            (run_id, business_key, event_id, record_data, received_at,
             accepted_event_id, accepted_received_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            run_id,
            parsed.business_key,
            parsed.event_id,
            Jsonb(record),
            parsed.received_at,
            parsed.event_id,
            parsed.received_at,
        ),
    )
    sim.execute(
        """
        INSERT INTO sim.crm_audit_log
            (run_id, business_key, event_id, operation, outcome, attempt,
             request_payload, observed_state)
        VALUES (%s, %s, %s, 'create', 'created', 1, %s, %s)
        """,
        (
            run_id,
            parsed.business_key,
            parsed.event_id,
            Jsonb(
                {
                    "business_key": parsed.business_key,
                    "event_id": parsed.event_id,
                    "received_at": parsed.received_at.isoformat().replace("+00:00", "Z"),
                    "record": record,
                }
            ),
            Jsonb({"event_id": parsed.event_id, "record": record}),
        ),
    )


def _activate(
    conn: psycopg.Connection[Any],
    *,
    run_id: str,
    scenario: str,
    fault_id: str,
    target: str,
    event_id: str | None,
    attempt: int | None,
    parameters: dict[str, Any],
) -> None:
    config = load_scenario_registry()[scenario]
    record_activation(
        conn,
        FaultActivation(
            fault_id=fault_id,
            run_id=run_id,
            scenario=scenario,
            target_service=target,
            expected_behavior=config.expected_behavior,
            parameters=parameters,
            event_id=event_id,
            attempt=attempt,
        ),
        injection_time=datetime.now(UTC),
    )


def _activate_attempt_faults(
    conn: psycopg.Connection[Any], run_id: str, scenario: str, decisions: Sequence[Any]
) -> tuple[str, ...]:
    spec = scenario_spec(scenario)
    config = load_scenario_registry()[scenario]
    planned: list[str] = []
    for decision in decisions:
        if not decision.inject or decision.fault_id is None:
            continue
        params = dict(config.parameters)
        params.update(
            {
                "attempt": decision.attempt,
                "kind": decision.kind,
                "selection": spec.injection,
            }
        )
        _activate(
            conn,
            run_id=run_id,
            scenario=scenario,
            fault_id=decision.fault_id,
            target=spec.target,
            event_id=decision.event_id,
            attempt=decision.attempt,
            parameters=params,
        )
        planned.append(decision.fault_id)
    return tuple(planned)


def _observe_and_clear(
    conn: psycopg.Connection[Any],
    run_id: str,
    fault_ids: Sequence[str],
    *,
    observed: dict[str, Any],
) -> None:
    for fault_id in fault_ids:
        record_clearance(
            conn,
            run_id,
            fault_id,
            duration_seconds=0.25,
            observed=observed,
        )


def _assert_report_matches(
    report: Any,
    expected_statuses: Sequence[str],
    expected_acceptable: bool,
    expected_telemetry: Sequence[str] | None,
) -> None:
    payload = json.loads(canonical_report_json(report))
    _check(payload, SCHEMA, SCHEMA, "$")
    statuses = {verdict.status.value for verdict in report.events}
    assert statuses == set(expected_statuses), statuses
    assert report_acceptable(report) is expected_acceptable
    if expected_telemetry is not None:
        telemetry = {verdict.telemetry.value for verdict in report.events}
        assert telemetry <= set(expected_telemetry), telemetry


def _run_scenario(
    *,
    scenario: str,
    run_id: str,
    dataset: WorkloadDataset,
    parsed_list: Sequence[LeadEvent],
    catalogue: dict[str, EnrichmentResult],
    controller: psycopg.Connection[Any],
    sim: psycopg.Connection[Any],
    verifier: psycopg.Connection[Any],
    client: TestClient,
) -> Any:
    spec = scenario_spec(scenario)
    config = load_scenario_registry()[scenario]
    transport = client._transport

    # Fail closed: no hooks may survive into this run.
    require_clean_crm_faults("http://crm.test", TOKEN, transport=transport)
    _seed_run(controller, run_id, dataset)

    decisions = scenario_plan(scenario, dataset.seed, [p.event_id for p in parsed_list])
    by_event: dict[str, list[Any]] = {}
    for decision in decisions:
        by_event.setdefault(decision.event_id, []).append(decision)

    planned: list[str] = []
    if spec.injection == INJECTION_ATTEMPT_WINDOW:
        planned.extend(_activate_attempt_faults(controller, run_id, scenario, decisions))
    elif spec.injection == INJECTION_CRM_RULE:
        planned.extend(_activate_attempt_faults(controller, run_id, scenario, decisions))
        for parsed in parsed_list:
            fault = next(d for d in by_event[parsed.event_id] if d.inject)
            arm_crm_fault(
                "http://crm.test",
                TOKEN,
                fault_id=fault.fault_id,
                scenario=scenario,
                run_id=run_id,
                event_id=parsed.event_id,
                attempt=fault.attempt,
                delay_ms=fault.delay_ms,
                status_code=fault.status_code,
                expires_at=crm_fault_expiry(hold_seconds=20),
                transport=transport,
            )
            _success_logs(controller, run_id, parsed.event_id)
    elif spec.injection == INJECTION_CONTROLLER_DELIVERY:
        for parsed in parsed_list:
            fault_id = fault_id_for(scenario, dataset.seed, parsed.event_id, 1)
            _activate(
                controller,
                run_id=run_id,
                scenario=scenario,
                fault_id=fault_id,
                target=spec.target,
                event_id=parsed.event_id,
                attempt=1,
                parameters=dict(config.parameters),
            )
            planned.append(fault_id)
            _success_logs(controller, run_id, parsed.event_id)
    elif spec.injection == INJECTION_LIFECYCLE:
        fault_id = fault_id_for(scenario, dataset.seed, "lifecycle", 0)
        _activate(
            controller,
            run_id=run_id,
            scenario=scenario,
            fault_id=fault_id,
            target=spec.target,
            event_id=None,
            attempt=None,
            parameters=dict(config.parameters),
        )
        planned.append(fault_id)
        for parsed in parsed_list:
            _success_logs(controller, run_id, parsed.event_id)
    elif spec.injection != INJECTION_NONE:
        raise AssertionError(f"unhandled injection: {spec.injection}")

    # --- simulate the conforming business outcome ---------------------------
    for parsed in parsed_list:
        enrichment = None
        if spec.injection == INJECTION_ATTEMPT_WINDOW:
            rows = _attempt_logs(controller, run_id, parsed.event_id, by_event[parsed.event_id])
            enrichment = _enrichment_for(rows, catalogue, parsed.company_domain)
        elif spec.injection == INJECTION_NONE:
            _success_logs(controller, run_id, parsed.event_id)
            enrichment = catalogue[parsed.company_domain]
        else:
            enrichment = catalogue[parsed.company_domain]
        record = _expected_record(parsed, enrichment)

        if scenario == "crash-after-crm-write":
            _direct_crash_write(sim, run_id, parsed, record)
            # Redelivery after restart collapses to a duplicate.
            replay = _upsert(client, run_id, parsed, record, attempt=2)
            assert replay.status_code == 200
        elif scenario == "crm-timeout":
            first = _upsert(client, run_id, parsed, record, attempt=1)
            assert first.status_code == 504
            second = _upsert(client, run_id, parsed, record, attempt=2)
            assert second.status_code == 200
        elif spec.injection in (
            INJECTION_CONTROLLER_DELIVERY,
            INJECTION_LIFECYCLE,
        ) or scenario in ("worker-interruption", "main-interruption", "redis-interruption"):
            first = _upsert(client, run_id, parsed, record, attempt=1)
            assert first.status_code == 200
            second = _upsert(client, run_id, parsed, record, attempt=1)
            assert second.status_code == 200
        else:
            assert _upsert(client, run_id, parsed, record, attempt=1).status_code == 200

    if spec.injection == INJECTION_CRM_RULE:
        for parsed in parsed_list:
            fault = next(d for d in by_event[parsed.event_id] if d.inject)
            assert fault.fault_id is not None
            _observe_and_clear(
                controller,
                run_id,
                (fault.fault_id,),
                observed={"client_statuses": [504, 200]},
            )
    elif planned:
        observed: dict[str, Any] = {
            "attempts_observed": len(decisions),
            "deliveries": 2 if spec.injection == INJECTION_CONTROLLER_DELIVERY else 1,
        }
        if spec.injection == INJECTION_LIFECYCLE:
            observed.update({"restart_observed": True, "redelivered": True})
        _observe_and_clear(controller, run_id, planned, observed=observed)

    lifecycle = validate_lifecycle(planned, load_lifecycle(controller, run_id))
    assert lifecycle.complete, lifecycle.gaps()

    report = verify_run(verifier, run_id, catalogue=catalogue, scenario=scenario, dataset=dataset)
    _assert_report_matches(report, spec.expected_statuses, spec.acceptable, spec.expected_telemetry)

    # Clean state between scenarios (stale hooks, run scoping).
    reconciled = reconcile_crm_faults("http://crm.test", TOKEN, expected=(), transport=transport)
    assert reconciled.active == ()
    assert list_crm_faults("http://crm.test", TOKEN, transport=transport) == []
    return report


def test_phase3_exit_gate_full_matrix(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, _sim_dsn, verifier_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", TOKEN)
    dataset = generate_workload(_cfg(events=3))
    parsed_list = _parsed(dataset)
    catalogue = _catalogue_for(dataset)

    with (
        psycopg.connect(role_dsn(ROLE_CONTROLLER, _name), autocommit=True) as controller,
        psycopg.connect(role_dsn(ROLE_SIM, _name), autocommit=True) as sim,
        psycopg.connect(verifier_dsn, autocommit=True) as verifier,
        TestClient(create_app(role_dsn(ROLE_SIM, _name))) as client,
    ):
        for spec in scenario_matrix():
            _run_scenario(
                scenario=spec.name,
                run_id=f"run-{spec.name}",
                dataset=dataset,
                parsed_list=parsed_list,
                catalogue=catalogue,
                controller=controller,
                sim=sim,
                verifier=verifier,
                client=client,
            )


def test_phase3_exit_gate_failure_modes(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, _sim_dsn, verifier_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", TOKEN)
    dataset = generate_workload(_cfg(events=1))
    parsed = _parsed(dataset)[0]
    catalogue = _catalogue_for(dataset)

    with (
        psycopg.connect(role_dsn(ROLE_CONTROLLER, _name), autocommit=True) as controller,
        psycopg.connect(role_dsn(ROLE_SIM, _name), autocommit=True),
        psycopg.connect(verifier_dsn, autocommit=True) as verifier,
        TestClient(create_app(role_dsn(ROLE_SIM, _name))) as client,
    ):
        transport = client._transport

        # 1. worker-interruption, interrupted before acknowledgement.
        require_clean_crm_faults("http://crm.test", TOKEN, transport=transport)
        _seed_run(controller, "run-unresolved", dataset)
        _success_logs(controller, "run-unresolved", parsed.event_id)
        report = verify_run(
            verifier,
            "run-unresolved",
            catalogue=catalogue,
            scenario="worker-interruption",
            receipts={parsed.event_id: ReceiptState(terminal_status=None)},
        )
        _assert_report_matches(report, ("unresolved",), False, ("complete",))

        # 2. persistent outage with no evidence at all.
        _seed_run(controller, "run-no-evidence", dataset)
        report = verify_run(
            verifier,
            "run-no-evidence",
            catalogue=catalogue,
            scenario="persistent-enrichment-outage",
        )
        _assert_report_matches(report, ("insufficient_evidence",), False, None)

        # 3. malformed exhaustion -> conforming degraded row.
        malformed = scenario_plan("malformed-enrichment", dataset.seed, [parsed.event_id])
        _seed_run(controller, "run-malformed-exhausted", dataset)
        planned = _activate_attempt_faults(
            controller, "run-malformed-exhausted", "malformed-enrichment", malformed
        )
        for attempt in (1, 2):
            controller.execute(
                """
                INSERT INTO sim.simulator_request_log
                    (run_id, event_id, implementation, attempt, source, method, path,
                     status_code, configured_latency_ms, fault, correlation_id,
                     requested_at, source_uuid)
                VALUES ('run-malformed-exhausted', %s, 'python', %s, 'enrichment',
                        'GET', '/enrich/x.example', 200, 25, 'malformed_response', %s,
                        now(), %s)
                """,
                (
                    parsed.event_id,
                    attempt,
                    f"run-malformed-exhausted:{parsed.event_id}",
                    f"txn-mal-{attempt}-{uuid.uuid4().hex[:6]}",
                ),
            )
        degraded = _expected_record(parsed, None)
        assert (
            _upsert(client, "run-malformed-exhausted", parsed, degraded, attempt=1).status_code
            == 200
        )
        _observe_and_clear(controller, "run-malformed-exhausted", planned, observed={"attempts": 2})
        report = verify_run(
            verifier,
            "run-malformed-exhausted",
            catalogue=catalogue,
            scenario="malformed-enrichment",
            dataset=dataset,
        )
        _assert_report_matches(report, ("verified",), True, ("complete",))
        assert report.events[0].expected_terminal_state == "escalated"


def test_controller_restart_during_active_fault(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, _sim_dsn, _verifier_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", TOKEN)
    transport_client = TestClient(create_app(role_dsn(ROLE_SIM, _name)))
    with transport_client as client:
        transport = client._transport
        require_clean_crm_faults("http://crm.test", TOKEN, transport=transport)
        fault_id = fault_id_for("crm-timeout", 42, "evt-restart", 1)
        arm_crm_fault(
            "http://crm.test",
            TOKEN,
            fault_id=fault_id,
            scenario="crm-timeout",
            run_id="run-restart",
            event_id="evt-restart",
            attempt=1,
            status_code=504,
            expires_at=crm_fault_expiry(hold_seconds=20),
            transport=transport,
        )
        # A restarted controller holds no in-memory state: reconciliation
        # against the surviving rule is still clean.
        reconciled = reconcile_crm_faults(
            "http://crm.test", TOKEN, expected={fault_id}, transport=transport
        )
        assert reconciled.clean
        assert reconciled.active == (fault_id,)
        reconcile_crm_faults("http://crm.test", TOKEN, expected=(), transport=transport)


def test_simulator_restart_loses_hooks_and_is_detected(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, sim_dsn, _verifier_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", TOKEN)
    fault_id = fault_id_for("crm-timeout", 42, "evt-restart", 1)
    with TestClient(create_app(sim_dsn)) as first:
        transport = first._transport
        arm_crm_fault(
            "http://crm.test",
            TOKEN,
            fault_id=fault_id,
            scenario="crm-timeout",
            status_code=504,
            transport=transport,
        )
        # Simulator restart: in-memory rules are gone.
        with TestClient(create_app(sim_dsn)) as second:
            restarted = second._transport
            assert list_crm_faults("http://crm.test", TOKEN, transport=restarted) == []
            reconciled = reconcile_crm_faults(
                "http://crm.test", TOKEN, expected={fault_id}, transport=restarted
            )
            assert reconciled.missing == (fault_id,)
            assert not reconciled.clean


def test_cleanup_fails_closed_when_state_unavailable() -> None:
    def _unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("crm down", request=request)

    with pytest.raises(FaultStateUnavailableError):
        reconcile_crm_faults(
            "http://crm.test",
            TOKEN,
            transport=httpx.MockTransport(_unreachable),
        )


def test_fault_expiry_stops_injection(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _name, _controller_dsn, sim_dsn, _verifier_dsn = scratch
    monkeypatch.setenv("CRM_ADMIN_TOKEN", TOKEN)
    dataset = generate_workload(_cfg(events=1))
    parsed = _parsed(dataset)[0]
    catalogue = _catalogue_for(dataset)
    record = _expected_record(parsed, catalogue[parsed.company_domain])
    with TestClient(create_app(sim_dsn)) as client:
        transport = client._transport
        fault_id = "fault-expiring"
        arm_crm_fault(
            "http://crm.test",
            TOKEN,
            fault_id=fault_id,
            scenario="crm-timeout",
            run_id="run-expiry",
            status_code=504,
            expires_at=datetime.now(UTC) + timedelta(seconds=0.4),
            transport=transport,
        )
        first = _upsert(client, "run-expiry", parsed, record, attempt=1)
        assert first.status_code == 504
        time.sleep(0.55)
        # Expired rule no longer injects: the request is processed normally.
        second = _upsert(client, "run-expiry", parsed, record, attempt=1)
        assert second.status_code == 200
        rules = list_crm_faults("http://crm.test", TOKEN, transport=transport)
        assert rules[0]["expired"] is True
        reconciled = reconcile_crm_faults(
            "http://crm.test", TOKEN, expected=(), transport=transport
        )
        assert reconciled.expired == (fault_id,)
        assert reconciled.cleared == (fault_id,)
        assert reconciled.active == ()


def test_conflicting_reactivation_is_rejected(scratch: tuple[str, str, str, str]) -> None:
    _name, _controller_dsn, _sim_dsn, _verifier_dsn = scratch
    with psycopg.connect(role_dsn(ROLE_CONTROLLER, _name), autocommit=True) as controller:
        controller.execute(
            """
            INSERT INTO bench.benchmark_runs
                (run_id, benchmark_name, implementation, workload_seed,
                 contract_version, dataset_hash)
            VALUES ('run-conflict', 'scope', 'python', 1, 'lead-crm/v1', 'h')
            """
        )
        _activate(
            controller,
            run_id="run-conflict",
            scenario="crm-timeout",
            fault_id="fault-same",
            target="crm",
            event_id="evt-1",
            attempt=1,
            parameters={"delay_ms": 5000, "failure_status": 504},
        )
        # Same identity, different condition: idempotency must not swallow it.
        with pytest.raises(FaultLifecycleError):
            _activate(
                controller,
                run_id="run-conflict",
                scenario="crm-timeout",
                fault_id="fault-same",
                target="crm",
                event_id="evt-1",
                attempt=1,
                parameters={"delay_ms": 1, "failure_status": 503},
            )


def test_lifecycle_records_are_run_scoped(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, _sim_dsn, _verifier_dsn = scratch
    _ = controller_dsn
    with psycopg.connect(role_dsn(ROLE_CONTROLLER, _name), autocommit=True) as controller:
        for run_id, fault_id in (("run-a", "fault-a"), ("run-b", "fault-b")):
            controller.execute(
                """
                INSERT INTO bench.benchmark_runs
                    (run_id, benchmark_name, implementation, workload_seed,
                     contract_version, dataset_hash)
                VALUES (%s, 'scope', 'python', 1, 'lead-crm/v1', 'h')
                """,
                (run_id,),
            )
            _activate(
                controller,
                run_id=run_id,
                scenario="worker-interruption",
                fault_id=fault_id,
                target="implementation",
                event_id=None,
                attempt=None,
                parameters={"restart_after_events": 10},
            )
            record_clearance(
                controller,
                run_id,
                fault_id,
                duration_seconds=0.1,
                observed={"restarted": True},
            )
        a = validate_lifecycle(["fault-a"], load_lifecycle(controller, "run-a"))
        b = validate_lifecycle(["fault-b"], load_lifecycle(controller, "run-b"))
        assert a.complete and b.complete
        assert a.activated == {"fault-a"}
        assert b.activated == {"fault-b"}
        # Cross-run contamination is impossible by scoping: `unplanned` would
        # flag any row outside the expected set for that run.
        assert validate_lifecycle(["fault-a"], load_lifecycle(controller, "run-b")).unplanned == (
            "fault-b",
        )
