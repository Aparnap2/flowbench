"""Integration tests for the independent verifier core (task 4.1).

Real PostgreSQL scratch database. Runs are seeded through the workload
generator + controller persistence; CRM state is created through the real
simulator app (TestClient) or crafted SQL for corruption cases. The
verifier reads only through the read-only verifier role.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from benchmark.verifier import (
    ReceiptState,
    VerifierInputError,
    load_catalogue_domains,
    persist_verdicts,
    verify_run,
)
from benchmark.workload import (
    WorkloadDataset,
    generate_workload,
    persist_workload_events,
    record_dataset_hash,
)
from fastapi.testclient import TestClient
from flowbench.config.models import WorkloadConfig
from flowbench.contract import (
    EnrichmentResult,
    parse_enrichment,
    qualify,
    validate_lead_event,
)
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

pytestmark = pytest.mark.integration

REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())
ENRICHMENT = {"industry": "finance", "company_size": "mid", "confidence": 0.9}


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[tuple[str, str, str, str]]:
    name = f"flowbench_vrf_{uuid.uuid4().hex[:10]}"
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


def _cfg(
    *, events: int, seed: int = 42, dup: float = 0.0, repeat: float = 0.0, invalid: float = 0.0
) -> WorkloadConfig:
    return WorkloadConfig(
        events=events,
        concurrency=3,
        seed=seed,
        duplicate_delivery_pct=dup,
        repeat_lead_pct=repeat,
        invalid_pct=invalid,
        enrichment_latency_ms=25,
    )


def _parsed(dataset: WorkloadDataset) -> list[LeadEvent]:
    out = []
    for event in dataset.events:
        result = validate_lead_event(event.payload)
        if result.event is not None:
            out.append(result.event)
    return out


def _catalogue_for(dataset: WorkloadDataset) -> dict[str, EnrichmentResult]:
    catalogue: dict[str, EnrichmentResult] = {}
    for parsed in _parsed(dataset):
        if parsed.company_domain not in catalogue:
            catalogue[parsed.company_domain] = parse_enrichment(
                {"domain": parsed.company_domain, **ENRICHMENT}
            )
    return catalogue


def _seed_run(conn: psycopg.Connection[Any], run_id: str, dataset: WorkloadDataset) -> None:
    conn.execute(
        """
        INSERT INTO bench.benchmark_runs
            (run_id, benchmark_name, implementation, workload_seed,
             contract_version, dataset_hash)
        VALUES (%s, 'verifier-test', 'python', %s, 'lead-crm/v1', 'pending')
        """,
        (run_id, dataset.seed),
    )
    record_dataset_hash(conn, run_id, dataset)
    persist_workload_events(conn, run_id, dataset)


def _seed_logs(
    conn: psycopg.Connection[Any],
    run_id: str,
    event_id: str,
    kinds: list[str],
) -> None:
    base = datetime(2026, 12, 4, 6, 0, tzinfo=UTC)
    for index, kind in enumerate(kinds):
        if kind == "success":
            status, fault = 200, None
        elif kind == "malformed":
            status, fault = 200, "malformed_response"
        else:
            status, fault = 503, "http_503"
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
                base + timedelta(seconds=index),
                f"txn-{run_id}-{event_id}-{index}-{uuid.uuid4().hex[:6]}",
            ),
        )


def _expected_record(parsed: LeadEvent, enrichment: EnrichmentResult | None) -> dict[str, Any]:
    record: dict[str, Any] = {
        "email": parsed.email,
        "first_name": parsed.first_name,
        "last_name": parsed.last_name,
        "company_name": parsed.company_name,
        "company_domain": parsed.company_domain,
        "country": parsed.country,
        "job_title": parsed.job_title,
        "source": parsed.source,
        "industry": enrichment.industry if enrichment else None,
        "company_size": enrichment.company_size if enrichment else None,
        "confidence": enrichment.confidence if enrichment else None,
        "enrichment_status": "enriched" if enrichment else "unavailable",
        "qualification_status": (
            "qualified" if enrichment and qualify(enrichment).qualified else "not_qualified"
        )
        if enrichment
        else "needs_review",
    }
    return record


def _upsert(
    client: TestClient,
    run_id: str,
    parsed: LeadEvent,
    record: dict[str, Any],
    *,
    attempt: int = 1,
) -> Any:
    return client.post(
        "/crm/upsert",
        headers={
            "X-FlowBench-Run-Id": run_id,
            "X-FlowBench-Event-Id": parsed.event_id,
            "X-FlowBench-Attempt": str(attempt),
            "X-FlowBench-Implementation": "python",
        },
        json={
            "business_key": parsed.business_key,
            "event_id": parsed.event_id,
            "received_at": parsed.received_at.isoformat().replace("+00:00", "Z"),
            "record": record,
        },
    )


def _seed_valid_event(
    client: TestClient,
    conn: psycopg.Connection[Any],
    run_id: str,
    parsed: LeadEvent,
    catalogue: dict[str, EnrichmentResult],
) -> None:
    _seed_logs(conn, run_id, parsed.event_id, ["success"])
    enrichment = catalogue[parsed.company_domain]
    resp = _upsert(client, run_id, parsed, _expected_record(parsed, enrichment))
    assert resp.status_code == 200


def _verdicts(report: Any) -> dict[str, Any]:
    return {v.event_id: v for v in report.events}


def test_valid_run_all_verified_persisted_and_readonly(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=3))
    catalogue = _catalogue_for(dataset)
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-ok", dataset)
        for parsed in _parsed(dataset):
            _seed_valid_event(client, ctrl, "run-ok", parsed, catalogue)

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-ok", catalogue=catalogue, dataset=dataset)
        assert report.dataset_hash_matches is True
        assert report.counts_by_status["verified"] == 3
        for verdict in report.events:
            assert verdict.business.value == "verified"
            assert verdict.audit.value == "verified"
            assert verdict.telemetry.value == "complete"
        # Read-only role cannot persist verdicts itself.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            verifier.execute(
                "INSERT INTO bench.verification_results "
                "(run_id, event_id, verified, record_created, duplicate_detected, "
                "data_correct, verifier_version) VALUES "
                "('run-ok', %s, true, true, false, true, 'x')",
                (report.events[0].event_id,),
            )

    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        assert persist_verdicts(ctrl, report) == 3
        rows = ctrl.execute(
            "SELECT verified, record_created FROM bench.verification_results "
            "WHERE run_id = 'run-ok'"
        ).fetchall()
        assert rows == [(True, True)] * 3


def test_field_mismatch_missing_row_and_insufficient_evidence(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=3))
    catalogue = _catalogue_for(dataset)
    parsed_list = _parsed(dataset)
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-bad", dataset)
        # Event A: seeded correctly, then record corrupted in place.
        _seed_valid_event(client, ctrl, "run-bad", parsed_list[0], catalogue)
        sim.execute(
            "UPDATE sim.crm_records SET record_data = record_data || "
            "'{\"company_name\": \"Wrong Ltd\"}'::jsonb WHERE run_id = 'run-bad'"
        )
        # Event B: enrichment succeeded but nothing was ever written.
        _seed_logs(ctrl, "run-bad", parsed_list[1].event_id, ["success"])
        # Event C: no evidence at all.
        _ = sim

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-bad", catalogue=catalogue)
    verdicts = _verdicts(report)
    a = verdicts[parsed_list[0].event_id]
    assert a.status.value == "mismatched"
    assert any(v.code == "field_mismatch" for v in a.violations)
    b = verdicts[parsed_list[1].event_id]
    assert b.status.value == "mismatched"
    assert any(v.code == "missing_crm_row" for v in b.violations)
    c = verdicts[parsed_list[2].event_id]
    assert c.status.value == "insufficient_evidence"


def test_degraded_persistent_and_temporary_recovery(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]

    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-degraded", dataset)
        _seed_logs(ctrl, "run-degraded", parsed.event_id, ["transient"] * 3)
        resp = _upsert(client, "run-degraded", parsed, _expected_record(parsed, None))
        assert resp.status_code == 200

        _seed_run(ctrl, "run-recovered", dataset)
        _seed_logs(ctrl, "run-recovered", parsed.event_id, ["transient", "transient", "success"])
        resp = _upsert(
            client,
            "run-recovered",
            parsed,
            _expected_record(parsed, catalogue[parsed.company_domain]),
        )
        assert resp.status_code == 200

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        degraded = verify_run(
            verifier,
            "run-degraded",
            catalogue=catalogue,
            scenario="persistent-enrichment-outage",
        )
        recovered = verify_run(
            verifier,
            "run-recovered",
            catalogue=catalogue,
            scenario="temp-enrichment-outage",
        )
    degraded_verdict = degraded.events[0]
    assert degraded_verdict.status.value == "verified"
    assert degraded_verdict.expected_terminal_state == "escalated"
    assert recovered.events[0].status.value == "verified"
    assert recovered.events[0].expected_terminal_state == "verified"


def test_duplicate_delivery_and_repeat_lead(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=20, seed=42, dup=10.0, repeat=10.0))
    catalogue = _catalogue_for(dataset)
    parsed_list = _parsed(dataset)
    by_id = {p.event_id: p for p in parsed_list}
    groups: dict[str, list[LeadEvent]] = {}
    for parsed in parsed_list:
        groups.setdefault(parsed.business_key, []).append(parsed)
    repeat_group = next(
        members for members in groups.values() if len({m.event_id for m in members}) > 1
    )
    winner = max(repeat_group, key=lambda p: (p.received_at, p.event_id))
    flagged_plain = next(
        event
        for event in dataset.events
        if event.deliveries == 2 and len(groups[by_id[event.event_id].business_key]) == 1
    )

    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-dup", dataset)
        for parsed in parsed_list:
            _seed_logs(ctrl, "run-dup", parsed.event_id, ["success"])
        # Repeat group: winner arrives first (creates), losers go stale.
        _upsert(
            client,
            "run-dup",
            winner,
            _expected_record(winner, catalogue[winner.company_domain]),
        )
        for loser in repeat_group:
            if loser.event_id != winner.event_id:
                stale = _upsert(
                    client,
                    "run-dup",
                    loser,
                    _expected_record(loser, catalogue[loser.company_domain]),
                )
                assert stale.status_code == 409
        # Everyone else: normal create, except the flagged plain event which
        # is delivered twice (create + exact duplicate).
        handled = {p.event_id for p in repeat_group}
        for parsed in parsed_list:
            if parsed.event_id in handled:
                continue
            record = _expected_record(parsed, catalogue[parsed.company_domain])
            assert _upsert(client, "run-dup", parsed, record).status_code == 200
            if parsed.event_id == flagged_plain.event_id:
                dup = _upsert(client, "run-dup", parsed, record, attempt=2)
                assert dup.json()["status"] == "duplicate"

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-dup", catalogue=catalogue)
    verdicts = _verdicts(report)
    assert report.counts_by_status["verified"] == 20
    flagged = verdicts[flagged_plain.event_id]
    assert flagged.duplicate_detected is True
    for loser in repeat_group:
        if loser.event_id != winner.event_id:
            assert verdicts[loser.event_id].expected_terminal_state == "superseded"
            assert verdicts[loser.event_id].status.value == "verified"


def test_audit_replay_mismatch_detected(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    record = _expected_record(parsed, catalogue[parsed.company_domain])

    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
    ):
        _seed_run(ctrl, "run-replay", dataset)
        _seed_logs(ctrl, "run-replay", parsed.event_id, ["success"])
        # Crafted inconsistency: an earlier-received write claims "updated"
        # after a later-received create — replay must flag it.
        sim.execute(
            """
            INSERT INTO sim.crm_records
                (run_id, business_key, event_id, record_data, received_at,
                 accepted_event_id, accepted_received_at)
            VALUES ('run-replay', %s, 'evt-early', %s, %s, 'evt-early', %s)
            """,
            (
                parsed.business_key,
                Jsonb(record),
                parsed.received_at - timedelta(hours=1),
                parsed.received_at - timedelta(hours=1),
            ),
        )
        for event_id, when, outcome, operation in (
            (parsed.event_id, parsed.received_at, "created", "create"),
            (
                "evt-early",
                parsed.received_at - timedelta(hours=1),
                "updated",
                "update",
            ),
        ):
            sim.execute(
                """
                INSERT INTO sim.crm_audit_log
                    (run_id, business_key, event_id, operation, outcome, attempt,
                     request_payload, observed_state)
                VALUES ('run-replay', %s, %s, %s, %s, 1, %s, %s)
                """,
                (
                    parsed.business_key,
                    event_id,
                    operation,
                    outcome,
                    Jsonb(
                        {
                            "business_key": parsed.business_key,
                            "event_id": event_id,
                            "received_at": when.isoformat().replace("+00:00", "Z"),
                            "record": record,
                        }
                    ),
                    Jsonb({"event_id": event_id, "record": record}),
                ),
            )

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-replay", catalogue=catalogue)
    verdict = report.events[0]
    assert verdict.status.value == "mismatched"
    assert verdict.audit.value == "mismatched"
    assert any(v.code == "audit_decision_mismatch" for v in verdict.violations)


def test_worker_interruption_unresolved(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, _sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        _seed_run(ctrl, "run-interrupted", dataset)
        _seed_logs(ctrl, "run-interrupted", parsed.event_id, ["success"])

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(
            verifier,
            "run-interrupted",
            catalogue=catalogue,
            receipts={parsed.event_id: ReceiptState(terminal_status=None)},
        )
    assert report.events[0].status.value == "unresolved"


def test_crash_after_write_telemetry_incomplete(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    record = _expected_record(parsed, catalogue[parsed.company_domain])
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
    ):
        _seed_run(ctrl, "run-crash", dataset)
        _seed_logs(ctrl, "run-crash", parsed.event_id, ["success"])
        # Correct row + audit written directly (no middleware self-log row:
        # the writing process died before telemetry persisted).
        sim.execute(
            """
            INSERT INTO sim.crm_records
                (run_id, business_key, event_id, record_data, received_at,
                 accepted_event_id, accepted_received_at)
            VALUES ('run-crash', %s, %s, %s, %s, %s, %s)
            """,
            (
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
            VALUES ('run-crash', %s, %s, 'create', 'created', 1, %s, %s)
            """,
            (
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

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-crash", catalogue=catalogue)
    verdict = report.events[0]
    assert verdict.status.value == "verified"
    assert verdict.business.value == "verified"
    assert verdict.telemetry.value in ("incomplete", "unavailable")
    assert any(v.code == "telemetry_incomplete" for v in verdict.violations)


def test_invalid_event_rejected_and_accepted_invalid(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=10, seed=42, invalid=10.0))
    catalogue = _catalogue_for(dataset)
    invalid_event = next(e for e in dataset.events if validate_lead_event(e.payload).event is None)

    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-invalid", dataset)
        for parsed in _parsed(dataset):
            _seed_valid_event(client, ctrl, "run-invalid", parsed, catalogue)
        # Second run: the invalid event was wrongly accepted into CRM.
        _seed_run(ctrl, "run-invalid-accepted", dataset)
        sim.execute(
            """
            INSERT INTO sim.crm_records
                (run_id, business_key, event_id, record_data, received_at,
                 accepted_event_id, accepted_received_at)
            VALUES ('run-invalid-accepted', 'bogus@example.com', %s, '{}'::jsonb,
                     now(), %s, now())
            """,
            (invalid_event.event_id, invalid_event.event_id),
        )
        sim.execute(
            """
            INSERT INTO sim.crm_audit_log
                (run_id, business_key, event_id, operation, outcome, attempt,
                 request_payload)
            VALUES ('run-invalid-accepted', 'bogus@example.com', %s,
                    'create', 'created', 1, '{}'::jsonb)
            """,
            (invalid_event.event_id,),
        )

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        clean = _verdicts(verify_run(verifier, "run-invalid", catalogue=catalogue))
        dirty = _verdicts(verify_run(verifier, "run-invalid-accepted", catalogue=catalogue))
    assert clean[invalid_event.event_id].status.value == "rejected"
    assert dirty[invalid_event.event_id].status.value == "mismatched"
    assert any(v.code == "invalid_event_accepted" for v in dirty[invalid_event.event_id].violations)


def test_dataset_mismatch_and_missing_run(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, _sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=2))
    catalogue = _catalogue_for(dataset)
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        _seed_run(ctrl, "run-hash", dataset)

    tampered = generate_workload(_cfg(events=2, seed=43))
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-hash", catalogue=catalogue, dataset=tampered)
        assert report.dataset_hash_matches is False
        assert any(v.code == "run_dataset_mismatch" for v in report.report_violations)
        with pytest.raises(VerifierInputError):
            verify_run(verifier, "no-such-run", catalogue=catalogue)


def test_committed_catalogue_loads_as_contract_exact(
    scratch: tuple[str, str, str, str],
) -> None:
    from pathlib import Path

    catalogue = load_catalogue_domains(
        Path(__file__).resolve().parents[1] / "mockoon" / "catalog" / "domains.json"
    )
    assert len(catalogue) == 12
    assert catalogue["competitor.example"].industry == "competitor"


# --- 4.2 adversarial detection classes -------------------------------------


def _seed_correct(
    client: TestClient,
    conn: psycopg.Connection[Any],
    run_id: str,
    parsed: LeadEvent,
    catalogue: dict[str, EnrichmentResult],
) -> dict[str, Any]:
    _seed_logs(conn, run_id, parsed.event_id, ["success"])
    record = _expected_record(parsed, catalogue[parsed.company_domain])
    resp = _upsert(client, run_id, parsed, record)
    assert resp.status_code == 200
    return record


def test_duplicate_create_detected(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-dupcreate", dataset)
        record = _seed_correct(client, ctrl, "run-dupcreate", parsed, catalogue)
        # Second create outcome for the same key (crafted duplicate side effect).
        sim.execute(
            """
            INSERT INTO sim.crm_audit_log
                (run_id, business_key, event_id, operation, outcome, attempt,
                 request_payload, observed_state)
            VALUES ('run-dupcreate', %s, %s, 'create', 'created', 2, %s, %s)
            """,
            (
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
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-dupcreate", catalogue=catalogue)
    verdict = report.events[0]
    assert verdict.status.value == "mismatched"
    assert any(v.code == "duplicate_create" for v in verdict.violations)


def test_wrong_qualification_and_incomplete_enrichment_detected(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=2))
    catalogue = _catalogue_for(dataset)
    parsed_list = _parsed(dataset)
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-qual", dataset)
        _seed_correct(client, ctrl, "run-qual", parsed_list[0], catalogue)
        _seed_correct(client, ctrl, "run-qual", parsed_list[1], catalogue)
        sim.execute(
            """
            UPDATE sim.crm_records
            SET record_data = record_data || '{"qualification_status": "not_qualified"}'::jsonb
            WHERE run_id = 'run-qual' AND business_key = %s
            """,
            (parsed_list[0].business_key,),
        )
        sim.execute(
            """
            UPDATE sim.crm_records
            SET record_data = record_data || '{"industry": null, "confidence": null}'::jsonb
            WHERE run_id = 'run-qual' AND business_key = %s
            """,
            (parsed_list[1].business_key,),
        )
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-qual", catalogue=catalogue)
    verdicts = _verdicts(report)
    qual = verdicts[parsed_list[0].event_id]
    assert qual.status.value == "mismatched"
    assert any(v.code == "field_mismatch" and v.expected == "qualified" for v in qual.violations)
    incomplete = verdicts[parsed_list[1].event_id]
    assert incomplete.status.value == "mismatched"
    assert any(v.code == "field_mismatch" for v in incomplete.violations)


def test_unexpected_side_effect_surfaced_at_report_level(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-ghost", dataset)
        _seed_correct(client, ctrl, "run-ghost", parsed, catalogue)
        sim.execute(
            """
            INSERT INTO sim.crm_records
                (run_id, business_key, event_id, record_data, received_at,
                 accepted_event_id, accepted_received_at)
            VALUES ('run-ghost', 'ghost@example.com', 'evt-ghost', '{}'::jsonb,
                    now(), 'evt-ghost', now())
            """
        )
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-ghost", catalogue=catalogue)
    assert report.events[0].status.value == "verified"
    assert any(
        v.code == "unexpected_side_effect" and v.business_key == "ghost@example.com"
        for v in report.report_violations
    )


def test_false_success_and_stale_overwrite_detected(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    record = _expected_record(parsed, catalogue[parsed.company_domain])
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-false", dataset)
        _seed_correct(client, ctrl, "run-false", parsed, catalogue)
        # False success: row claims a different accepted event with thin data.
        sim.execute(
            """
            UPDATE sim.crm_records
            SET accepted_event_id = 'evt-impostor', event_id = 'evt-impostor',
                record_data = '{"email": "x@example.com"}'::jsonb
            WHERE run_id = 'run-false'
            """
        )
        _ = record
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-false", catalogue=catalogue)
    verdict = report.events[0]
    assert verdict.status.value == "mismatched"
    assert any(v.code == "wrong_winner" for v in verdict.violations)


def test_missing_audit_write_detected(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    record = _expected_record(parsed, catalogue[parsed.company_domain])
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        psycopg.connect(sim_dsn, autocommit=True) as sim,
    ):
        _seed_run(ctrl, "run-noaudit", dataset)
        _seed_logs(ctrl, "run-noaudit", parsed.event_id, ["success"])
        _seed_logs(ctrl, "run-noaudit", parsed.event_id, [])  # no-op keep shape
        sim.execute(
            """
            INSERT INTO sim.crm_records
                (run_id, business_key, event_id, record_data, received_at,
                 accepted_event_id, accepted_received_at)
            VALUES ('run-noaudit', %s, %s, %s, %s, %s, %s)
            """,
            (
                parsed.business_key,
                parsed.event_id,
                Jsonb(record),
                parsed.received_at,
                parsed.event_id,
                parsed.received_at,
            ),
        )
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(verifier, "run-noaudit", catalogue=catalogue)
    verdict = report.events[0]
    assert verdict.status.value == "mismatched"
    assert verdict.audit.value == "insufficient_evidence"
    assert any(v.code == "missing_audit_write" for v in verdict.violations)


def test_cross_run_leakage_detected(scratch: tuple[str, str, str, str]) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-leak-a", dataset)
        _seed_correct(client, ctrl, "run-leak-a", parsed, catalogue)
        # Same dataset under run B, but no writes in run B at all.
        _seed_run(ctrl, "run-leak-b", dataset)
        _seed_logs(ctrl, "run-leak-b", parsed.event_id, ["success"])

    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        a = verify_run(verifier, "run-leak-a", catalogue=catalogue)
        b = verify_run(verifier, "run-leak-b", catalogue=catalogue)
    assert a.events[0].status.value == "verified"
    assert b.events[0].status.value == "mismatched"
    assert any(v.code == "missing_crm_row" for v in b.events[0].violations)


def test_unavailable_enrichment_false_success_detected(
    scratch: tuple[str, str, str, str],
) -> None:
    _name, controller_dsn, sim_dsn, verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=1))
    catalogue = _catalogue_for(dataset)
    parsed = _parsed(dataset)[0]
    with (
        psycopg.connect(controller_dsn, autocommit=True) as ctrl,
        TestClient(create_app(sim_dsn)) as client,
    ):
        _seed_run(ctrl, "run-false-ok", dataset)
        _seed_logs(ctrl, "run-false-ok", parsed.event_id, ["transient"] * 3)
        # Implementation falsely claims an enriched, qualified success.
        resp = _upsert(
            client,
            "run-false-ok",
            parsed,
            _expected_record(parsed, catalogue[parsed.company_domain]),
        )
        assert resp.status_code == 200
    with psycopg.connect(verifier_dsn, autocommit=True) as verifier:
        report = verify_run(
            verifier,
            "run-false-ok",
            catalogue=catalogue,
            scenario="persistent-enrichment-outage",
        )
    verdict = report.events[0]
    assert verdict.status.value == "mismatched"
    assert verdict.expected_terminal_state == "escalated"
    assert any(v.code == "field_mismatch" for v in verdict.violations)
