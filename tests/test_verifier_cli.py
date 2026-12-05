"""Integration tests for the verifier CLI and verification/v1 output (4.3).

In-process CLI invocation against a scratch database (env vars point the
CLI at it). Covers the frozen exit-code matrix (0 acceptable / 1 report
not acceptable / 2 no valid report), strict schema validation of the
canonical JSON output, byte determinism, manifest-hash checking, and the
persist/read-only boundary.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from benchmark.verifier import main
from benchmark.workload import generate_workload, manifest_json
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
from simulator.crm import create_app

from tests.test_verifier import (
    _catalogue_for,
    _cfg,
    _parsed,
    _seed_logs,
    _seed_run,
    _seed_valid_event,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = REPO_ROOT / "benchmark" / "verification-v1.schema.json"
REQUIRED_ENV = ("POSTGRES_PASSWORD", *ROLE_PASSWORD_ENV.values())


@pytest.fixture(scope="module")
def env_ready() -> None:
    reset_env_cache()
    ensure_env_loaded()
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        pytest.skip(f"database integration environment missing: {', '.join(missing)}")


@pytest.fixture
def scratch(env_ready: None) -> Iterator[tuple[str, str, str, str]]:
    name = f"flowbench_cli_{uuid.uuid4().hex[:10]}"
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


def _check(instance: Any, schema: dict[str, Any], root: dict[str, Any], path: str) -> None:
    """Minimal strict checker for the schema subset used by verification/v1."""
    if "$ref" in schema:
        ref = schema["$ref"]
        assert ref.startswith("#/$defs/")
        _check(instance, root["$defs"][ref.removeprefix("#/$defs/")], root, path)
        return
    if "const" in schema:
        assert instance == schema["const"], f"{path}: const mismatch"
    if "enum" in schema:
        assert instance in schema["enum"], f"{path}: {instance!r} not in enum"
    expected_type = schema.get("type")
    if expected_type is not None:
        types = expected_type if isinstance(expected_type, list) else [expected_type]
        ok = False
        for t in types:
            if (
                (t == "object" and isinstance(instance, dict))
                or (t == "array" and isinstance(instance, list))
                or (t == "string" and isinstance(instance, str))
                or (t == "boolean" and isinstance(instance, bool))
                or (t == "integer" and isinstance(instance, int) and not isinstance(instance, bool))
                or (t == "null" and instance is None)
            ):
                ok = True
        assert ok, f"{path}: type mismatch for {instance!r}"
    if isinstance(instance, dict):
        for key in schema.get("required", []):
            assert key in instance, f"{path}: missing required {key}"
        props = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            extra = set(instance) - set(props)
            assert not extra, f"{path}: additional properties {extra}"
        for key, subschema in props.items():
            if key in instance:
                _check(instance[key], subschema, root, f"{path}.{key}")
        addl = schema.get("additionalProperties")
        if isinstance(addl, dict):
            for key, value in instance.items():
                if key not in props:
                    _check(value, addl, root, f"{path}.{key}")
    if isinstance(instance, list) and "items" in schema:
        for index, item in enumerate(instance):
            _check(item, schema["items"], root, f"{path}[{index}]")


def _validate_schema(payload: Any) -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    _check(payload, schema, schema, "$")


@pytest.fixture
def cli_env(
    scratch: tuple[str, str, str, str], monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[str, Path]]:
    name = scratch[0]
    monkeypatch.setenv("POSTGRES_DB", name)
    dataset = generate_workload(_cfg(events=3))
    catalogue = _catalogue_for(dataset)
    cat_path = Path(__file__).parent / f".catalogue-{uuid.uuid4().hex[:8]}.json"
    cat_path.write_text(
        json.dumps(
            [
                {
                    "domain": domain,
                    "industry": item.industry,
                    "company_size": item.company_size,
                    "confidence": item.confidence,
                }
                for domain, item in sorted(catalogue.items())
            ]
        ),
        encoding="utf-8",
    )
    yield name, cat_path
    cat_path.unlink(missing_ok=True)


def _quiet_logs(capsys: pytest.CaptureFixture[str]) -> None:
    """Route structured logs to stderr and drain seeding-phase noise.

    TestClient portal threads can emit late log lines after seeding; the
    CLI owns stdout for its JSON report, so reconfigure + drain first.
    """
    import sys

    from flowbench.logging import configure_logging

    configure_logging(component="verifier", stream=sys.stderr)
    capsys.readouterr()


def _seed_ok_run(scratch: tuple[str, str, str, str], run_id: str) -> tuple[Any, Any]:
    _name, controller_dsn, _sim_dsn, _verifier_dsn = scratch
    dataset = generate_workload(_cfg(events=3))
    catalogue = _catalogue_for(dataset)
    ctrl = psycopg.connect(controller_dsn, autocommit=True)
    _seed_run(ctrl, run_id, dataset)
    return dataset, catalogue


def test_cli_valid_run_exit_zero_schema_and_determinism(
    scratch: tuple[str, str, str, str],
    cli_env: tuple[str, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    _name, controller_dsn, sim_dsn, _verifier_dsn = scratch
    _db, cat_path = cli_env
    dataset, catalogue = _seed_ok_run(scratch, "run-cli-ok")
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        from fastapi.testclient import TestClient

        with TestClient(create_app(sim_dsn)) as client:
            for parsed in _parsed(dataset):
                _seed_valid_event(client, ctrl, "run-cli-ok", parsed, catalogue)

    _quiet_logs(capsys)
    first_code = main(["--run-id", "run-cli-ok", "--catalogue", str(cat_path)])
    first_out = capsys.readouterr().out
    second_code = main(["--run-id", "run-cli-ok", "--catalogue", str(cat_path)])
    second_out = capsys.readouterr().out

    assert first_code == 0
    assert second_code == 0
    assert first_out == second_out  # byte-identical canonical output
    payload = json.loads(first_out)
    assert payload["schema_version"] == "verification/v1"
    _validate_schema(payload)
    assert payload["counts_by_status"]["verified"] == 3
    assert all(e["status"] == "verified" for e in payload["events"])


def test_cli_violations_and_insufficient_evidence_exit_one(
    scratch: tuple[str, str, str, str],
    cli_env: tuple[str, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    _name, controller_dsn, _sim_dsn, _verifier_dsn = scratch
    _db, cat_path = cli_env
    dataset, _catalogue = _seed_ok_run(scratch, "run-cli-bad")
    parsed_list = _parsed(dataset)
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        # No logs/writes at all for run-cli-bad: insufficient evidence.
        _seed_logs(ctrl, "run-cli-bad", parsed_list[0].event_id, ["success"])

    _quiet_logs(capsys)
    code = main(["--run-id", "run-cli-bad", "--catalogue", str(cat_path)])
    payload = json.loads(capsys.readouterr().out)
    assert code == 1
    _validate_schema(payload)
    statuses = {e["event_id"]: e["status"] for e in payload["events"]}
    assert statuses[parsed_list[0].event_id] == "mismatched"  # missing row
    assert statuses[parsed_list[1].event_id] == "insufficient_evidence"
    assert payload["counts_by_status"]["mismatched"] == 1
    assert payload["counts_by_status"]["insufficient_evidence"] == 2


def test_cli_missing_run_and_bad_catalogue_exit_two(
    scratch: tuple[str, str, str, str],
    cli_env: tuple[str, Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    _db, cat_path = cli_env
    code = main(["--run-id", "run-does-not-exist", "--catalogue", str(cat_path)])
    captured = capsys.readouterr()
    assert code == 2
    assert json.loads(captured.err)["exit_code"] == 2
    assert captured.out == ""

    code = main(["--run-id", "run-does-not-exist", "--catalogue", "/nonexistent/cat.json"])
    assert code == 2
    capsys.readouterr()


def test_cli_manifest_check_and_persist_boundary(
    scratch: tuple[str, str, str, str],
    cli_env: tuple[str, Path],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    _name, controller_dsn, sim_dsn, _verifier_dsn = scratch
    _db, cat_path = cli_env
    dataset, catalogue = _seed_ok_run(scratch, "run-cli-manifest")
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        from fastapi.testclient import TestClient

        with TestClient(create_app(sim_dsn)) as client:
            for parsed in _parsed(dataset):
                _seed_valid_event(client, ctrl, "run-cli-manifest", parsed, catalogue)

    good_manifest = tmp_path / "manifest.json"
    good_manifest.write_text(manifest_json(dataset), encoding="utf-8")
    tampered = tmp_path / "manifest-tampered.json"
    tampered.write_text(
        manifest_json(dataset).replace("evt-000001", "evt-000099", 1),
        encoding="utf-8",
    )

    _quiet_logs(capsys)
    code = main(
        [
            "--run-id",
            "run-cli-manifest",
            "--catalogue",
            str(cat_path),
            "--manifest",
            str(tampered),
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 1
    assert payload["dataset_hash_matches"] is False
    assert any(v["code"] == "run_dataset_mismatch" for v in payload["report_violations"])

    code = main(
        [
            "--run-id",
            "run-cli-manifest",
            "--catalogue",
            str(cat_path),
            "--manifest",
            str(good_manifest),
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["dataset_hash_matches"] is True

    # Without --persist nothing was written; with it, verdicts land.
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        row = ctrl.execute(
            "SELECT count(*) FROM bench.verification_results WHERE run_id = 'run-cli-manifest'"
        ).fetchone()
        assert row is not None and row[0] == 0
    code = main(
        [
            "--run-id",
            "run-cli-manifest",
            "--catalogue",
            str(cat_path),
            "--persist",
        ]
    )
    capsys.readouterr()
    assert code == 0
    with psycopg.connect(controller_dsn, autocommit=True) as ctrl:
        row = ctrl.execute(
            "SELECT count(*) FROM bench.verification_results WHERE run_id = 'run-cli-manifest'"
        ).fetchone()
        assert row is not None and row[0] == 3
