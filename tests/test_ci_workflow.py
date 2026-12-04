"""Static checks for the GitHub Actions workflow.

These run in the normal unit job, so a broken or secret-bearing workflow fails
before it reaches GitHub.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "ci.yml"


def _text() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def _workflow() -> dict[str, Any]:
    data = yaml.safe_load(_text())
    assert isinstance(data, dict)
    return data


def test_workflow_parses_and_has_expected_jobs() -> None:
    jobs = _workflow().get("jobs")
    assert isinstance(jobs, dict)
    assert set(jobs) == {"lint", "typecheck", "unit", "integration"}


def test_workflow_triggers_on_pull_requests_and_main() -> None:
    text = _text()
    assert "\n  pull_request:\n" in text
    assert "\n  push:\n    branches: [main]\n" in text


def test_lint_typecheck_and_unit_run_the_make_targets() -> None:
    steps = "\n".join(
        str(step.get("run", ""))
        for job in _workflow()["jobs"].values()
        for step in job.get("steps", [])
    )
    assert "make lint" in steps
    assert "make typecheck" in steps
    assert 'pytest -m "not integration and not e2e"' in steps


def test_integration_uses_postgres_17_and_real_tests() -> None:
    integration = _workflow()["jobs"]["integration"]
    assert integration["services"]["postgres"]["image"] == "postgres:17"
    runs = "\n".join(str(step.get("run", "")) for step in integration["steps"])
    assert "scripts/ci_bootstrap_postgres.py" in runs
    assert "scripts/migrate.py" in runs
    assert 'pytest -m "integration and not e2e"' in runs


def test_workflow_references_no_repository_secrets() -> None:
    assert "secrets." not in _text()


def test_role_passwords_are_generated_per_run_not_committed() -> None:
    text = _text()
    assert "openssl rand -hex 16" in text
    for name in (
        "N8N_DB_PASSWORD",
        "FLOWBENCH_CONTROLLER_PASSWORD",
        "FLOWBENCH_SIM_PASSWORD",
        "FLOWBENCH_APP_PASSWORD",
        "FLOWBENCH_VERIFIER_PASSWORD",
    ):
        assert f'echo "{name}=$(openssl rand -hex 16)"' in text
        assert f"{name}: ci-" not in text


def test_reports_are_uploaded_on_failure() -> None:
    for job in _workflow()["jobs"].values():
        for step in job.get("steps", []):
            if step.get("uses", "").startswith("actions/upload-artifact"):
                assert step.get("if") == "failure()"
                assert step["with"]["path"] == "reports/tmp/"
