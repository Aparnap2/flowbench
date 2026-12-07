"""Unit tests for migration discovery and environment parsing (no database)."""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest
from flowbench.db.env import (
    REPO_ROOT,
    ROLE_PASSWORD_ENV,
    ensure_env_loaded,
    load_env_file,
    reset_env_cache,
)
from flowbench.db.migrate import MIGRATIONS_DIR, MigrationError, discover_migrations
from flowbench.db.reset import RESET_ORDER, summarise


def test_repository_migrations_are_contiguous_and_checksummed() -> None:
    migrations = discover_migrations()
    assert [migration.version for migration in migrations] == [1, 2, 3, 4, 5, 6, 7, 8]
    assert migrations[0].label == "0001_schemas_and_roles"
    for migration in migrations:
        assert migration.path.exists()
        assert len(migration.checksum) == 64


def test_duplicate_versions_are_rejected(tmp_path: Path) -> None:
    (tmp_path / "0001_one.sql").write_text("select 1;", encoding="utf-8")
    (tmp_path / "0001_two.sql").write_text("select 2;", encoding="utf-8")
    with pytest.raises(MigrationError, match="duplicate migration version 0001"):
        discover_migrations(tmp_path)


def test_version_gaps_are_rejected(tmp_path: Path) -> None:
    (tmp_path / "0001_one.sql").write_text("select 1;", encoding="utf-8")
    (tmp_path / "0003_three.sql").write_text("select 3;", encoding="utf-8")
    with pytest.raises(MigrationError, match="must be contiguous"):
        discover_migrations(tmp_path)


def test_invalid_filenames_are_rejected(tmp_path: Path) -> None:
    (tmp_path / "1_bad.sql").write_text("select 1;", encoding="utf-8")
    with pytest.raises(MigrationError, match="invalid migration filename"):
        discover_migrations(tmp_path)


def test_missing_directory_is_reported(tmp_path: Path) -> None:
    with pytest.raises(MigrationError, match="does not exist"):
        discover_migrations(tmp_path / "nope")


def test_env_file_parser_handles_comments_and_quotes(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\n\nA=1\nB='two words'\nC=\"three\"\nNOT_A_PAIR\n",
        encoding="utf-8",
    )
    assert load_env_file(env_file) == {"A": "1", "B": "two words", "C": "three"}


def test_ensure_env_loaded_does_not_override_process_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("FLOWBENCH_TEST_VALUE=from-file\n", encoding="utf-8")
    monkeypatch.setenv("FLOWBENCH_TEST_VALUE", "from-process")
    reset_env_cache()

    ensure_env_loaded(env_file)

    assert os.environ["FLOWBENCH_TEST_VALUE"] == "from-process"


def test_reset_order_deletes_children_before_parents() -> None:
    assert RESET_ORDER[0] == "app.execution_records"
    assert RESET_ORDER[-1] == "bench.benchmark_runs"
    assert "sim.crm_audit_log" in RESET_ORDER
    assert "bench.schema_migrations" not in RESET_ORDER


def test_summarise_is_readable() -> None:
    assert summarise({}) == "no rows found for that run"
    summary = summarise({"sim.crm_records": 2, "bench.benchmark_runs": 0})
    assert "2 rows" in summary
    assert "sim.crm_records=2" in summary
    assert "bench.benchmark_runs" not in summary


def test_migrations_contain_no_literal_credentials() -> None:
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"PASSWORD\s+'", text), f"{path.name} contains a password literal"
        assert "flowbench_dev_only" not in text
        assert "n8n_dev_only" not in text


def test_migrations_do_not_silently_drop_or_truncate() -> None:
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8").upper()
        assert "DROP TABLE" not in text, f"{path.name} drops a table"
        assert "DROP SCHEMA" not in text, f"{path.name} drops a schema"
        assert "TRUNCATE" not in text, f"{path.name} truncates a table"


def test_env_example_leaves_role_passwords_empty() -> None:
    text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    for env_name in ROLE_PASSWORD_ENV.values():
        assert re.search(rf"^{env_name}=\s*$", text, re.MULTILINE), env_name


def test_env_file_is_gitignored() -> None:
    assert ".env" in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
