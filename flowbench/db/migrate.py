"""Versioned, checksummed SQL migrations.

Contract:

- files live in ``db/migrations`` and are named ``NNNN_lower_snake.sql``;
- versions are contiguous from 1 — a gap or duplicate fails;
- applied versions and SHA-256 checksums are recorded in
  ``bench.schema_migrations``;
- re-running is a no-op;
- a changed already-applied file, or an applied version with no file, is an
  error (the database is never silently recreated or dropped);
- each migration runs in its own transaction, so a failure rolls back that
  migration only.
"""

from __future__ import annotations

import hashlib
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg import sql

from flowbench.db.env import (
    REPO_ROOT,
    ROLE_PASSWORD_ENV,
    admin_dsn,
    ensure_env_loaded,
    role_passwords,
)

MIGRATIONS_DIR: Final[Path] = REPO_ROOT / "db" / "migrations"
_FILENAME: Final[re.Pattern[str]] = re.compile(r"^(?P<version>\d{4})_(?P<name>[a-z0-9_]+)\.sql$")
_ADVISORY_LOCK_KEY: Final[int] = 0x464C5742  # "FLWB"


class MigrationError(RuntimeError):
    """Raised when migration state or a migration file is invalid."""


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    path: Path
    checksum: str

    @property
    def label(self) -> str:
        return f"{self.version:04d}_{self.name}"


@dataclass(frozen=True)
class AppliedMigration:
    version: int
    name: str
    checksum: str
    applied_at: datetime
    applied_by: str


@dataclass(frozen=True)
class MigrationResult:
    applied: tuple[Migration, ...] = ()
    already_applied: int = 0
    provisioned_roles: tuple[str, ...] = ()
    missing_passwords: tuple[str, ...] = ()

    @property
    def changed(self) -> bool:
        return bool(self.applied) or bool(self.provisioned_roles)


@dataclass(frozen=True)
class MigrationStatus:
    applied: tuple[AppliedMigration, ...]
    pending: tuple[Migration, ...]


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def discover_migrations(directory: Path | None = None) -> list[Migration]:
    """Discover, validate, and order migration files.

    Raises ``MigrationError`` for a missing directory, an invalid filename, a
    duplicate version, or a version gap.
    """

    root = directory or MIGRATIONS_DIR
    if not root.is_dir():
        raise MigrationError(f"migrations directory does not exist: {root}")

    migrations: list[Migration] = []
    seen: dict[int, Path] = {}
    for path in sorted(root.glob("*.sql")):
        match = _FILENAME.match(path.name)
        if match is None:
            raise MigrationError(
                f"invalid migration filename {path.name!r}; expected NNNN_lower_snake.sql"
            )
        version = int(match.group("version"))
        if version in seen:
            raise MigrationError(
                f"duplicate migration version {version:04d}: {seen[version].name} and {path.name}"
            )
        seen[version] = path
        migrations.append(
            Migration(
                version=version,
                name=match.group("name"),
                path=path,
                checksum=_checksum(path),
            )
        )

    migrations.sort(key=lambda migration: migration.version)
    actual = [migration.version for migration in migrations]
    expected = list(range(1, len(migrations) + 1))
    if actual != expected:
        raise MigrationError(
            f"migration versions must be contiguous from 1; found {actual}, expected {expected}"
        )
    return migrations


def _bootstrap(conn: psycopg.Connection[Any]) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS bench")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bench.schema_migrations (
            version integer PRIMARY KEY,
            name text NOT NULL,
            checksum text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT now(),
            applied_by text NOT NULL DEFAULT current_user,
            duration_ms integer
        )
        """
    )


def _read_applied(conn: psycopg.Connection[Any]) -> list[AppliedMigration]:
    rows = conn.execute(
        """
        SELECT version, name, checksum, applied_at, applied_by
        FROM bench.schema_migrations
        ORDER BY version
        """
    ).fetchall()
    return [
        AppliedMigration(
            version=int(version),
            name=str(name),
            checksum=str(checksum),
            applied_at=applied_at,
            applied_by=str(applied_by),
        )
        for version, name, checksum, applied_at, applied_by in rows
    ]


def _verify_applied(applied: list[AppliedMigration], known: dict[int, Migration]) -> None:
    for migration in applied:
        file = known.get(migration.version)
        if file is None:
            raise MigrationError(
                f"database has applied migration {migration.version:04d}_{migration.name} "
                "but the file is missing; refusing to continue"
            )
        if file.checksum != migration.checksum:
            raise MigrationError(
                f"migration {file.label} changed after it was applied "
                f"(recorded {migration.checksum[:12]}…, file {file.checksum[:12]}…); "
                "add a new migration instead of editing history"
            )


def _provision_roles(
    conn: psycopg.Connection[Any],
    passwords: Mapping[str, str],
) -> list[str]:
    unknown = sorted(set(passwords) - set(ROLE_PASSWORD_ENV))
    if unknown:
        raise MigrationError(f"passwords supplied for unknown roles: {unknown}")

    provisioned: list[str] = []
    for role, password in passwords.items():
        if not password:
            continue
        try:
            conn.execute(
                sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(password)
                )
            )
        except psycopg.Error as exc:
            raise MigrationError(f"could not provision role {role}: {exc}") from exc
        provisioned.append(role)
    return provisioned


def apply_migrations(
    *,
    dsn: str | None = None,
    migrations_dir: Path | None = None,
    provision: bool = True,
    passwords: Mapping[str, str] | None = None,
) -> MigrationResult:
    """Apply pending migrations and optionally activate role logins.

    ``provision=False`` leaves the roles NOLOGIN, which is useful for a schema
    check that must not touch credentials. Missing passwords are reported in
    ``MigrationResult.missing_passwords`` rather than failing the migration.
    """

    ensure_env_loaded()
    migrations = discover_migrations(migrations_dir)
    known = {migration.version: migration for migration in migrations}
    conninfo = dsn or admin_dsn()

    applied_versions: set[int] = set()
    newly_applied: list[Migration] = []

    with psycopg.connect(conninfo, autocommit=True) as conn:
        _bootstrap(conn)
        conn.execute("SELECT pg_advisory_lock(%s)", (_ADVISORY_LOCK_KEY,))
        try:
            applied = _read_applied(conn)
            _verify_applied(applied, known)
            applied_versions = {row.version for row in applied}

            for migration in migrations:
                if migration.version in applied_versions:
                    continue
                started = time.monotonic()
                try:
                    with conn.transaction():
                        conn.execute(migration.path.read_text(encoding="utf-8"))
                        conn.execute(
                            """
                            INSERT INTO bench.schema_migrations
                                (version, name, checksum, duration_ms)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (
                                migration.version,
                                migration.name,
                                migration.checksum,
                                int((time.monotonic() - started) * 1000),
                            ),
                        )
                except psycopg.Error as exc:
                    raise MigrationError(f"migration {migration.label} failed: {exc}") from exc
                newly_applied.append(migration)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_ADVISORY_LOCK_KEY,))

        provisioned: list[str] = []
        missing: list[str] = []
        if provision:
            credentials = dict(passwords) if passwords is not None else role_passwords()
            missing = [role for role in ROLE_PASSWORD_ENV if not credentials.get(role)]
            provisioned = _provision_roles(conn, credentials)

    return MigrationResult(
        applied=tuple(newly_applied),
        already_applied=len(applied_versions),
        provisioned_roles=tuple(provisioned),
        missing_passwords=tuple(missing),
    )


def migration_status(
    *,
    dsn: str | None = None,
    migrations_dir: Path | None = None,
) -> MigrationStatus:
    """Return applied and pending migrations without changing anything."""

    ensure_env_loaded()
    migrations = discover_migrations(migrations_dir)
    known = {migration.version: migration for migration in migrations}
    with psycopg.connect(dsn or admin_dsn(), autocommit=True) as conn:
        registry_exists = conn.execute(
            "SELECT to_regclass('bench.schema_migrations') IS NOT NULL"
        ).fetchone()
        applied = _read_applied(conn) if registry_exists and registry_exists[0] else []
    _verify_applied(applied, known)
    applied_versions = {row.version for row in applied}
    pending = tuple(m for m in migrations if m.version not in applied_versions)
    return MigrationStatus(applied=tuple(applied), pending=pending)
