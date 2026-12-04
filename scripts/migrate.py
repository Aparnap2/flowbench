#!/usr/bin/env python3
"""Apply FlowBench database migrations.

Usage:
    uv run python scripts/migrate.py
    uv run python scripts/migrate.py --status
    uv run python scripts/migrate.py --no-provision-roles
"""

from __future__ import annotations

import argparse
from pathlib import Path

from flowbench.console import err, out
from flowbench.db import (
    DatabaseEnvError,
    MigrationError,
    apply_migrations,
    migration_status,
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Apply versioned FlowBench migrations.")
    parser.add_argument(
        "--dsn",
        help="admin connection string (defaults to POSTGRES_* from the environment/.env)",
    )
    parser.add_argument(
        "--migrations-dir",
        type=Path,
        default=None,
        help="directory containing NNNN_name.sql files (default: db/migrations)",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="show applied and pending migrations without changing anything",
    )
    parser.add_argument(
        "--no-provision-roles",
        action="store_true",
        help="do not activate role logins; schemas and grants still apply",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.status:
            status = migration_status(dsn=args.dsn, migrations_dir=args.migrations_dir)
            for row in status.applied:
                out(
                    f"applied {row.version:04d}_{row.name} "
                    f"at {row.applied_at.isoformat()} by {row.applied_by}"
                )
            for migration in status.pending:
                out(f"pending {migration.label}")
            if not status.applied and not status.pending:
                out("no migrations found")
            return 0

        result = apply_migrations(
            dsn=args.dsn,
            migrations_dir=args.migrations_dir,
            provision=not args.no_provision_roles,
        )
    except (MigrationError, DatabaseEnvError) as exc:
        err(f"migration error: {exc}")
        return 1

    if result.applied:
        for migration in result.applied:
            out(f"applied {migration.label}")
    else:
        out("no pending migrations")
    out(f"already applied: {result.already_applied}")

    if result.provisioned_roles:
        out(f"provisioned logins: {', '.join(result.provisioned_roles)}")
    if result.missing_passwords:
        err("not provisioned (missing password env): " + ", ".join(result.missing_passwords))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
