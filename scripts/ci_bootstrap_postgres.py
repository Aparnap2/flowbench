#!/usr/bin/env python3
"""Create the throwaway n8n role/database used by the CI integration job.

This is not a production bootstrap. It refuses to run outside GitHub Actions
unless ``--force`` is passed, because a local run could overwrite the n8n role
password or add objects to the real n8n database.

Credentials come from the environment. In CI every role password is generated
per run; no credential is committed to the workflow.
"""

from __future__ import annotations

import argparse
import os
from typing import Any

import psycopg
from flowbench.console import err, out
from flowbench.db import DatabaseEnvError, admin_dsn, ensure_env_loaded, n8n_dsn
from psycopg import sql


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise DatabaseEnvError(f"{name} is not set")
    return value


def _ensure_role(admin: psycopg.Connection[Any]) -> None:
    role = _env("N8N_DB_USER")
    password = _env("N8N_DB_PASSWORD")
    if admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone() is None:
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
    admin.execute(
        sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
            sql.Identifier(role), sql.Literal(password)
        )
    )


def _ensure_database(admin: psycopg.Connection[Any]) -> None:
    role = _env("N8N_DB_USER")
    dbname = _env("N8N_DB_NAME")
    exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)).fetchone()
    if exists is None:
        admin.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(dbname), sql.Identifier(role)
            )
        )


def _ensure_objects() -> None:
    with psycopg.connect(n8n_dsn(), autocommit=True) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS workflow_entity (id text PRIMARY KEY)")
        conn.execute("CREATE SCHEMA IF NOT EXISTS probe")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS probe.side_effect_attempt (
                id bigserial PRIMARY KEY,
                event_id text,
                written_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Bootstrap the CI-only n8n database.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="run outside GitHub Actions; use only against a throwaway database",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    ensure_env_loaded()
    if os.environ.get("CI") != "true" and not args.force:
        err("refusing outside CI; pass --force only for a throwaway database")
        return 2

    try:
        with psycopg.connect(admin_dsn(), autocommit=True) as admin:
            _ensure_role(admin)
            _ensure_database(admin)
        _ensure_objects()
    except (DatabaseEnvError, psycopg.Error) as exc:
        err(f"ci bootstrap failed: {exc}")
        return 1

    out("CI bootstrap complete: n8n role, database, and probe tables ready")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
