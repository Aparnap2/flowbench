"""Environment loading and DSN construction for the database roles.

Secrets are never read from source. The admin DSN comes from the existing
``POSTGRES_*`` variables; each application role gets its own password from a
``FLOWBENCH_*_PASSWORD`` variable. ``make env`` generates those into ``.env``,
which is git-ignored.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Final

from psycopg.conninfo import make_conninfo

REPO_ROOT: Final[Path] = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE: Final[Path] = REPO_ROOT / ".env"

ROLE_CONTROLLER: Final[str] = "flowbench_controller"
ROLE_SIM: Final[str] = "flowbench_sim"
ROLE_APP: Final[str] = "flowbench_app"
ROLE_VERIFIER: Final[str] = "flowbench_verifier"

ROLE_PASSWORD_ENV: Final[dict[str, str]] = {
    ROLE_CONTROLLER: "FLOWBENCH_CONTROLLER_PASSWORD",
    ROLE_SIM: "FLOWBENCH_SIM_PASSWORD",
    ROLE_APP: "FLOWBENCH_APP_PASSWORD",
    ROLE_VERIFIER: "FLOWBENCH_VERIFIER_PASSWORD",
}

_dotenv_loaded: bool = False


class DatabaseEnvError(RuntimeError):
    """Raised when required database configuration is missing or invalid."""


def load_env_file(path: Path | None = None) -> dict[str, str]:
    """Read a ``KEY=VALUE`` file and return its entries.

    Existing process environment values are never overwritten. The parser is
    intentionally small: comments, blank lines, and matching single/double
    quotes are the only syntax used by this repository's ``.env``.
    """

    env_path = path or DEFAULT_ENV_FILE
    if not env_path.exists():
        return {}

    values: dict[str, str] = {}
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def ensure_env_loaded(path: Path | None = None) -> None:
    """Load ``.env`` once, without overriding variables already exported."""

    global _dotenv_loaded
    if _dotenv_loaded:
        return
    for key, value in load_env_file(path).items():
        os.environ.setdefault(key, value)
    _dotenv_loaded = True


def reset_env_cache() -> None:
    """Forget that ``.env`` was loaded (tests and long-lived processes)."""

    global _dotenv_loaded
    _dotenv_loaded = False


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise DatabaseEnvError(
            f"{name} is not set. Run `make env` to generate local credentials, "
            f"or export it before running migrations."
        )
    return value


def _port() -> int:
    raw = os.environ.get("POSTGRES_PORT", "5433")
    try:
        port = int(raw)
    except ValueError as exc:
        raise DatabaseEnvError(f"POSTGRES_PORT must be an integer, got {raw!r}") from exc
    if not (1 <= port <= 65_535):
        raise DatabaseEnvError(f"POSTGRES_PORT out of range: {port}")
    return port


def _dsn(*, user: str, password: str, dbname: str) -> str:
    return make_conninfo(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=_port(),
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=10,
        application_name="flowbench-migrate",
    )


def admin_dsn(dbname: str | None = None) -> str:
    """DSN for the administrative role used only by migrations/tests."""

    return _dsn(
        user=os.environ.get("POSTGRES_USER", "flowbench"),
        password=_required("POSTGRES_PASSWORD"),
        dbname=dbname or os.environ.get("POSTGRES_DB", "flowbench"),
    )


def role_dsn(role: str, dbname: str | None = None) -> str:
    """DSN for one application role. Never use the admin role in an app."""

    try:
        env_name = ROLE_PASSWORD_ENV[role]
    except KeyError as exc:
        known = ", ".join(sorted(ROLE_PASSWORD_ENV))
        raise DatabaseEnvError(f"unknown role {role!r}; expected one of: {known}") from exc
    return _dsn(
        user=role,
        password=_required(env_name),
        dbname=dbname or os.environ.get("POSTGRES_DB", "flowbench"),
    )


def n8n_dsn(dbname: str | None = None) -> str:
    """DSN for the separately provisioned n8n role. Used only by ops tests."""

    return _dsn(
        user=_required("N8N_DB_USER"),
        password=_required("N8N_DB_PASSWORD"),
        dbname=dbname or _required("N8N_DB_NAME"),
    )


def role_passwords() -> dict[str, str]:
    """Return whichever role passwords are present in the environment."""

    passwords: dict[str, str] = {}
    for role, env_name in ROLE_PASSWORD_ENV.items():
        value = os.environ.get(env_name)
        if value:
            passwords[role] = value
    return passwords
