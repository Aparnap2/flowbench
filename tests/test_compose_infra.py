"""Invariants for the benchmark infrastructure compose file.

These are static checks against ``docker-compose.yml``. They do not start
containers; they stop the file from drifting into something unreproducible
(a floating tag, a database exposed on 0.0.0.0, an unbounded service, or an
n8n service that quietly runs in regular mode).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = REPO_ROOT / "docker-compose.yml"


def _compose() -> dict[str, Any]:
    data = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _services() -> dict[str, dict[str, Any]]:
    services = _compose().get("services")
    assert isinstance(services, dict)
    return services


def test_required_services_exist() -> None:
    services = _services()
    assert {"postgres", "redis"} <= set(services)


def test_images_are_pinned_not_floating() -> None:
    for name, service in _services().items():
        image = service["image"]
        assert ":" in image, f"{name}: image has no tag"
        tag = image.rsplit(":", 1)[1]
        assert tag != "latest", f"{name}: floating 'latest' tag"
        assert not tag.startswith("sha256"), f"{name}: use a readable tag, not a bare digest"


def test_datastores_bind_to_loopback_only() -> None:
    for name, service in _services().items():
        for mapping in service.get("ports", []):
            assert str(mapping).startswith("127.0.0.1:"), f"{name}: port exposed off-host"


def test_every_service_has_a_healthcheck() -> None:
    for name, service in _services().items():
        assert "healthcheck" in service, f"{name}: no healthcheck"


def test_every_service_is_resource_bounded() -> None:
    for name, service in _services().items():
        assert service.get("mem_limit"), f"{name}: no memory limit"
        assert service.get("cpus"), f"{name}: no CPU limit"


def test_persistent_services_use_named_volumes() -> None:
    services = _services()
    volumes = _compose().get("volumes") or {}
    for name in ("postgres", "redis"):
        mounts = services[name].get("volumes", [])
        assert any(":" in mount for mount in mounts), f"{name}: no volume mount"
        assert volumes, "no top-level named volumes declared"


def test_redis_persistence_is_explicit() -> None:
    command = " ".join(str(part) for part in _services()["redis"]["command"])
    assert "--appendonly yes" in command
    assert "--appendfsync everysec" in command
    assert "--save " in f"{command} "


def test_postgres_init_script_is_read_only() -> None:
    mounts = _services()["postgres"]["volumes"]
    init = [mount for mount in mounts if "docker-entrypoint-initdb.d" in str(mount)]
    assert init, "postgres init scripts are not mounted"
    assert all(str(mount).endswith(":ro") for mount in init), "init scripts must be read-only"


def test_postgres_data_volume_is_not_a_bind_mount() -> None:
    mounts = str(_services()["postgres"]["volumes"])
    assert "postgres-data:/var/lib/postgresql/data" in mounts


def test_any_n8n_service_must_run_in_queue_mode_on_postgres() -> None:
    """Guard for task 0.3: an n8n service added later cannot default to SQLite."""
    for name, service in _services().items():
        if not str(service.get("image", "")).startswith("n8nio/n8n"):
            continue
        env = service.get("environment") or {}
        assert str(env.get("EXECUTIONS_MODE")) == "queue", f"{name}: not in queue mode"
        assert str(env.get("DB_TYPE")) == "postgresdb", f"{name}: not on PostgreSQL"
        assert env.get("QUEUE_BULL_REDIS_HOST"), f"{name}: no Redis host"


@pytest.mark.parametrize("service", ["postgres", "redis"])
def test_restart_policy_is_declared(service: str) -> None:
    assert _services()[service].get("restart") in {"unless-stopped", "always", "on-failure"}


def test_application_services_do_not_receive_admin_database_credentials() -> None:
    """Future implementation/simulator containers must use their own roles."""

    for name, service in _services().items():
        if name == "postgres":
            continue
        env = service.get("environment") or {}
        assert "POSTGRES_USER" not in env, f"{name}: receives the admin database user"
        assert "POSTGRES_PASSWORD" not in env, f"{name}: receives the admin database password"
