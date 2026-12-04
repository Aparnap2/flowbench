"""Provisioning and observation helpers for queue fault experiments.

The harness talks to the running Compose stack the same way an operator would:
``docker exec``, the n8n REST/webhook surface, and the databases. It never
imports n8n internals, so an observation cannot depend on a private API that a
patch release may change.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from flowbench.faults.docker import Docker
from flowbench.faults.model import QueueSnapshot, is_terminal
from flowbench.faults.workflows import (
    SINK_CREDENTIAL_ID,
    SINK_CREDENTIAL_NAME,
    ProbeKind,
    definition,
    probe_name,
    probe_path,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
WEBHOOK_PROPAGATION_SECONDS = 20.0
SCHEMA = "probe"
SINK_TABLE = "probe.side_effect_attempt"


@dataclass(frozen=True, slots=True)
class StackConfig:
    """Container names and credentials for the local Compose stack."""

    postgres: str = "flowbench-postgres"
    redis: str = "flowbench-redis"
    main: str = "flowbench-n8n-main"
    worker: str = "flowbench-n8n-worker"
    base_url: str = "http://127.0.0.1:5678"
    database: str = "n8n"
    admin_user: str = "flowbench"
    app_user: str = "n8n"
    app_password: str = "n8n_dev_only"

    @classmethod
    def from_env(cls) -> StackConfig:
        values = _read_dotenv(REPO_ROOT / ".env")
        return cls(
            postgres=_env("POSTGRES_CONTAINER", "flowbench-postgres", values),
            redis=_env("REDIS_CONTAINER", "flowbench-redis", values),
            main=_env("N8N_MAIN_CONTAINER", "flowbench-n8n-main", values),
            worker=_env("N8N_WORKER_CONTAINER", "flowbench-n8n-worker", values),
            base_url=_env("N8N_BASE_URL", "http://127.0.0.1:5678", values),
            database=_env("N8N_DB_NAME", "n8n", values),
            admin_user=_env("POSTGRES_USER", "flowbench", values),
            app_user=_env("N8N_DB_USER", "n8n", values),
            app_password=_env("N8N_DB_PASSWORD", "n8n_dev_only", values),
        )


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """Outcome of one webhook delivery attempt."""

    status_code: int | None
    error: str | None

    @property
    def acknowledged(self) -> bool:
        return self.status_code is not None and 200 <= self.status_code < 300


@dataclass(frozen=True, slots=True)
class ExecutionRow:
    """A row from ``execution_entity`` as far as the benchmark cares."""

    id: int
    status: str
    finished: bool
    started_at: str
    stopped_at: str


def _read_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _env(key: str, default: str, values: dict[str, str]) -> str:
    return os.environ.get(key) or values.get(key) or default


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _require_uuid(value: str) -> str:
    uuid.UUID(value)
    return value


class ProbeHarness:
    """Provisions probe workflows and reads observation data."""

    def __init__(self, docker: Docker, stack: StackConfig) -> None:
        self.docker = docker
        self.stack = stack
        self._workflow_ids: dict[ProbeKind, str] = {}
        self._propagated = False
        self._owner_id: str | None = None

    # ------------------------------------------------------------------ setup

    def ensure_schema(self) -> None:
        """Create the side-effect sink, owned by the n8n role.

        The n8n role owns the ``n8n`` database, so it must own the schema too;
        creating it as the admin role would make the Postgres node fail with
        ``permission denied for schema probe`` (observed on 2026-12-03).
        """

        statements = (
            f"CREATE SCHEMA IF NOT EXISTS {SCHEMA};"
            f"CREATE TABLE IF NOT EXISTS {SINK_TABLE} ("
            " id bigserial PRIMARY KEY,"
            " event_id text NOT NULL,"
            " written_at timestamptz NOT NULL DEFAULT now());"
            f"CREATE INDEX IF NOT EXISTS idx_probe_attempt_event ON {SINK_TABLE} (event_id);"
        )
        self.docker.psql(
            self.stack.postgres,
            statements,
            database=self.stack.database,
            user=self.stack.app_user,
        )

    def owner_id(self) -> str:
        if self._owner_id is None:
            owner = self.docker.psql(
                self.stack.postgres,
                'SELECT id FROM "user" LIMIT 1;',
                database=self.stack.database,
                user=self.stack.admin_user,
            )
            if not owner:
                raise RuntimeError("no n8n owner user exists; run the owner setup first")
            self._owner_id = owner
        return self._owner_id

    def ensure_credential(self, owner_id: str) -> None:
        payload = [
            {
                "id": SINK_CREDENTIAL_ID,
                "name": SINK_CREDENTIAL_NAME,
                "type": "postgres",
                "data": {
                    "host": "postgres",
                    "port": 5432,
                    "database": self.stack.database,
                    "user": self.stack.app_user,
                    "password": self.stack.app_password,
                    "ssl": "disable",
                },
            }
        ]
        self._import_into_main(
            payload,
            filename=f"credential-{SINK_CREDENTIAL_ID}.json",
            command=(
                "n8n",
                "import:credentials",
                "--include=id,name,type,data",
                f"--userId={owner_id}",
            ),
        )

    def ensure_workflow(self, kind: ProbeKind, owner_id: str) -> tuple[str, bool]:
        """Return ``(workflow_id, changed)`` for a probe."

        Existing, already-active probes are reused. Reuse is safe because the
        probe name carries ``PROBE_VERSION``: changing a definition requires a
        new version, so an old workflow cannot masquerade as a new one.
        """

        name = probe_name(kind)
        existing = self.docker.psql(
            self.stack.postgres,
            f"SELECT id, active FROM workflow_entity WHERE name = {_sql_str(name)} LIMIT 1;",
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        if existing:
            workflow_id, active = existing.split("|", 1)
            if active == "t":
                return workflow_id, False
            self._publish(workflow_id)
            return workflow_id, True

        self._import_into_main(
            definition(kind),
            filename=f"workflow-{name}.json",
            command=("n8n", "import:workflow", f"--userId={owner_id}"),
        )
        imported = self.docker.psql(
            self.stack.postgres,
            f"SELECT id FROM workflow_entity WHERE name = {_sql_str(name)} LIMIT 1;",
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        if not imported:
            raise RuntimeError(f"workflow {name!r} did not appear after import")
        self._publish(imported)
        return imported, True

    def prepare(self, kinds: Iterable[ProbeKind]) -> dict[ProbeKind, str]:
        """Ensure the schema, credential and probes exist, then wait for routes."""

        self.ensure_schema()
        owner = self.owner_id()
        self.ensure_credential(owner)
        changed = False
        wanted = list(dict.fromkeys(kinds))
        for kind in wanted:
            if kind in self._workflow_ids:
                continue
            workflow_id, was_changed = self.ensure_workflow(kind, owner)
            self._workflow_ids[kind] = workflow_id
            changed = changed or was_changed
        if changed and not self._propagated:
            time.sleep(WEBHOOK_PROPAGATION_SECONDS)
            self._propagated = True
        return {kind: self._workflow_ids[kind] for kind in wanted}

    def _import_into_main(
        self,
        payload: Any,
        *,
        filename: str,
        command: tuple[str, ...],
    ) -> None:
        directory = Path(tempfile.mkdtemp(prefix="fbprobe-"))
        try:
            host_path = directory / filename
            host_path.write_text(json.dumps(payload), encoding="utf-8")
            remote_path = f"/tmp/{filename}"
            self.docker.require("cp", str(host_path), f"{self.stack.main}:{remote_path}")
            output = self.docker.exec(self.stack.main, *command, f"--input={remote_path}")
            if not output.ok:
                raise RuntimeError(
                    f"{' '.join(command)} failed: {output.stderr.strip() or output.stdout.strip()}"
                )
        finally:
            shutil.rmtree(directory, ignore_errors=True)

    def _publish(self, workflow_id: str) -> None:
        output = self.docker.exec(self.stack.main, "n8n", "publish:workflow", f"--id={workflow_id}")
        if not output.ok:
            raise RuntimeError(f"publish:workflow failed: {output.stderr.strip()}")

    # ------------------------------------------------------------------ delivery

    def delivery_url(self, kind: ProbeKind) -> str:
        return f"{self.stack.base_url}/webhook/{probe_path(kind)}"

    def deliver(
        self,
        kind: ProbeKind,
        event_id: str,
        *,
        timeout: float = 15.0,
    ) -> DeliveryResult:
        try:
            response = httpx.post(
                self.delivery_url(kind),
                json={"event_id": _require_uuid(event_id)},
                timeout=timeout,
            )
        except httpx.HTTPError as exc:
            return DeliveryResult(status_code=None, error=type(exc).__name__)
        return DeliveryResult(status_code=response.status_code, error=None)

    # ------------------------------------------------------------------ reads

    def execution(self, execution_id: int) -> ExecutionRow | None:
        output = self.docker.psql(
            self.stack.postgres,
            "SELECT id, status, finished,"
            " COALESCE(\"startedAt\"::text, ''),"
            " COALESCE(\"stoppedAt\"::text, '')"
            f" FROM execution_entity WHERE id = {execution_id};",
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        if not output:
            return None
        identifier, status, finished, started, stopped = output.split("|", 4)
        return ExecutionRow(
            id=int(identifier),
            status=status,
            finished=finished == "t",
            started_at=started,
            stopped_at=stopped,
        )

    def max_execution_id(self, workflow_id: str) -> int:
        output = self.docker.psql(
            self.stack.postgres,
            f"SELECT COALESCE(MAX(id), 0) FROM execution_entity"
            f' WHERE "workflowId" = {_sql_str(workflow_id)};',
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        return int(output or 0)

    def count_executions(self, workflow_id: str, *, after_id: int = 0) -> int:
        output = self.docker.psql(
            self.stack.postgres,
            f"SELECT COUNT(*) FROM execution_entity"
            f' WHERE "workflowId" = {_sql_str(workflow_id)} AND id > {after_id};',
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        return int(output or 0)

    def newest_execution(self, workflow_id: str, *, after_id: int = 0) -> ExecutionRow | None:
        output = self.docker.psql(
            self.stack.postgres,
            f"SELECT MAX(id) FROM execution_entity"
            f' WHERE "workflowId" = {_sql_str(workflow_id)} AND id > {after_id};',
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        if not output:
            return None
        return self.execution(int(output))

    def executions_after(self, workflow_id: str, *, after_id: int = 0) -> list[ExecutionRow]:
        output = self.docker.psql(
            self.stack.postgres,
            f'SELECT id FROM execution_entity WHERE "workflowId" = {_sql_str(workflow_id)}'
            f" AND id > {after_id} ORDER BY id;",
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        rows: list[ExecutionRow] = []
        for line in output.splitlines():
            line = line.strip()
            if not line:
                continue
            row = self.execution(int(line))
            if row is not None:
                rows.append(row)
        return rows

    def side_effect_attempts(self, event_id: str) -> int:
        output = self.docker.psql(
            self.stack.postgres,
            f"SELECT COUNT(*) FROM {SINK_TABLE} WHERE event_id = {_sql_str(_require_uuid(event_id))};",
            database=self.stack.database,
            user=self.stack.admin_user,
        )
        return int(output or 0)

    def queue(self) -> QueueSnapshot:
        def length(key: str) -> int:
            return int(self.docker.redis(self.stack.redis, "LLEN", key) or 0)

        return QueueSnapshot(
            wait=length("bull:jobs:wait"),
            active=length("bull:jobs:active"),
            failed=length("bull:jobs:failed"),
            completed=length("bull:jobs:completed"),
            delayed=length("bull:jobs:delayed"),
        )

    def describe_stack(self) -> dict[str, str]:
        containers = (
            self.stack.postgres,
            self.stack.redis,
            self.stack.main,
            self.stack.worker,
        )
        return {name: self.docker.image(name) for name in containers}

    # ------------------------------------------------------------------ waiting

    def wait_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: float,
        interval: float = 1.0,
    ) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def wait_for_new_execution(
        self, workflow_id: str, *, after_id: int, timeout: float = 30.0
    ) -> ExecutionRow | None:
        found: list[ExecutionRow] = []

        def seen() -> bool:
            row = self.newest_execution(workflow_id, after_id=after_id)
            if row is None:
                return False
            found.append(row)
            return True

        if not self.wait_until(seen, timeout=timeout, interval=0.5):
            return None
        return found[-1]

    def wait_status(
        self, execution_id: int, statuses: frozenset[str], *, timeout: float = 60.0
    ) -> ExecutionRow | None:
        latest: list[ExecutionRow] = []

        def matched() -> bool:
            row = self.execution(execution_id)
            if row is None:
                return False
            latest.append(row)
            return row.status.lower() in statuses

        self.wait_until(matched, timeout=timeout, interval=0.5)
        return latest[-1] if latest else self.execution(execution_id)

    def wait_terminal(self, execution_id: int, *, timeout: float = 120.0) -> ExecutionRow | None:
        return self.wait_status(
            execution_id,
            frozenset({"success", "error", "failed", "crashed", "canceled"}),
            timeout=timeout,
        )

    def wait_healthy(self, container: str, *, timeout: float = 120.0) -> bool:
        return self.wait_until(
            lambda: self.docker.health(container) == "healthy", timeout=timeout, interval=1.0
        )

    def wait_queue_idle(self, *, timeout: float = 60.0) -> bool:
        def idle() -> bool:
            snapshot = self.queue()
            return snapshot.wait == 0 and snapshot.active == 0

        return self.wait_until(idle, timeout=timeout, interval=2.0)

    def reset_between_runs(self, *, per_container_timeout: float = 75.0) -> list[str]:
        """Bring the stack back to a serving state; return anything unusual.

        Every wait is bounded. A container that keeps exiting is recorded as a
        note rather than waited on indefinitely: the observation matters more
        than forcing the stack green.
        """

        notes: list[str] = []
        for container in (
            self.stack.postgres,
            self.stack.redis,
            self.stack.main,
            self.stack.worker,
        ):
            status = self.docker.status(container)
            if status != "running":
                self.docker.start(container)
                notes.append(f"started {container} (was {status})")
            if self.docker.health(container) == "healthy":
                continue
            if not self.wait_healthy(container, timeout=per_container_timeout):
                notes.append(
                    f"{container} not healthy after {per_container_timeout:.0f}s"
                    f" (status={self.docker.status(container)},"
                    f" restarts={self.docker.restart_count(container)})"
                )
        if not self.wait_queue_idle(timeout=60.0):
            snapshot = self.queue()
            notes.append(f"queue not idle: {snapshot.to_dict()}")
        return notes


def terminal_status(row: ExecutionRow | None) -> bool:
    return row is not None and is_terminal(row.status)
