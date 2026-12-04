"""Thin, testable wrapper around the Docker CLI.

Every call is bounded by a timeout: a hung ``docker`` invocation must fail the
experiment rather than freeze it. Command failures raise :class:`DockerError`
with the command and stderr, because a silent failure would turn into a false
observation.
"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass


class DockerError(RuntimeError):
    """A Docker command failed, timed out, or produced no usable output."""

    def __init__(self, args: tuple[str, ...], returncode: int, stderr: str) -> None:
        super().__init__(f"docker {' '.join(args)} failed ({returncode}): {stderr.strip()}")
        self.args_used = args
        self.returncode = returncode
        self.stderr = stderr


@dataclass(frozen=True, slots=True)
class CommandResult:
    args: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


class Docker:
    """A minimal Docker client.

    ``run`` never raises on a non-zero exit; callers decide whether a failure is
    expected (``redis-cli exists`` returns 0/1). ``require`` raises.
    """

    def __init__(self, *, binary: str = "docker", timeout: float = 90.0) -> None:
        self._binary = binary
        self._timeout = timeout

    def run(self, *args: str, timeout: float | None = None) -> CommandResult:
        try:
            completed = subprocess.run(
                [self._binary, *args],
                capture_output=True,
                text=True,
                timeout=self._timeout if timeout is None else timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise DockerError(args, -1, f"timed out after {exc.timeout}s") from exc
        return CommandResult(
            args=args,
            returncode=completed.returncode,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def require(self, *args: str, timeout: float | None = None) -> str:
        result = self.run(*args, timeout=timeout)
        if not result.ok:
            raise DockerError(args, result.returncode, result.stderr)
        return result.stdout

    def exec(self, container: str, *args: str, timeout: float | None = None) -> CommandResult:
        return self.run("exec", container, *args, timeout=timeout)

    def exec_require(self, container: str, *args: str, timeout: float | None = None) -> str:
        result = self.exec(container, *args, timeout=timeout)
        if not result.ok:
            raise DockerError(("exec", container, *args), result.returncode, result.stderr)
        return result.stdout

    def psql(
        self,
        container: str,
        sql: str,
        *,
        database: str,
        user: str,
        tuples_only: bool = True,
    ) -> str:
        args = ["psql", "-U", user, "-d", database, "-v", "ON_ERROR_STOP=1"]
        if tuples_only:
            args.append("-tA")
        args.extend(["-c", sql])
        return self.exec_require(container, *args).strip()

    def redis(self, container: str, *args: str) -> str:
        return self.exec_require(container, "redis-cli", *args).strip()

    def kill(self, container: str) -> None:
        self.require("kill", container)

    def stop(self, container: str) -> None:
        self.require("stop", container)

    def start(self, container: str) -> None:
        self.require("start", container)

    def restart(self, container: str) -> None:
        self.require("restart", container)

    def status(self, container: str) -> str:
        return self.require("inspect", "-f", "{{.State.Status}}", container).strip()

    def health(self, container: str) -> str:
        result = self.run("inspect", "-f", "{{.State.Health.Status}}", container)
        if not result.ok:
            return "unknown"
        return result.stdout.strip()

    def is_running(self, container: str) -> bool:
        return self.status(container) == "running"

    def image(self, container: str) -> str:
        return self.require("inspect", "-f", "{{.Config.Image}}", container).strip()

    def restart_count(self, container: str) -> int:
        output = self.require("inspect", "-f", "{{.RestartCount}}", container).strip()
        return int(output or 0)
