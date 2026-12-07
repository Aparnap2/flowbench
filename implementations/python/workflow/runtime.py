"""A dedicated asyncio loop and shared HTTP client for the sync worker surface.

The ingestion worker calls a processor from a bounded thread pool. The
adapters are asynchronous, so one long-lived loop runs in its own thread and
the processor submits coroutines to it. Sharing one client keeps connections
alive across events, which matters for a fair latency comparison with n8n.

The runtime is lazily started by :class:`~implementations.python.workflow.processor.WorkflowProcessor`
so tests can construct a processor without starting a thread, and it is
explicitly stopped by the application lifespan.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Coroutine
from typing import Any, TypeVar

import httpx

__all__ = ["AsyncRuntime", "default_client_factory"]

T = TypeVar("T")

#: Enough concurrent connections for the bounded worker pool plus the
#: controller-facing ingestion server, with keep-alive for reuse.
_MAX_CONNECTIONS = 32
_MAX_KEEPALIVE = 16


def default_client_factory() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        limits=httpx.Limits(
            max_connections=_MAX_CONNECTIONS,
            max_keepalive_connections=_MAX_KEEPALIVE,
        ),
    )


class AsyncRuntime:
    """Run coroutines on a private loop from synchronous threads."""

    def __init__(
        self,
        *,
        client_factory: Callable[[], httpx.AsyncClient] = default_client_factory,
    ) -> None:
        self._client_factory = client_factory
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="flowbench-workflow-loop",
            daemon=True,
        )
        self._ready = threading.Event()
        self._lock = threading.Lock()
        self._client: httpx.AsyncClient | None = None
        self._started = False

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.call_soon(self._ready.set)
        self._loop.run_forever()

    @property
    def started(self) -> bool:
        return self._started

    def start(self) -> None:
        """Start the loop and create the shared client. Idempotent."""

        with self._lock:
            if self._started:
                return
            self._thread.start()
            if not self._ready.wait(timeout=5.0):
                raise RuntimeError("async runtime loop did not start")
            self._client = self.run(self._create_client())
            self._started = True

    async def _create_client(self) -> httpx.AsyncClient:
        """Construct the client on the loop thread that will use it."""

        return self._client_factory()

    def run(self, coro: Coroutine[Any, Any, T]) -> T:
        """Submit one coroutine and block the calling thread for its result."""

        return asyncio.run_coroutine_threadsafe(coro, self._loop).result()

    @property
    def client(self) -> httpx.AsyncClient:
        """The shared client, starting the runtime on first use."""

        if not self._started:
            self.start()
        assert self._client is not None
        return self._client

    def stop(self) -> None:
        """Close the client, stop the loop, and join the thread."""

        with self._lock:
            if not self._started:
                return
            self._started = False
            client = self._client
            self._client = None
        if client is not None:
            self.run(client.aclose())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5.0)
