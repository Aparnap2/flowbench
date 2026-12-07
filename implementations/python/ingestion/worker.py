"""Bounded, recoverable worker dispatch for durable receipts.

Capacity is acquired **before** a receipt is claimed. That keeps the number of
receipts marked ``claimed`` bounded by ``worker_count`` and avoids a growing
in-memory queue of authoritative work. The signal queue carries wake-up hints
only; if it fills, polling still finds the work.
"""

from __future__ import annotations

import contextlib
import os
import queue
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from flowbench.logging import correlate, get_logger
from structlog.typing import FilteringBoundLogger

from implementations.python.ingestion.models import (
    ClaimedReceipt,
    IngestionSettings,
    Processor,
    ProcessResult,
    ReceiptStore,
    ReceiptStoreError,
    TerminalStatus,
)
from implementations.python.metrics import DEFAULT_METRICS, Metrics


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-ingestion")


_TERMINAL: dict[ProcessResult, TerminalStatus] = {
    ProcessResult.SUCCESS: "success",
    ProcessResult.FAILED: "failed",
    ProcessResult.ESCALATED: "escalated",
}


class ReceiptWorker:
    """Claim open receipts and run an injected processor under a lease."""

    def __init__(
        self,
        store: ReceiptStore,
        processor: Processor,
        settings: IngestionSettings,
        metrics: Metrics | None = None,
    ) -> None:
        self._store = store
        self._processor = processor
        self._settings = settings
        self._metrics = metrics if metrics is not None else DEFAULT_METRICS
        self._worker_id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._capacity = threading.BoundedSemaphore(settings.worker_count)
        self._signals: queue.Queue[None] = queue.Queue(maxsize=settings.signal_queue_size)
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._dispatcher: threading.Thread | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._running = False

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def running(self) -> bool:
        return self._running

    def start(self) -> None:
        """Start the dispatcher and the bounded executor."""

        with self._lock:
            if self._running:
                return
            self._stop.clear()
            self._executor = ThreadPoolExecutor(
                max_workers=self._settings.worker_count,
                thread_name_prefix="flowbench-ingest",
            )
            self._dispatcher = threading.Thread(
                target=self._dispatch_loop,
                name="flowbench-ingest-dispatcher",
                daemon=True,
            )
            self._running = True
            self._dispatcher.start()
        _log().info(
            "worker.started",
            worker_id=self._worker_id,
            worker_count=self._settings.worker_count,
            lease_seconds=self._settings.lease_seconds,
        )

    def stop(self) -> None:
        """Stop claiming, wait for in-flight handlers, and shut down."""

        with self._lock:
            if not self._running:
                return
            self._running = False
            self._stop.set()
            dispatcher = self._dispatcher
            executor = self._executor
            self._dispatcher = None
            self._executor = None
        self.notify()
        if dispatcher is not None:
            dispatcher.join(timeout=max(5.0, self._settings.poll_interval_seconds * 4))
        if executor is not None:
            executor.shutdown(wait=True)
        _log().info("worker.stopped", worker_id=self._worker_id)

    def notify(self) -> None:
        """Wake the dispatcher. Dropping a hint is safe; polling recovers."""

        with contextlib.suppress(queue.Full):
            self._signals.put_nowait(None)

    def _wait_for_signal(self) -> None:
        with contextlib.suppress(queue.Empty):
            self._signals.get(timeout=self._settings.poll_interval_seconds)

    def _dispatch_loop(self) -> None:
        while not self._stop.is_set():
            if not self._capacity.acquire(timeout=self._settings.poll_interval_seconds):
                continue
            if self._stop.is_set():
                self._capacity.release()
                break
            claim: ClaimedReceipt | None = None
            try:
                claim = self._store.claim(
                    worker_id=self._worker_id,
                    lease_seconds=self._settings.lease_seconds,
                )
            except ReceiptStoreError:
                _log().exception("worker.claim_failed")
            except Exception:
                _log().exception("worker.claim_failed_unexpected")
            if claim is None:
                self._capacity.release()
                self._wait_for_signal()
                continue
            self._metrics.worker_claim(run_id=claim.run_id)
            _log().info(
                "worker.claimed",
                attempt=claim.attempt,
                lease_expires_at=claim.lease_expires_at.isoformat(),
                worker_id=claim.worker_id,
            )
            executor = self._executor
            if executor is None:
                self._capacity.release()
                self._safe_release(claim)
                continue
            try:
                executor.submit(self._process, claim)
            except RuntimeError:
                self._capacity.release()
                self._safe_release(claim)
                _log().warning("worker.submit_rejected")
                continue
            _log().info("worker.dispatched", attempt=claim.attempt)

    def _process(self, claim: ClaimedReceipt) -> None:
        started = time.monotonic()
        execution_id = f"{claim.run_id}:{claim.event_id}:{claim.attempt}"
        self._metrics.worker_in_flight_delta(run_id=claim.run_id, delta=1)
        try:
            with correlate(
                run_id=claim.run_id,
                event_id=claim.event_id,
                execution_id=execution_id,
                correlation_id=claim.correlation_id,
                implementation=claim.implementation,
                attempt=claim.attempt,
            ):
                try:
                    outcome = self._processor(claim)
                    if outcome is None:
                        outcome = ProcessResult.SUCCESS
                except Exception as exc:
                    _log().exception("worker.handler_failed", error_class=type(exc).__name__)
                    outcome = ProcessResult.RETRY
                try:
                    self._finish(claim, outcome, started)
                except Exception:
                    _log().exception("worker.finish_failed")
        finally:
            self._metrics.worker_in_flight_delta(run_id=claim.run_id, delta=-1)
            self._capacity.release()

    def _finish(self, claim: ClaimedReceipt, outcome: ProcessResult, started: float) -> None:
        duration_ms = round((time.monotonic() - started) * 1000.0, 3)
        if outcome is ProcessResult.RETRY:
            if claim.attempt >= self._settings.max_attempts:
                # Every allowed generation is spent and the work never reached
                # a business outcome. That is an operational escalation, not a
                # verified success and not a business rejection: a human must
                # look at it. `failed` stays reserved for non-retryable
                # business outcomes (invalid payload, conflicting duplicate).
                self._complete(claim, "escalated", duration_ms, reason="retry_exhausted")
                return
            try:
                released = self._store.release(claim)
            except ReceiptStoreError:
                _log().exception("worker.release_failed")
                return
            if released:
                self._metrics.worker_release(run_id=claim.run_id)
                _log().info("worker.released", attempt=claim.attempt, duration_ms=duration_ms)
                self.notify()
            else:
                self._metrics.worker_fence(run_id=claim.run_id, phase="release")
                _log().warning("worker.fenced", attempt=claim.attempt, phase="release")
            return

        terminal = _TERMINAL.get(outcome)
        if terminal is None:
            _log().error("worker.unknown_result", result=str(outcome))
            self._complete(claim, "failed", duration_ms, reason="unknown_result")
            return
        self._complete(claim, terminal, duration_ms, reason=None)

    def _complete(
        self,
        claim: ClaimedReceipt,
        terminal_status: TerminalStatus,
        duration_ms: float,
        *,
        reason: str | None,
    ) -> None:
        try:
            completed = self._store.complete(claim, terminal_status)
        except ReceiptStoreError:
            _log().exception("worker.completion_failed", terminal_status=terminal_status)
            return
        if completed:
            self._metrics.worker_completion(
                run_id=claim.run_id,
                status=terminal_status,
                duration_seconds=duration_ms / 1000.0,
            )
            _log().info(
                "worker.completed",
                terminal_status=terminal_status,
                attempt=claim.attempt,
                duration_ms=duration_ms,
                reason=reason,
            )
            if terminal_status == "failed":
                _log().warning(
                    "worker.failed",
                    attempt=claim.attempt,
                    duration_ms=duration_ms,
                    reason=reason,
                )
            elif terminal_status == "escalated":
                _log().warning(
                    "worker.escalated",
                    attempt=claim.attempt,
                    duration_ms=duration_ms,
                    reason=reason,
                )
        else:
            self._metrics.worker_fence(run_id=claim.run_id, phase="complete")
            _log().warning("worker.fenced", attempt=claim.attempt, phase="complete")

    def _safe_release(self, claim: ClaimedReceipt) -> None:
        try:
            self._store.release(claim)
        except ReceiptStoreError:
            _log().exception("worker.release_failed")
