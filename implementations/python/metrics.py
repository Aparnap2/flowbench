"""Prometheus metrics for the Python implementation (task 5.5).

Metrics exist so a run can be inspected without reading logs: ingest outcomes,
worker lifecycle, adapter attempts, and recovery sweeps are all counted, and
durations are recorded as histograms. Every series that describes *this run's
work* carries a ``run_id`` label so a scrape from a shared process can still be
attributed to the benchmark run that produced it.

The registry is per-instance rather than the global default. That keeps tests
isolated (two registries never collide) and makes it explicit which collector
tree a caller is rendering. :data:`DEFAULT_METRICS` is the process-wide
instance the deployed app uses.
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

__all__ = ["DEFAULT_METRICS", "Metrics"]

#: Client-observed latency buckets, in seconds. Wide enough for a healthy
#: local call (milliseconds) and a timeout (seconds) in the same histogram.
_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

_INGEST_RESULTS = ("accepted", "duplicate", "conflict", "rejected", "persistence_failed")
_COMPLETION_STATUSES = ("success", "failed", "escalated")


class Metrics:
    """One isolated collector tree for the Python implementation."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry if registry is not None else CollectorRegistry()
        registry = self.registry

        self.ingest_requests = Counter(
            "flowbench_ingest_requests_total",
            "Lead deliveries by intake outcome.",
            ["run_id", "result"],
            registry=registry,
        )
        self.worker_claims = Counter(
            "flowbench_worker_claims_total",
            "Receipt claims committed by a worker.",
            ["run_id"],
            registry=registry,
        )
        self.worker_completions = Counter(
            "flowbench_worker_completions_total",
            "Receipts that reached a terminal status.",
            ["run_id", "status"],
            registry=registry,
        )
        self.worker_releases = Counter(
            "flowbench_worker_releases_total",
            "Retryable claims returned to the queue.",
            ["run_id"],
            registry=registry,
        )
        self.worker_fenced = Counter(
            "flowbench_worker_fenced_total",
            "Completion or release rejected because the claim was fenced.",
            ["run_id", "phase"],
            registry=registry,
        )
        self.worker_in_flight = Gauge(
            "flowbench_worker_in_flight",
            "Claims currently being processed.",
            ["run_id"],
            registry=registry,
        )
        self.worker_processing_seconds = Histogram(
            "flowbench_worker_processing_seconds",
            "Handler wall-clock time per processed claim.",
            ["run_id", "status"],
            buckets=_LATENCY_BUCKETS,
            registry=registry,
        )
        self.adapter_attempts = Counter(
            "flowbench_adapter_attempts_total",
            "HTTP attempts made by an adapter, including retries.",
            ["run_id", "adapter", "outcome"],
            registry=registry,
        )
        self.adapter_failures = Counter(
            "flowbench_adapter_failures_total",
            "Adapter calls that ended without a usable value, by failure kind.",
            ["run_id", "adapter", "kind"],
            registry=registry,
        )
        self.adapter_call_seconds = Histogram(
            "flowbench_adapter_call_seconds",
            "Wall-clock time of one adapter call across all its attempts.",
            ["run_id", "adapter", "status"],
            buckets=_LATENCY_BUCKETS,
            registry=registry,
        )
        self.recovery_sweeps = Counter(
            "flowbench_recovery_sweeps_total",
            "Startup recovery sweeps that ran.",
            ["run_id"],
            registry=registry,
        )
        self.recovery_escalated = Counter(
            "flowbench_recovery_escalated_total",
            "Open receipts escalated by the sweep because generations were spent.",
            ["run_id"],
            registry=registry,
        )
        self.recovery_open_receipts = Gauge(
            "flowbench_recovery_open_receipts",
            "Open receipts remaining after the last sweep.",
            ["run_id"],
            registry=registry,
        )

    # -- intake ------------------------------------------------------------
    def ingest_request(self, *, run_id: str, result: str) -> None:
        if result not in _INGEST_RESULTS:
            raise ValueError(f"unknown ingest result: {result!r}")
        self.ingest_requests.labels(run_id=run_id, result=result).inc()

    # -- worker ------------------------------------------------------------
    def worker_claim(self, *, run_id: str) -> None:
        self.worker_claims.labels(run_id=run_id).inc()

    def worker_release(self, *, run_id: str) -> None:
        self.worker_releases.labels(run_id=run_id).inc()

    def worker_fence(self, *, run_id: str, phase: str) -> None:
        self.worker_fenced.labels(run_id=run_id, phase=phase).inc()

    def worker_in_flight_delta(self, *, run_id: str, delta: int) -> None:
        gauge = self.worker_in_flight.labels(run_id=run_id)
        gauge.inc(delta) if delta > 0 else gauge.dec(-delta)

    def worker_completion(self, *, run_id: str, status: str, duration_seconds: float) -> None:
        if status not in _COMPLETION_STATUSES:
            raise ValueError(f"unknown completion status: {status!r}")
        self.worker_completions.labels(run_id=run_id, status=status).inc()
        self.worker_processing_seconds.labels(run_id=run_id, status=status).observe(
            duration_seconds
        )

    # -- adapters ----------------------------------------------------------
    def adapter_call(
        self,
        *,
        run_id: str,
        adapter: str,
        status: str,
        attempts: int,
        duration_seconds: float,
        failure_kind: str | None = None,
    ) -> None:
        """Record one adapter call and its per-attempt evidence.

        The attempts counter increments by the number of HTTP attempts, so it
        reconciles with the attempt telemetry stored for the claim.
        """

        outcome = "success" if status == "success" and failure_kind is None else "failure"
        self.adapter_attempts.labels(run_id=run_id, adapter=adapter, outcome=outcome).inc(attempts)
        self.adapter_call_seconds.labels(run_id=run_id, adapter=adapter, status=status).observe(
            duration_seconds
        )
        if failure_kind is not None:
            self.adapter_failures.labels(run_id=run_id, adapter=adapter, kind=failure_kind).inc()

    # -- recovery ----------------------------------------------------------
    def recovery_sweep(self, *, run_id: str, escalated: int, open_total: int) -> None:
        """Record one sweep. ``run_id`` is ``""`` when the sweep is global."""

        self.recovery_sweeps.labels(run_id=run_id).inc()
        if escalated:
            self.recovery_escalated.labels(run_id=run_id).inc(escalated)
        self.recovery_open_receipts.labels(run_id=run_id).set(open_total)

    # -- rendering ---------------------------------------------------------
    def render(self) -> bytes:
        return generate_latest(self.registry)


DEFAULT_METRICS = Metrics()
