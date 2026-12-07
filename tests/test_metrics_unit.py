"""Unit tests for the Prometheus metric tree (task 5.5).

Each test builds its own :class:`Metrics`, so nothing depends on collection
order or on the process-wide registry. Values are read back from the rendered
exposition text, which is also what a scrape sees.
"""

from __future__ import annotations

import pytest
from implementations.python.metrics import DEFAULT_METRICS, Metrics
from prometheus_client import CollectorRegistry

from tests.helpers.prometheus import samples, value


def _samples(metrics: Metrics) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    return samples(metrics.render())


def _value(metrics: Metrics, name: str, **labels: str) -> float:
    return value(metrics.render(), name, **labels)


def test_registries_are_isolated() -> None:
    first = Metrics()
    second = Metrics()
    first.ingest_request(run_id="run-a", result="accepted")
    assert _value(first, "flowbench_ingest_requests_total", run_id="run-a", result="accepted") == 1
    assert _value(second, "flowbench_ingest_requests_total", run_id="run-a", result="accepted") == 0


def test_ingest_outcomes_are_counted_per_run_and_result() -> None:
    metrics = Metrics(CollectorRegistry())
    for result in ("accepted", "duplicate", "conflict", "rejected"):
        metrics.ingest_request(run_id="run-a", result=result)
    metrics.ingest_request(run_id="run-a", result="accepted")
    metrics.ingest_request(run_id="run-b", result="accepted")

    assert (
        _value(metrics, "flowbench_ingest_requests_total", run_id="run-a", result="accepted") == 2
    )
    assert (
        _value(metrics, "flowbench_ingest_requests_total", run_id="run-a", result="conflict") == 1
    )
    assert (
        _value(metrics, "flowbench_ingest_requests_total", run_id="run-b", result="accepted") == 1
    )
    assert (
        _value(metrics, "flowbench_ingest_requests_total", run_id="run-b", result="rejected") == 0
    )


def test_unknown_ingest_result_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown ingest result"):
        Metrics().ingest_request(run_id="run-a", result="mystery")


def test_unknown_completion_status_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown completion status"):
        Metrics().worker_completion(run_id="run-a", status="queued", duration_seconds=0.1)


def test_worker_lifecycle_metrics() -> None:
    metrics = Metrics()
    metrics.worker_claim(run_id="run-a")
    metrics.worker_claim(run_id="run-a")
    metrics.worker_release(run_id="run-a")
    metrics.worker_fence(run_id="run-a", phase="complete")
    metrics.worker_completion(run_id="run-a", status="success", duration_seconds=0.25)
    metrics.worker_completion(run_id="run-a", status="escalated", duration_seconds=1.5)

    assert _value(metrics, "flowbench_worker_claims_total", run_id="run-a") == 2
    assert _value(metrics, "flowbench_worker_releases_total", run_id="run-a") == 1
    assert _value(metrics, "flowbench_worker_fenced_total", run_id="run-a", phase="complete") == 1
    assert (
        _value(metrics, "flowbench_worker_completions_total", run_id="run-a", status="success") == 1
    )
    assert (
        _value(metrics, "flowbench_worker_completions_total", run_id="run-a", status="escalated")
        == 1
    )
    assert (
        _value(
            metrics,
            "flowbench_worker_processing_seconds_count",
            run_id="run-a",
            status="success",
        )
        == 1
    )


def test_in_flight_gauge_tracks_claims() -> None:
    metrics = Metrics()
    metrics.worker_in_flight_delta(run_id="run-a", delta=1)
    metrics.worker_in_flight_delta(run_id="run-a", delta=1)
    metrics.worker_in_flight_delta(run_id="run-a", delta=-1)

    assert _value(metrics, "flowbench_worker_in_flight", run_id="run-a") == 1


def test_adapter_attempts_and_failures() -> None:
    metrics = Metrics()
    metrics.adapter_call(
        run_id="run-a",
        adapter="enrichment",
        status="retries_exhausted",
        attempts=3,
        duration_seconds=1.25,
        failure_kind="http_status",
    )
    metrics.adapter_call(
        run_id="run-a",
        adapter="crm",
        status="success",
        attempts=1,
        duration_seconds=0.05,
    )

    assert (
        _value(metrics, "flowbench_adapter_attempts_total", run_id="run-a", adapter="enrichment")
        == 3
    )
    assert (
        _value(metrics, "flowbench_adapter_failures_total", run_id="run-a", adapter="enrichment")
        == 1
    )
    assert (
        _value(
            metrics,
            "flowbench_adapter_call_seconds_count",
            run_id="run-a",
            adapter="crm",
            status="success",
        )
        == 1
    )
    assert _value(metrics, "flowbench_adapter_attempts_total", run_id="run-a", adapter="crm") == 1
    assert _value(metrics, "flowbench_adapter_failures_total", run_id="run-a", adapter="crm") == 0


def test_recovery_sweep_metrics() -> None:
    metrics = Metrics()
    metrics.recovery_sweep(run_id="", escalated=2, open_total=5)
    metrics.recovery_sweep(run_id="", escalated=0, open_total=3)

    assert _value(metrics, "flowbench_recovery_sweeps_total", run_id="") == 2
    assert _value(metrics, "flowbench_recovery_escalated_total", run_id="") == 2
    assert _value(metrics, "flowbench_recovery_open_receipts", run_id="") == 3


def test_render_contains_every_metric_family() -> None:
    rendered = Metrics().render().decode()
    for family in (
        "flowbench_ingest_requests_total",
        "flowbench_worker_claims_total",
        "flowbench_worker_completions_total",
        "flowbench_worker_in_flight",
        "flowbench_worker_processing_seconds",
        "flowbench_adapter_attempts_total",
        "flowbench_adapter_failures_total",
        "flowbench_adapter_call_seconds",
        "flowbench_recovery_sweeps_total",
        "flowbench_recovery_escalated_total",
        "flowbench_recovery_open_receipts",
    ):
        assert f"# HELP {family}" in rendered


def test_default_metrics_is_usable() -> None:
    assert DEFAULT_METRICS.render().startswith(b"# HELP")
