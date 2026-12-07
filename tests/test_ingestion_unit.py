"""Unit tests for intake semantics and bounded worker dispatch (task 5.1).

No database and no network: a fake receipt store exercises the HTTP contract,
and a real worker thread exercises capacity-before-claim and retry release.
"""

from __future__ import annotations

import io
import json
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient
from flowbench.logging import current
from implementations.python.ingestion import (
    AcceptOutcome,
    AcceptResult,
    ClaimedReceipt,
    IngestionService,
    IngestionSettings,
    InvalidEventError,
    ProcessResult,
    ReceiptStoreError,
    ReceiptWorker,
    RecoverySweep,
    create_app,
)

RUN_ID = "run-unit"
EVENT_ID = "evt-1"


def _event(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": EVENT_ID,
        "contract_version": "lead-crm/v1",
        "email": "Ada@Example.com",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "company_name": "Analytical Engines",
        "company_domain": "www.analytical.example",
        "country": "GB",
        "job_title": "CTO",
        "source": "website",
        "received_at": "2026-12-07T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def _claim(attempt: int = 1, event_id: str = EVENT_ID) -> ClaimedReceipt:
    now = datetime.now(UTC)
    return ClaimedReceipt(
        run_id=RUN_ID,
        event_id=event_id,
        implementation="python",
        correlation_id=f"{RUN_ID}:{event_id}",
        attempt=attempt,
        worker_id="fake-worker",
        claimed_at=now,
        lease_expires_at=now,
        payload=_event(event_id=event_id),
    )


class FakeStore:
    """In-memory receipt store with the same observable contract."""

    def __init__(self) -> None:
        self.receipts: dict[tuple[str, str], dict[str, str]] = {}
        self.accept_error: Exception | None = None
        self.claimable: list[ClaimedReceipt] = []
        self.claim_calls = 0
        self.completed: list[tuple[ClaimedReceipt, str]] = []
        self.released: list[ClaimedReceipt] = []
        self._lock = threading.Lock()

    def accept(
        self,
        *,
        run_id: str,
        event_id: str,
        implementation: str,
        payload_hash: str,
        payload_json: str,
        correlation_id: str,
    ) -> AcceptResult:
        if self.accept_error is not None:
            raise self.accept_error
        with self._lock:
            key = (run_id, event_id)
            existing = self.receipts.get(key)
            if existing is None:
                record = {
                    "receipt_id": f"receipt-{len(self.receipts) + 1}",
                    "payload_hash": payload_hash,
                    "correlation_id": correlation_id,
                }
                self.receipts[key] = record
                return AcceptResult(
                    outcome="accepted",
                    receipt_id=record["receipt_id"],
                    run_id=run_id,
                    event_id=event_id,
                    correlation_id=correlation_id,
                    payload_hash=payload_hash,
                )
            outcome: AcceptOutcome = (
                "duplicate" if existing["payload_hash"] == payload_hash else "conflict"
            )
            return AcceptResult(
                outcome=outcome,
                receipt_id=existing["receipt_id"],
                run_id=run_id,
                event_id=event_id,
                correlation_id=existing["correlation_id"],
                payload_hash=payload_hash,
            )

    def claim(self, *, worker_id: str, lease_seconds: float) -> ClaimedReceipt | None:
        with self._lock:
            self.claim_calls += 1
            if not self.claimable:
                return None
            claim = self.claimable.pop(0)
        return ClaimedReceipt(
            run_id=claim.run_id,
            event_id=claim.event_id,
            implementation=claim.implementation,
            correlation_id=claim.correlation_id,
            attempt=claim.attempt,
            worker_id=worker_id,
            claimed_at=claim.claimed_at,
            lease_expires_at=claim.lease_expires_at,
            payload=claim.payload,
        )

    def complete(self, claim: ClaimedReceipt, terminal_status: str) -> bool:
        with self._lock:
            self.completed.append((claim, terminal_status))
        return True

    def release(self, claim: ClaimedReceipt) -> bool:
        with self._lock:
            self.released.append(claim)
            self.claimable.append(
                ClaimedReceipt(
                    run_id=claim.run_id,
                    event_id=claim.event_id,
                    implementation=claim.implementation,
                    correlation_id=claim.correlation_id,
                    attempt=claim.attempt + 1,
                    worker_id=claim.worker_id,
                    claimed_at=claim.claimed_at,
                    lease_expires_at=claim.lease_expires_at,
                    payload=claim.payload,
                )
            )
        return True

    def sweep_recovery(self, *, max_attempts: int) -> RecoverySweep:
        return RecoverySweep()

    def open_receipt_count(self, run_id: str | None = None) -> int:
        return len(self.claimable)

    def check(self) -> None:
        return None


def _settings(**overrides: Any) -> IngestionSettings:
    values: dict[str, Any] = {
        "worker_count": 2,
        "lease_seconds": 5.0,
        "poll_interval_seconds": 0.02,
        "max_attempts": 2,
    }
    values.update(overrides)
    return IngestionSettings(**values)


def _headers(**overrides: str) -> dict[str, str]:
    headers = {
        "X-FlowBench-Run-Id": RUN_ID,
        "X-FlowBench-Implementation": "python",
    }
    headers.update(overrides)
    return headers


def test_service_accept_duplicate_and_conflict() -> None:
    store = FakeStore()
    service = IngestionService(store, _settings())

    first = service.accept(_event(), run_id=RUN_ID)
    assert first.outcome == "accepted"
    assert first.receipt_id == "receipt-1"

    duplicate = service.accept(_event(), run_id=RUN_ID)
    assert duplicate.outcome == "duplicate"
    assert duplicate.receipt_id == first.receipt_id

    conflict = service.accept(_event(email="grace@example.com"), run_id=RUN_ID)
    assert conflict.outcome == "conflict"
    assert conflict.receipt_id == first.receipt_id


def test_service_rejects_invalid_payload_with_contract_code() -> None:
    store = FakeStore()
    service = IngestionService(store, _settings())

    with pytest.raises(InvalidEventError) as caught:
        service.accept(_event(email="not-an-email"), run_id=RUN_ID)

    assert caught.value.errors
    assert caught.value.errors[0].code == "invalid_email"
    assert store.receipts == {}


def test_http_new_duplicate_conflict_and_invalid() -> None:
    store = FakeStore()
    app = create_app(store=store, settings=_settings())
    with TestClient(app) as client:
        created = client.post("/webhook/lead", json=_event(), headers=_headers())
        assert created.status_code == 202
        body = created.json()
        assert body["status"] == "accepted"
        assert body["receipt_id"] == "receipt-1"
        assert created.headers["X-FlowBench-Correlation-Id"] == f"{RUN_ID}:{EVENT_ID}"

        duplicate = client.post("/webhook/lead", json=_event(), headers=_headers())
        assert duplicate.status_code == 202
        assert duplicate.json()["receipt_id"] == body["receipt_id"]

        conflict = client.post(
            "/webhook/lead",
            json=_event(email="grace@example.com"),
            headers=_headers(),
        )
        assert conflict.status_code == 409
        assert conflict.json()["reason"] == "conflicting_duplicate"

        invalid = client.post(
            "/webhook/lead",
            json=_event(email="not-an-email"),
            headers=_headers(),
        )
        assert invalid.status_code == 422
        assert invalid.json()["reason"] == "invalid_email"
        assert invalid.json()["errors"][0]["code"] == "invalid_email"


def test_http_missing_run_id_is_rejected() -> None:
    app = create_app(store=FakeStore(), settings=_settings())
    with TestClient(app) as client:
        response = client.post("/webhook/lead", json=_event())
    assert response.status_code == 400
    assert response.json()["reason"] == "missing_run_id"


def test_http_persistence_failure_returns_503() -> None:
    store = FakeStore()
    store.accept_error = ReceiptStoreError("database down")
    app = create_app(store=store, settings=_settings())
    with TestClient(app) as client:
        response = client.post("/webhook/lead", json=_event(), headers=_headers())
    assert response.status_code == 503
    assert response.json()["reason"] == "receipt_persistence_failed"


def test_accepted_log_carries_correlation_fields() -> None:
    stream = io.StringIO()
    app = create_app(store=FakeStore(), settings=_settings(), log_stream=stream)
    with TestClient(app) as client:
        response = client.post("/webhook/lead", json=_event(), headers=_headers())
    assert response.status_code == 202

    records = [json.loads(line) for line in stream.getvalue().splitlines() if line.startswith("{")]
    accepted = [record for record in records if record.get("event") == "ingest.accepted"]
    assert accepted
    record = accepted[0]
    assert record["run_id"] == RUN_ID
    assert record["event_id"] == EVENT_ID
    assert record["correlation_id"] == f"{RUN_ID}:{EVENT_ID}"
    assert record["component"] == "python-ingestion"


def _drain_until(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition was not met before timeout")


def test_worker_acquires_capacity_before_claiming() -> None:
    store = FakeStore()
    store.claimable = [_claim(event_id=f"evt-{index}") for index in range(5)]
    started = threading.Semaphore(0)
    release = threading.Event()
    current = 0
    maximum = 0
    lock = threading.Lock()

    def handler(_claim: ClaimedReceipt) -> ProcessResult:
        nonlocal current, maximum
        with lock:
            current += 1
            maximum = max(maximum, current)
        started.release()
        release.wait(timeout=3)
        with lock:
            current -= 1
        return ProcessResult.SUCCESS

    worker = ReceiptWorker(store, handler, _settings(worker_count=2))
    worker.start()
    try:
        assert started.acquire(timeout=2)
        assert started.acquire(timeout=2)
        time.sleep(0.2)
        assert store.claim_calls == 2
        assert len(store.completed) == 0
        release.set()
        _drain_until(lambda: len(store.completed) == 5)
    finally:
        release.set()
        worker.stop()

    assert maximum <= 2
    assert store.claim_calls >= 5


def test_worker_releases_retry_then_escalates_exhausted_attempts() -> None:
    store = FakeStore()
    store.claimable = [_claim(attempt=1)]
    outcomes: list[int] = []

    def handler(claim: ClaimedReceipt) -> ProcessResult:
        outcomes.append(claim.attempt)
        return ProcessResult.RETRY

    worker = ReceiptWorker(store, handler, _settings(max_attempts=2))
    worker.start()
    try:
        _drain_until(lambda: len(store.completed) == 1)
    finally:
        worker.stop()

    assert outcomes == [1, 2]
    assert store.released
    # Persistent transport failure is an operational escalation, never a
    # verified outcome and never a business rejection.
    assert store.completed[0][1] == "escalated"


def test_worker_business_failure_stays_failed() -> None:
    store = FakeStore()
    store.claimable = [_claim()]

    def handler(_claim: ClaimedReceipt) -> ProcessResult:
        return ProcessResult.FAILED

    worker = ReceiptWorker(store, handler, _settings(max_attempts=3))
    worker.start()
    try:
        _drain_until(lambda: len(store.completed) == 1)
    finally:
        worker.stop()

    assert store.completed[0][1] == "failed"
    assert store.released == []


def test_worker_binds_receipt_correlation_for_the_handler() -> None:
    store = FakeStore()
    store.claimable = [_claim()]
    seen: list[str | None] = []

    def handler(_claim: ClaimedReceipt) -> ProcessResult:
        seen.append(current().get("correlation_id"))
        return ProcessResult.SUCCESS

    worker = ReceiptWorker(store, handler, _settings(worker_count=1))
    worker.start()
    try:
        _drain_until(lambda: len(store.completed) == 1)
    finally:
        worker.stop()

    assert seen == [f"{RUN_ID}:{EVENT_ID}"]


def test_worker_stops_without_claiming_forever() -> None:
    store = FakeStore()
    worker = ReceiptWorker(store, lambda _claim: ProcessResult.SUCCESS, _settings())
    worker.start()
    assert worker.running
    worker.stop()
    assert not worker.running
