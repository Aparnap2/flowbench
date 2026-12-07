"""Unit tests for the Python HTTP adapters (task 5.2).

No database and no live service: respx intercepts every request. The tests
pin the retry/timeout contract, the D39 correlation headers, the attempt
window used by the frozen fault rules, and the lost-response/idempotency
sequence that is central to the benchmark's CRM reliability claim.
"""

from __future__ import annotations

import io
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import respx
import structlog
from flowbench.config import RetryConfig, TimeoutConfig, load_profile
from flowbench.logging import configure_logging, correlate, reset_logging
from implementations.python.adapters import (
    AdapterSettings,
    AttemptKind,
    CallStatus,
    CrmAcceptance,
    CrmRejection,
    CrmUpsert,
    Deadline,
    FailureKind,
    HttpCrmAdapter,
    HttpEnrichmentAdapter,
    RetryPolicy,
    deterministic_jitter_ms,
    per_attempt_timeout,
    request_timeout,
    retry_after_seconds,
)
from simulator.crm.service import AcceptedRow, Decision, decide

ENRICH_BASE = "http://enrichment.test"
CRM_BASE = "http://crm.test"
RUN_ID = "run-adapters"
EVENT_ID = "evt-1"
CORRELATION = f"{RUN_ID}:{EVENT_ID}"
DOMAIN = "acme.example"
RECEIVED_AT = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)


class FakeClock:
    """Monotonic clock that only moves when the test says so."""

    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class RecordingSleep:
    """Record backoff delays and advance the fake clock by the same amount."""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.delays: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)
        self.clock.advance(seconds)


@pytest.fixture(autouse=True)
def _clean_logging() -> Iterator[None]:
    structlog.contextvars.clear_contextvars()
    reset_logging()
    yield
    structlog.contextvars.clear_contextvars()
    reset_logging()


def _retry(**overrides: Any) -> RetryConfig:
    values: dict[str, Any] = {
        "max_attempts": 3,
        "base_delay_ms": 200,
        "multiplier": 2.0,
        "jitter_ms": 0,
        "max_delay_ms": 2000,
        "retry_on_status": [429, 500, 502, 503, 504],
        "retry_on_errors": ["timeout", "connection_error"],
        "malformed_max_retries": 1,
        "honor_retry_after": True,
        "max_retry_after_seconds": 5,
    }
    values.update(overrides)
    return RetryConfig(**values)


def _settings(
    *,
    timeouts: TimeoutConfig | None = None,
    retry: RetryConfig | None = None,
) -> AdapterSettings:
    return AdapterSettings(
        timeouts=timeouts or TimeoutConfig(connect_ms=100, read_ms=500, total_ms=5000),
        retry=retry or _retry(),
        enrichment_base_url=ENRICH_BASE,
        crm_base_url=CRM_BASE,
    )


def _deadline(clock: FakeClock, total_seconds: float = 100.0) -> Deadline:
    return Deadline(expires_at=clock.value + total_seconds, clock=clock)


def _enrichment_body(domain: str = DOMAIN) -> dict[str, object]:
    return {
        "domain": domain,
        "industry": "finance",
        "company_size": "mid",
        "confidence": 0.92,
    }


def _crm_upsert() -> CrmUpsert:
    return CrmUpsert(
        business_key="ada@example.com",
        event_id=EVENT_ID,
        received_at=RECEIVED_AT,
        record={"qualification_status": "qualified", "company_size": "mid"},
    )


def _crm_accept_body(status: str = "created") -> dict[str, object]:
    return {
        "status": status,
        "business_key": "ada@example.com",
        "event_id": EVENT_ID,
        "received_at": RECEIVED_AT.isoformat(),
    }


async def _enrich(
    adapter: HttpEnrichmentAdapter,
    *,
    deadline: Deadline,
    attempt_start: int = 1,
) -> Any:
    return await adapter.enrich(
        DOMAIN,
        run_id=RUN_ID,
        event_id=EVENT_ID,
        implementation="python",
        correlation_id=CORRELATION,
        attempt_start=attempt_start,
        deadline=deadline,
    )


async def _crm(
    adapter: HttpCrmAdapter,
    *,
    deadline: Deadline,
    attempt_start: int = 1,
) -> Any:
    return await adapter.upsert(
        _crm_upsert(),
        run_id=RUN_ID,
        implementation="python",
        correlation_id=CORRELATION,
        attempt_start=attempt_start,
        deadline=deadline,
    )


@respx.mock
async def test_enrichment_success_parses_contract_and_propagates_headers() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        return_value=httpx.Response(200, json=_enrichment_body())
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert result.attempt_count == 1
    assert result.value is not None
    assert result.value.domain == DOMAIN
    assert result.value.company_size == "mid"
    request = route.calls[0].request
    assert request.headers["X-FlowBench-Run-Id"] == RUN_ID
    assert request.headers["X-FlowBench-Event-Id"] == EVENT_ID
    assert request.headers["X-FlowBench-Implementation"] == "python"
    assert request.headers["X-FlowBench-Correlation-Id"] == CORRELATION
    assert request.headers["X-FlowBench-Attempt"] == "1"
    assert sleep.delays == []


@respx.mock
async def test_enrichment_retries_transient_status_with_incrementing_attempts() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert [call.request.headers["X-FlowBench-Attempt"] for call in route.calls] == ["1", "2"]
    assert result.attempts[0].kind is AttemptKind.TRANSIENT
    assert result.attempts[0].failure_kind is FailureKind.HTTP_STATUS
    assert result.attempts[1].kind is AttemptKind.SUCCESS
    assert sleep.delays == [0.2]


@respx.mock
async def test_enrichment_permanent_404_stops_without_retry() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(return_value=httpx.Response(404))
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.PERMANENT_FAILURE
    assert result.failure is not None
    assert result.failure.kind is FailureKind.INVALID_REQUEST
    assert len(route.calls) == 1
    assert sleep.delays == []


@respx.mock
async def test_enrichment_unauthorized_stops_immediately() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(return_value=httpx.Response(403))
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.PERMANENT_FAILURE
    assert result.failure is not None
    assert result.failure.kind is FailureKind.UNAUTHORIZED
    assert len(route.calls) == 1
    assert sleep.delays == []


@respx.mock
async def test_enrichment_retries_timeout_and_connection_error() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.ReadTimeout("read timed out"),
            httpx.ConnectError("connection refused"),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert len(route.calls) == 3
    assert result.attempts[0].failure_kind is FailureKind.TIMEOUT
    assert result.attempts[1].failure_kind is FailureKind.CONNECTION_ERROR
    assert result.attempts[2].kind is AttemptKind.SUCCESS


@respx.mock
async def test_enrichment_does_not_retry_timeout_when_profile_excludes_it() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.ReadTimeout("read timed out"),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(
            client=client,
            settings=_settings(retry=_retry(retry_on_errors=["connection_error"])),
            sleep=sleep,
        )
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.PERMANENT_FAILURE
    assert result.failure is not None
    assert result.failure.kind is FailureKind.TIMEOUT
    assert len(route.calls) == 1
    assert sleep.delays == []


@respx.mock
async def test_enrichment_does_not_retry_connection_error_when_profile_excludes_it() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.ConnectError("connection refused"),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(
            client=client,
            settings=_settings(retry=_retry(retry_on_errors=["timeout"])),
            sleep=sleep,
        )
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.PERMANENT_FAILURE
    assert result.failure is not None
    assert result.failure.kind is FailureKind.CONNECTION_ERROR
    assert len(route.calls) == 1
    assert sleep.delays == []


@respx.mock
async def test_enrichment_honors_retry_after_and_caps_it() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "30"}),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert sleep.delays == [5.0]  # max_retry_after_seconds caps the server's 30s
    assert result.attempts[0].retry_after_seconds == 30.0
    assert len(route.calls) == 2


@respx.mock
async def test_enrichment_ignores_retry_after_when_disabled() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "30"}),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(
            client=client,
            settings=_settings(retry=_retry(honor_retry_after=False)),
            sleep=sleep,
        )
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert sleep.delays == [0.2]


@respx.mock
async def test_enrichment_bounds_total_attempts() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[httpx.Response(503) for _ in range(5)]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.RETRIES_EXHAUSTED
    assert result.attempt_count == 3
    assert len(route.calls) == 3
    assert sleep.delays == [0.2, 0.4]


@respx.mock
async def test_enrichment_malformed_budget_is_smaller_than_max_attempts() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(200, text="not-json{{{"),
            httpx.Response(200, text="still-not-json"),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.MALFORMED_EXHAUSTED
    assert result.attempt_count == 2
    assert len(route.calls) == 2
    assert result.failure is not None
    assert result.failure.kind is FailureKind.MALFORMED_RESPONSE


@respx.mock
async def test_enrichment_malformed_then_success() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(200, text="not-json{{{"),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    assert result.attempt_count == 2
    assert result.attempts[0].kind is AttemptKind.MALFORMED
    assert result.attempts[1].kind is AttemptKind.SUCCESS


@respx.mock
async def test_enrichment_rejects_domain_mismatch_as_malformed() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(200, json=_enrichment_body(domain="other.example")),
            httpx.Response(200, json=_enrichment_body(domain="other.example")),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.status is CallStatus.MALFORMED_EXHAUSTED
    assert result.failure is not None
    assert result.failure.message.startswith("domain_mismatch")


@respx.mock
async def test_enrichment_attempt_start_offsets_the_fault_window() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=_deadline(clock), attempt_start=4)

    assert result.completed
    assert [call.request.headers["X-FlowBench-Attempt"] for call in route.calls] == ["4", "5"]


@respx.mock
async def test_expired_deadline_makes_no_request() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        return_value=httpx.Response(200, json=_enrichment_body())
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=Deadline(expires_at=0.0, clock=clock))

    assert result.status is CallStatus.DEADLINE_EXCEEDED
    assert result.deadline_exceeded
    assert result.attempt_count == 0
    assert len(route.calls) == 0


@respx.mock
async def test_retry_delay_that_cannot_fit_the_deadline_stops() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[httpx.Response(503), httpx.Response(503), httpx.Response(200)]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _enrich(adapter, deadline=Deadline(expires_at=0.3, clock=clock))

    assert result.status is CallStatus.DEADLINE_EXCEEDED
    assert result.deadline_exceeded
    assert result.attempt_count == 2
    assert len(route.calls) == 2
    assert sleep.delays == [0.2]


@respx.mock
async def test_shared_deadline_is_not_reset_between_adapters() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    shared = Deadline(expires_at=0.3, clock=clock)
    enrich_route = respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    crm_route = respx.post(f"{CRM_BASE}/crm/upsert").mock(return_value=httpx.Response(503))
    async with httpx.AsyncClient() as client:
        settings = _settings()
        enrichment = HttpEnrichmentAdapter(client=client, settings=settings, sleep=sleep)
        crm = HttpCrmAdapter(client=client, settings=settings, sleep=sleep)
        enrich_result = await _enrich(enrichment, deadline=shared)
        crm_result = await _crm(crm, deadline=shared)

    assert enrich_result.completed
    assert len(enrich_route.calls) == 2
    # 0.2s was consumed by the enrichment retry; the CRM backoff cannot fit.
    assert crm_result.status is CallStatus.DEADLINE_EXCEEDED
    assert crm_result.attempt_count == 1
    assert len(crm_route.calls) == 1
    assert sleep.delays == [0.2]


def test_timeout_budget_caps_connect_and_read_by_remaining() -> None:
    timeouts = TimeoutConfig(connect_ms=500, read_ms=2000, total_ms=5000)

    full = request_timeout(timeouts, 10.0)
    assert full.connect == 0.5
    assert full.read == 2.0

    capped = request_timeout(timeouts, 0.25)
    assert capped.connect == 0.25
    assert capped.read == 0.25

    assert per_attempt_timeout(timeouts, 10.0) == 2.0
    assert per_attempt_timeout(timeouts, 0.25) == 0.25


def test_backoff_is_deterministic_and_bounded() -> None:
    policy = RetryPolicy.from_config(_retry(jitter_ms=100))
    delays = [policy.backoff_ms(attempt, seed=CORRELATION) for attempt in range(1, 6)]

    assert all(200.0 <= delay <= 2000.0 for delay in delays)
    assert delays == [policy.backoff_ms(attempt, seed=CORRELATION) for attempt in range(1, 6)]
    assert 0.0 <= deterministic_jitter_ms(CORRELATION, 1, 100) <= 100.0


def test_retry_after_parser_handles_delta_and_http_date() -> None:
    assert retry_after_seconds("2") == 2.0
    assert retry_after_seconds(" 0 ") == 0.0
    assert retry_after_seconds(None) is None
    assert retry_after_seconds("not-a-date") is None

    now = datetime(2015, 10, 21, 7, 27, 58, tzinfo=UTC)
    assert retry_after_seconds("Wed, 21 Oct 2015 07:28:00 GMT", now=now) == 2.0


@respx.mock
async def test_crm_create_success_uses_stateful_api() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(
        return_value=httpx.Response(200, json=_crm_accept_body("created"))
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock))

    assert result.completed
    assert isinstance(result.value, CrmAcceptance)
    assert result.value.status == "created"
    request = route.calls[0].request
    body = json.loads(request.content)
    assert body == {
        "business_key": "ada@example.com",
        "event_id": EVENT_ID,
        "received_at": RECEIVED_AT.isoformat(),
        "record": {"qualification_status": "qualified", "company_size": "mid"},
    }
    assert request.headers["X-FlowBench-Event-Id"] == EVENT_ID
    assert request.headers["X-FlowBench-Attempt"] == "1"
    assert sleep.delays == []


@respx.mock
async def test_crm_409_is_a_business_rejection_not_a_transport_retry() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(
        return_value=httpx.Response(
            409,
            json={
                "error": "stale_write",
                "business_key": "ada@example.com",
                "accepted_event_id": "evt-2",
                "accepted_received_at": RECEIVED_AT.isoformat(),
            },
        )
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock))

    assert result.completed
    assert isinstance(result.value, CrmRejection)
    assert result.value.status == "stale_write"
    assert len(route.calls) == 1
    assert sleep.delays == []


@respx.mock
async def test_crm_retries_transient_status_with_identical_identity() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_crm_accept_body("duplicate")),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock))

    assert result.completed
    assert isinstance(result.value, CrmAcceptance)
    assert result.value.status == "duplicate"
    assert len(route.calls) == 2
    assert route.calls[0].request.content == route.calls[1].request.content
    assert [call.request.headers["X-FlowBench-Attempt"] for call in route.calls] == ["1", "2"]
    assert sleep.delays == [0.2]


class FakeCrm:
    """A minimal stateful CRM using the frozen decision core.

    It records one business effect per create/update. The first response can
    be "lost" after the write, which is the exact ambiguity a timeout creates.
    """

    def __init__(self) -> None:
        self.accepted: AcceptedRow | None = None
        self.writes = 0
        self.lose_next_response = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        received_at = datetime.fromisoformat(body["received_at"])
        decision = decide(
            self.accepted,
            event_id=body["event_id"],
            received_at=received_at,
            record=body["record"],
        )
        if decision in (Decision.CREATE, Decision.UPDATE):
            self.accepted = AcceptedRow(
                event_id=body["event_id"],
                received_at=received_at,
                record=body["record"],
            )
            self.writes += 1

        if self.lose_next_response:
            self.lose_next_response = False
            raise httpx.ReadTimeout("response lost after write", request=request)

        if decision in (Decision.STALE, Decision.CONFLICT):
            assert self.accepted is not None
            return httpx.Response(
                409,
                json={
                    "error": (
                        "stale_write" if decision is Decision.STALE else "conflicting_duplicate"
                    ),
                    "business_key": body["business_key"],
                    "accepted_event_id": self.accepted.event_id,
                    "accepted_received_at": self.accepted.received_at.isoformat(),
                },
            )

        assert self.accepted is not None
        status = {
            Decision.CREATE: "created",
            Decision.UPDATE: "updated",
            Decision.DUPLICATE: "duplicate",
        }[decision]
        return httpx.Response(
            200,
            json={
                "status": status,
                "business_key": body["business_key"],
                "event_id": self.accepted.event_id,
                "received_at": self.accepted.received_at.isoformat(),
            },
        )


@respx.mock
async def test_crm_lost_response_then_duplicate_has_one_business_effect() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    state = FakeCrm()
    state.lose_next_response = True
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(side_effect=state.handle)
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock))

    assert result.completed
    assert isinstance(result.value, CrmAcceptance)
    assert result.value.status == "duplicate"
    assert result.attempt_count == 2
    assert result.attempts[0].failure_kind is FailureKind.TIMEOUT
    assert state.writes == 1
    assert state.accepted is not None
    assert len(route.calls) == 2
    assert route.calls[0].request.content == route.calls[1].request.content


@respx.mock
async def test_crm_malformed_200_retries_then_succeeds() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(
        side_effect=[
            httpx.Response(200, text="not-json"),
            httpx.Response(200, json=_crm_accept_body("updated")),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock))

    assert result.completed
    assert result.attempt_count == 2
    assert result.attempts[0].failure_kind is FailureKind.MALFORMED_RESPONSE
    assert len(route.calls) == 2


@respx.mock
async def test_crm_attempt_start_offsets_the_fault_window() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    route = respx.post(f"{CRM_BASE}/crm/upsert").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_crm_accept_body("created")),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpCrmAdapter(client=client, settings=_settings(), sleep=sleep)
        result = await _crm(adapter, deadline=_deadline(clock), attempt_start=4)

    assert result.completed
    assert [call.request.headers["X-FlowBench-Attempt"] for call in route.calls] == ["4", "5"]


def test_crm_rejects_naive_received_at_before_any_request() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        CrmUpsert(
            business_key="ada@example.com",
            event_id=EVENT_ID,
            received_at=datetime(2026, 12, 7, 10, 0),
            record={},
        )


def test_adapter_settings_come_from_the_frozen_profile() -> None:
    profile = load_profile("small")
    settings = AdapterSettings.from_profile(
        profile,
        enrichment_base_url="http://enrichment.local/",
        crm_base_url="http://crm.local/",
    )

    assert settings.timeouts is profile.timeouts
    assert settings.retry is profile.retry
    assert settings.timeouts.connect_ms == 500
    assert settings.timeouts.read_ms == 2000
    assert settings.timeouts.total_ms == 5000
    assert settings.retry.max_attempts == 3
    assert settings.retry.malformed_max_retries == 1
    assert settings.enrichment_base_url == "http://enrichment.local"
    assert settings.crm_base_url == "http://crm.local"


@respx.mock
async def test_attempt_logs_carry_the_correlation_context() -> None:
    buffer = io.StringIO()
    configure_logging(component="python-adapters", stream=buffer)
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    respx.get(f"{ENRICH_BASE}/enrich/{DOMAIN}").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json=_enrichment_body()),
        ]
    )
    async with httpx.AsyncClient() as client:
        adapter = HttpEnrichmentAdapter(client=client, settings=_settings(), sleep=sleep)
        with correlate(
            run_id=RUN_ID,
            event_id=EVENT_ID,
            implementation="python",
            correlation_id=CORRELATION,
        ):
            result = await _enrich(adapter, deadline=_deadline(clock))

    assert result.completed
    records = [json.loads(line) for line in buffer.getvalue().splitlines() if line]
    attempts = [record for record in records if record["event"] == "adapter.attempt"]
    assert len(attempts) == 2
    for record in attempts:
        assert record["run_id"] == RUN_ID
        assert record["event_id"] == EVENT_ID
        assert record["correlation_id"] == CORRELATION
        assert record["implementation"] == "python"
        assert record["adapter"] == "enrichment"
    assert [record["attempt"] for record in attempts] == [1, 2]
    assert any(record["event"] == "adapter.result" for record in records)
