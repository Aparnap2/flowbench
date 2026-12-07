"""Shared harness for exercising the Python pipeline against real services.

The workflow tests and the metrics tests both need the same three things: a
real stateful CRM app, an enrichment double that follows the frozen Mockoon
contract, and a processor wired to an async runtime. Duplicating that wiring
would let the two suites drift, so it lives here.

Nothing here is production code. The enrichment double exists because Mockoon
is a container and the suite must run in CI with only PostgreSQL available;
the *contract* it serves is the frozen one, and the integration suite against
the real Mockoon lives in task 5.7.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from flowbench.config import load_profile
from implementations.python.adapters import AdapterSettings
from implementations.python.ingestion import ClaimedReceipt
from implementations.python.metrics import Metrics
from implementations.python.workflow import (
    AsyncRuntime,
    PostgresExecutionRecordStore,
    WorkflowProcessor,
)
from psycopg_pool import ConnectionPool
from simulator.crm import create_app as create_crm_app

__all__ = [
    "CATALOGUE",
    "CRM_HOST",
    "ENRICH_HOST",
    "EVENT_ID",
    "RUN_ID",
    "Harness",
    "RoutingTransport",
    "Scratch",
    "claim",
    "enrichment_app",
    "event",
    "pipeline",
]

RUN_ID = "run-workflow"
EVENT_ID = "evt-501"
ENRICH_HOST = "enrich.test"
CRM_HOST = "crm.test"

CATALOGUE: dict[str, dict[str, object]] = {
    "acme.example": {
        "domain": "acme.example",
        "industry": "finance",
        "company_size": "mid",
        "confidence": 0.92,
    },
    "competitor.example": {
        "domain": "competitor.example",
        "industry": "competitor",
        "company_size": "mid",
        "confidence": 0.9,
    },
    "enterprise.example": {
        "domain": "enterprise.example",
        "industry": "software",
        "company_size": "enterprise",
        "confidence": 0.9,
    },
}


@dataclass(frozen=True)
class Scratch:
    """One migrated scratch database, seen from each role it needs."""

    name: str
    admin_dsn: str
    app_dsn: str
    sim_dsn: str


@dataclass
class Harness:
    processor: WorkflowProcessor
    pool: ConnectionPool
    runtime: AsyncRuntime
    enrichment_calls: list[tuple[str, int, str | None]]
    scratch: Scratch
    metrics: Metrics


class RoutingTransport(httpx.AsyncBaseTransport):
    """Dispatch requests by host to in-process ASGI transports."""

    def __init__(self, routes: Mapping[str, httpx.AsyncBaseTransport]) -> None:
        self._routes = dict(routes)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        transport = self._routes.get(request.url.host)
        if transport is None:
            raise httpx.ConnectError(f"no route configured for {request.url.host}", request=request)
        return await transport.handle_async_request(request)


def event(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "event_id": EVENT_ID,
        "contract_version": "lead-crm/v1",
        "email": "Ada@Example.com",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "company_name": "Analytical Engines",
        "company_domain": "www.acme.example",
        "country": "GB",
        "job_title": "CTO",
        "source": "website",
        "received_at": "2026-12-07T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def claim(
    payload: Mapping[str, object], *, attempt: int = 1, run_id: str = RUN_ID
) -> ClaimedReceipt:
    event_id = str(payload.get("event_id", EVENT_ID))
    return ClaimedReceipt(
        run_id=run_id,
        event_id=event_id,
        implementation="python",
        correlation_id=f"{run_id}:{event_id}",
        attempt=attempt,
        worker_id="worker-test",
        claimed_at=datetime(2026, 12, 7, 10, 0, tzinfo=UTC),
        lease_expires_at=datetime(2026, 12, 7, 10, 0, 30, tzinfo=UTC),
        payload=payload,
    )


def enrichment_app(
    catalogue: Mapping[str, Mapping[str, object]],
    failures: Mapping[int, int] | None = None,
) -> tuple[FastAPI, list[tuple[str, int, str | None]]]:
    """Frozen-contract enrichment double. ``failures`` maps attempt → status."""

    calls: list[tuple[str, int, str | None]] = []
    app = FastAPI(title="enrichment-double")

    @app.get("/enrich/{domain}")
    def enrich(domain: str, request: Request) -> JSONResponse:
        attempt = int(request.headers.get("X-FlowBench-Attempt", "1"))
        calls.append(
            (
                domain,
                attempt,
                request.headers.get("X-FlowBench-Correlation-Id"),
            )
        )
        status = (failures or {}).get(attempt)
        if status is not None:
            return JSONResponse(status_code=status, content={"error": "injected_fault"})
        body = catalogue.get(domain)
        if body is None:
            return JSONResponse(status_code=404, content={"error": "unknown_domain"})
        return JSONResponse(content=dict(body))

    return app, calls


@contextmanager
def pipeline(
    scratch: Scratch,
    *,
    catalogue: Mapping[str, Mapping[str, object]] = CATALOGUE,
    failures: Mapping[int, int] | None = None,
    crm_reachable: bool = True,
    metrics: Metrics | None = None,
) -> Iterator[Harness]:
    settings = AdapterSettings.from_profile(
        load_profile("small"),
        enrichment_base_url=f"http://{ENRICH_HOST}",
        crm_base_url=f"http://{CRM_HOST}",
    )
    enrich_app, calls = enrichment_app(catalogue, failures)
    routes: dict[str, httpx.AsyncBaseTransport] = {
        ENRICH_HOST: httpx.ASGITransport(app=enrich_app),
    }
    crm_app = create_crm_app(scratch.sim_dsn)
    if crm_reachable:
        routes[CRM_HOST] = httpx.ASGITransport(app=crm_app)

    resolved_metrics = metrics if metrics is not None else Metrics()
    pool = ConnectionPool(scratch.app_dsn, min_size=1, max_size=6, open=True)
    runtime = AsyncRuntime(
        client_factory=lambda: httpx.AsyncClient(transport=RoutingTransport(routes))
    )
    processor = WorkflowProcessor(
        settings=settings,
        records=PostgresExecutionRecordStore(pool),
        runtime=runtime,
        metrics=resolved_metrics,
    )
    # TestClient runs the CRM lifespan (opens the simulator connection pool);
    # requests from the pipeline still travel over the ASGI transport.
    with TestClient(crm_app):
        try:
            yield Harness(
                processor=processor,
                pool=pool,
                runtime=runtime,
                enrichment_calls=calls,
                scratch=scratch,
                metrics=resolved_metrics,
            )
        finally:
            processor.stop()
            pool.close()
