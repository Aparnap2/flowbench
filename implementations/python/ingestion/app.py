"""FastAPI ingestion surface for the Python implementation (task 5.1).

The route has one job: validate the frozen contract, persist a durable receipt,
and only then return ``202``. Business processing is injected separately and
runs in a bounded worker pool against the durable receipt store.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import TextIO, cast

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from flowbench.db import ROLE_APP, ensure_env_loaded, role_dsn
from flowbench.logging import CORRELATION_HEADER, configure_logging, get_logger
from psycopg_pool import ConnectionPool
from structlog.typing import FilteringBoundLogger

from implementations.python.ingestion.models import (
    REASON_CONFLICTING_DUPLICATE,
    REASON_INVALID_JSON,
    REASON_INVALID_PAYLOAD,
    REASON_MISSING_RUN_ID,
    REASON_RECEIPT_PERSISTENCE_FAILED,
    IngestionSettings,
    InvalidEventError,
    Processor,
    ReceiptStore,
    ReceiptStoreError,
)
from implementations.python.ingestion.service import IngestionService
from implementations.python.ingestion.store import PostgresReceiptStore
from implementations.python.ingestion.worker import ReceiptWorker
from implementations.python.metrics import DEFAULT_METRICS, Metrics


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-ingestion")


def create_app(
    *,
    dsn: str | None = None,
    store: ReceiptStore | None = None,
    processor: Processor | None = None,
    settings: IngestionSettings | None = None,
    log_stream: TextIO | None = None,
    on_startup: Callable[[], None] | None = None,
    on_shutdown: Callable[[], None] | None = None,
    metrics: Metrics | None = None,
) -> FastAPI:
    """Build the ingestion app.

    ``store`` is injectable for unit tests. When it is omitted, a PostgreSQL
    pool is created from ``dsn`` (or ``FLOWBENCH_APP_DSN`` / the app role DSN).
    A worker is started only when a ``processor`` is supplied; without one the
    API accepts durable receipts and leaves them open for a later worker.

    ``on_startup`` runs before the worker starts and ``on_shutdown`` after it
    stops. A composed app (task 5.3) uses them to open its own pool and to
    start/stop the processor's async runtime without this module needing to
    know about either.
    """

    if store is not None and dsn is not None:
        raise ValueError("pass either store or dsn, not both")
    configure_logging(component="python-ingestion", stream=log_stream)
    resolved_metrics = metrics if metrics is not None else DEFAULT_METRICS
    ensure_env_loaded()
    config = settings or IngestionSettings.from_env()

    pool: ConnectionPool | None = None
    resolved_store = store
    if resolved_store is None:
        resolved_dsn = dsn or os.environ.get("FLOWBENCH_APP_DSN") or role_dsn(ROLE_APP)
        pool = ConnectionPool(
            resolved_dsn,
            min_size=1,
            max_size=config.http_pool_size + config.worker_count,
            open=False,
        )
        resolved_store = PostgresReceiptStore(pool)

    worker = (
        ReceiptWorker(resolved_store, processor, config, metrics=resolved_metrics)
        if processor is not None
        else None
    )
    service = IngestionService(
        resolved_store,
        config,
        notify=worker.notify if worker is not None else None,
        metrics=resolved_metrics,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if pool is not None:
            pool.open()
        if on_startup is not None:
            on_startup()
        if worker is not None:
            worker.start()
        try:
            yield
        finally:
            if worker is not None:
                worker.stop()
            if on_shutdown is not None:
                on_shutdown()
            if pool is not None:
                pool.close()

    app = FastAPI(
        title="FlowBench Python Ingestion",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.store = resolved_store
    app.state.service = service
    app.state.worker = worker
    app.state.metrics = resolved_metrics

    @app.get("/metrics")
    def metrics_endpoint() -> Response:
        return Response(
            content=resolved_metrics.render(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.get("/health")
    def health() -> JSONResponse:
        try:
            resolved_store.check()
        except ReceiptStoreError:
            return JSONResponse(
                status_code=503,
                content={"status": "error", "detail": "database_unavailable"},
            )
        return JSONResponse(
            content={
                "status": "ok",
                "service": "python-ingestion",
                "worker": worker is not None and worker.running,
            }
        )

    @app.post("/webhook/lead", status_code=202)
    async def ingest_lead(request: Request) -> JSONResponse:
        run_id = request.headers.get("X-FlowBench-Run-Id", "").strip()
        if not run_id:
            resolved_metrics.ingest_request(run_id="", result="rejected")
            _log().info("ingest.rejected", reason=REASON_MISSING_RUN_ID)
            return JSONResponse(
                status_code=400,
                content={"reason": REASON_MISSING_RUN_ID},
            )
        implementation = (
            request.headers.get("X-FlowBench-Implementation", "").strip() or config.implementation
        )
        try:
            body = await request.body()
            decoded = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            resolved_metrics.ingest_request(run_id=run_id, result="rejected")
            _log().info("ingest.rejected", reason=REASON_INVALID_JSON)
            return JSONResponse(
                status_code=422,
                content={"reason": REASON_INVALID_JSON, "errors": []},
            )
        if not isinstance(decoded, dict):
            resolved_metrics.ingest_request(run_id=run_id, result="rejected")
            _log().info("ingest.rejected", reason=REASON_INVALID_PAYLOAD)
            return JSONResponse(
                status_code=422,
                content={"reason": REASON_INVALID_PAYLOAD, "errors": []},
            )
        payload = cast(dict[str, object], decoded)
        explicit = request.headers.get("X-FlowBench-Correlation-Id")
        try:
            result = service.accept(
                payload,
                run_id=run_id,
                implementation=implementation,
                correlation_id=explicit,
            )
        except InvalidEventError as exc:
            reason = exc.errors[0].code if exc.errors else "invalid_value"
            return JSONResponse(
                status_code=422,
                content={
                    "reason": reason,
                    "errors": [error.to_dict() for error in exc.errors],
                },
            )
        except ReceiptStoreError:
            resolved_metrics.ingest_request(run_id=run_id, result="persistence_failed")
            _log().exception("ingest.persistence_failed")
            return JSONResponse(
                status_code=503,
                content={"reason": REASON_RECEIPT_PERSISTENCE_FAILED},
            )

        status = 409 if result.outcome == "conflict" else 202
        content: dict[str, object] = {
            "status": result.outcome,
            "receipt_id": result.receipt_id,
            "run_id": result.run_id,
            "event_id": result.event_id,
            "correlation_id": result.correlation_id,
        }
        if result.outcome == "conflict":
            content["reason"] = REASON_CONFLICTING_DUPLICATE
        response = JSONResponse(status_code=status, content=content)
        response.headers[CORRELATION_HEADER] = result.correlation_id
        return response

    return app


def create_app_from_env() -> FastAPI:
    """Uvicorn factory: API-only ingestion (a later task wires a processor)."""

    ensure_env_loaded()
    return create_app(dsn=os.environ.get("FLOWBENCH_APP_DSN") or None)
