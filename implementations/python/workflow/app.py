"""Composed Python implementation: ingestion API + real workflow processor.

The 5.1 app can accept receipts without processing them. This module wires the
production processor into it: one PostgreSQL pool serves receipts, claims, and
execution evidence; one async runtime serves both HTTP adapters; the profile
supplies the timeouts and retry budgets that n8n must also use.

Business rules still come from the frozen contract. Nothing here chooses a
qualification outcome or a fault: those are data and configuration.
"""

from __future__ import annotations

import os
from typing import TextIO

from fastapi import FastAPI
from flowbench.config import ProfileConfig, load_profile
from flowbench.db import ROLE_APP, ensure_env_loaded, role_dsn
from flowbench.logging import get_logger
from psycopg_pool import ConnectionPool

from implementations.python.adapters import AdapterSettings
from implementations.python.ingestion import (
    IngestionSettings,
    PostgresReceiptStore,
    RecoverySweeper,
    create_app,
)
from implementations.python.metrics import DEFAULT_METRICS, Metrics
from implementations.python.workflow.processor import WorkflowProcessor
from implementations.python.workflow.runtime import AsyncRuntime
from implementations.python.workflow.store import PostgresExecutionRecordStore

__all__ = ["DEFAULT_PROFILE", "create_workflow_app", "create_workflow_app_from_env"]

DEFAULT_PROFILE = "small"


def create_workflow_app(
    *,
    dsn: str | None = None,
    profile: ProfileConfig | None = None,
    settings: IngestionSettings | None = None,
    log_stream: TextIO | None = None,
    metrics: Metrics | None = None,
) -> FastAPI:
    """Build the ingestion app with the enrichment → CRM pipeline attached."""

    ensure_env_loaded()
    resolved_profile = profile or load_profile(os.environ.get("FLOWBENCH_PROFILE", DEFAULT_PROFILE))
    adapter_settings = AdapterSettings.from_profile(resolved_profile)
    ingest_settings = settings or IngestionSettings.from_env()
    resolved_metrics = metrics if metrics is not None else DEFAULT_METRICS
    resolved_dsn = dsn or os.environ.get("FLOWBENCH_APP_DSN") or role_dsn(ROLE_APP)

    pool = ConnectionPool(
        resolved_dsn,
        min_size=1,
        max_size=ingest_settings.http_pool_size + ingest_settings.worker_count,
        open=False,
    )
    store = PostgresReceiptStore(pool)
    runtime = AsyncRuntime()
    processor = WorkflowProcessor(
        settings=adapter_settings,
        records=PostgresExecutionRecordStore(pool),
        runtime=runtime,
        scenario=os.environ.get("FLOWBENCH_SCENARIO") or None,
        metrics=resolved_metrics,
    )
    sweeper = RecoverySweeper(
        store=store, max_attempts=ingest_settings.max_attempts, metrics=resolved_metrics
    )

    def startup() -> None:
        pool.open()
        # The sweep runs before the worker claims anything: an event that has
        # already spent every generation is escalated once, deterministically,
        # instead of being handed an unusable extra generation.
        try:
            sweeper.run()
        except Exception:
            get_logger("python-workflow").exception("recovery.sweep_failed")
        processor.start()

    def shutdown() -> None:
        processor.stop()
        pool.close()

    return create_app(
        store=store,
        processor=processor,
        settings=ingest_settings,
        log_stream=log_stream,
        on_startup=startup,
        on_shutdown=shutdown,
        metrics=resolved_metrics,
    )


def create_workflow_app_from_env() -> FastAPI:
    """Uvicorn factory for the composed implementation."""

    ensure_env_loaded()
    return create_workflow_app(dsn=os.environ.get("FLOWBENCH_APP_DSN") or None)
