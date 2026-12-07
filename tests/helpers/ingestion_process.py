"""Subprocess entry point for real crash/recovery tests (task 5.1).

The integration suite starts ``serve`` to accept a receipt, kills it with
SIGKILL, then starts ``drain`` to prove the durable receipt is recovered by a
new process. ``drain --delay`` is also used to kill a worker after it has
claimed a receipt but before it has produced a business effect.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

import psycopg
import uvicorn
from flowbench.console import err
from implementations.python.ingestion import (
    ClaimedReceipt,
    IngestionSettings,
    PostgresReceiptStore,
    Processor,
    ProcessResult,
    ReceiptWorker,
    create_app,
)
from psycopg_pool import ConnectionPool


def _app_dsn() -> str:
    return os.environ["FLOWBENCH_TEST_APP_DSN"]


def _handler(delay: float) -> Processor:
    def handle(receipt: ClaimedReceipt) -> ProcessResult:
        if delay > 0:
            time.sleep(delay)
        with psycopg.connect(_app_dsn()) as conn, conn.transaction():
            conn.execute(
                """
                INSERT INTO app.test_business_effects (run_id, event_id)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING
                """,
                (receipt.run_id, receipt.event_id),
            )
        return ProcessResult.SUCCESS

    return handle


def _serve(port: int) -> int:
    app = create_app(dsn=_app_dsn(), processor=None)
    uvicorn.run(
        app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
    )
    return 0


def _drain(*, lease: float, delay: float, timeout: float) -> int:
    run_id = os.environ.get("FLOWBENCH_TEST_RUN_ID") or None
    pool = ConnectionPool(_app_dsn(), min_size=1, max_size=4, open=True)
    store = PostgresReceiptStore(pool)
    settings = IngestionSettings(
        worker_count=1,
        lease_seconds=lease,
        poll_interval_seconds=0.05,
        max_attempts=3,
    )
    worker = ReceiptWorker(store, _handler(delay), settings)
    worker.start()
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if store.open_receipt_count(run_id) == 0:
                return 0
            time.sleep(0.05)
        err("drain timed out waiting for open receipts")
        return 1
    finally:
        worker.stop()
        pool.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ingestion-process")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve")
    serve.add_argument("--port", type=int, required=True)
    drain = sub.add_parser("drain")
    drain.add_argument("--lease", type=float, default=30.0)
    drain.add_argument("--delay", type=float, default=0.0)
    drain.add_argument("--timeout", type=float, default=60.0)
    args = parser.parse_args(argv)

    if args.command == "serve":
        return _serve(args.port)
    return _drain(lease=args.lease, delay=args.delay, timeout=args.timeout)


if __name__ == "__main__":
    sys.exit(main())
