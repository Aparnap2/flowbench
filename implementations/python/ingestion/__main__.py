"""Run the API-only ingestion surface with uvicorn."""

from __future__ import annotations

import os

import uvicorn

from implementations.python.ingestion.app import create_app_from_env


def main() -> None:
    host = os.environ.get("FLOWBENCH_INGEST_HOST", "127.0.0.1")
    port = int(os.environ.get("FLOWBENCH_INGEST_PORT", "8000"))
    uvicorn.run(create_app_from_env(), host=host, port=port)


if __name__ == "__main__":
    main()
