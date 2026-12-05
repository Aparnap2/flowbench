"""Run the CRM simulator: ``python -m simulator.crm``."""

from __future__ import annotations

import os

import uvicorn

from simulator.crm.app import create_app

if __name__ == "__main__":
    uvicorn.run(
        create_app(),
        host=os.environ.get("CRM_HOST", "0.0.0.0"),
        port=int(os.environ.get("CRM_PORT", "8100")),
    )
