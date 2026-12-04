"""Shared pytest configuration for FlowBench."""

from __future__ import annotations

import pytest
from flowbench.db import reset_env_cache


@pytest.fixture(autouse=True)
def _reset_dotenv_cache() -> None:
    """Keep `.env` loading independent of test order."""

    reset_env_cache()
