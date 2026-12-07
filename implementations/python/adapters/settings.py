"""Adapter configuration derived from the frozen benchmark profile (task 5.2).

Both implementations must use the same retry and timeout budgets. The Python
adapters therefore read :class:`~flowbench.config.ProfileConfig` rather than
defining their own defaults. Base URLs are deployment details, not benchmark
policy, so they come from the environment with loopback defaults that match
the Compose port mappings.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Final

from flowbench.config import ProfileConfig, RetryConfig, TimeoutConfig

__all__ = [
    "DEFAULT_CRM_BASE_URL",
    "DEFAULT_ENRICHMENT_BASE_URL",
    "AdapterSettings",
]

#: Host-side Compose ports (docker-compose.yml).
DEFAULT_ENRICHMENT_BASE_URL: Final[str] = "http://127.0.0.1:18080"
DEFAULT_CRM_BASE_URL: Final[str] = "http://127.0.0.1:18100"


@dataclass(frozen=True)
class AdapterSettings:
    """Timeouts, retry policy, and service endpoints for both adapters."""

    timeouts: TimeoutConfig
    retry: RetryConfig
    enrichment_base_url: str = DEFAULT_ENRICHMENT_BASE_URL
    crm_base_url: str = DEFAULT_CRM_BASE_URL

    @classmethod
    def from_profile(
        cls,
        profile: ProfileConfig,
        *,
        enrichment_base_url: str | None = None,
        crm_base_url: str | None = None,
    ) -> AdapterSettings:
        """Build settings from a profile, with environment URL overrides."""

        return cls(
            timeouts=profile.timeouts,
            retry=profile.retry,
            enrichment_base_url=_base_url(
                enrichment_base_url,
                "ENRICHMENT_BASE_URL",
                DEFAULT_ENRICHMENT_BASE_URL,
            ),
            crm_base_url=_base_url(crm_base_url, "CRM_BASE_URL", DEFAULT_CRM_BASE_URL),
        )


def _base_url(explicit: str | None, env_name: str, default: str) -> str:
    value = explicit or os.environ.get(env_name) or default
    cleaned = value.strip().rstrip("/")
    if not cleaned:
        raise ValueError(f"{env_name} must not be blank")
    return cleaned
