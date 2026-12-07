"""HTTP adapters for the Python implementation (task 5.2).

Adapters own transport concerns only: endpoints, correlation headers,
timeouts, bounded retries, and response parsing. Business rules — the frozen
qualification rule, CRM convergence interpretation, degradation, and
escalation — belong to the workflow pipeline (task 5.3).
"""

from __future__ import annotations

from implementations.python.adapters.crm import (
    CrmAcceptance,
    CrmAcceptStatus,
    CrmOutcome,
    CrmRejection,
    CrmRejectStatus,
    CrmUpsert,
    HttpCrmAdapter,
)
from implementations.python.adapters.enrichment import HttpEnrichmentAdapter
from implementations.python.adapters.models import (
    AdapterFailure,
    AdapterResult,
    AttemptKind,
    AttemptTelemetry,
    CallStatus,
    FailureKind,
    RawAttempt,
)
from implementations.python.adapters.retry import (
    Deadline,
    RetryPolicy,
    deterministic_jitter_ms,
    execute_with_retry,
    per_attempt_timeout,
    request_timeout,
    retry_after_seconds,
)
from implementations.python.adapters.settings import (
    DEFAULT_CRM_BASE_URL,
    DEFAULT_ENRICHMENT_BASE_URL,
    AdapterSettings,
)

__all__ = [
    "DEFAULT_CRM_BASE_URL",
    "DEFAULT_ENRICHMENT_BASE_URL",
    "AdapterFailure",
    "AdapterResult",
    "AdapterSettings",
    "AttemptKind",
    "AttemptTelemetry",
    "CallStatus",
    "CrmAcceptStatus",
    "CrmAcceptance",
    "CrmOutcome",
    "CrmRejectStatus",
    "CrmRejection",
    "CrmUpsert",
    "Deadline",
    "FailureKind",
    "HttpCrmAdapter",
    "HttpEnrichmentAdapter",
    "RawAttempt",
    "RetryPolicy",
    "deterministic_jitter_ms",
    "execute_with_retry",
    "per_attempt_timeout",
    "request_timeout",
    "retry_after_seconds",
]
