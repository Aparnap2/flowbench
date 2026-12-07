"""The frozen CRM record projection produced by an implementation.

The CRM stores an opaque ``record`` object; the verifier compares a fixed set of
fields against :class:`flowbench.contract.outcomes.ExpectedCrmRecord`. This
module is the Python implementation's independent production of that shape. It
deliberately does **not** import the oracle: the oracle decides what *should*
be written, the implementation decides what *is* written, and a test pins the
two together for enriched and degraded inputs.

Qualification itself is never re-implemented: callers pass the status derived
from :func:`flowbench.contract.qualify` (or ``needs_review`` when enrichment is
unavailable after the caller's bounded retry).
"""

from __future__ import annotations

from typing import Literal

from flowbench.contract import EnrichmentResult, LeadEvent

__all__ = ["CrmRecord", "QualificationStatus", "build_crm_record"]

QualificationStatus = Literal["qualified", "not_qualified", "needs_review"]

#: The record fields the independent verifier compares. Kept in one place so a
#: unit test can assert this projection matches the oracle exactly.
CrmRecord = dict[str, object]


def build_crm_record(
    event: LeadEvent,
    enrichment: EnrichmentResult | None,
    qualification_status: QualificationStatus,
) -> CrmRecord:
    """Build the canonical CRM record for one event.

    ``enrichment is None`` means enrichment was unavailable after the bounded
    retry (or a permanent failure): the frozen degraded row carries
    ``enrichment_status = "unavailable"``, null enrichment fields, and
    ``qualification_status = "needs_review"``.
    """

    return {
        "email": event.email,
        "first_name": event.first_name,
        "last_name": event.last_name,
        "company_name": event.company_name,
        "company_domain": event.company_domain,
        "country": event.country,
        "job_title": event.job_title,
        "source": event.source,
        "industry": enrichment.industry if enrichment is not None else None,
        "company_size": enrichment.company_size if enrichment is not None else None,
        "confidence": enrichment.confidence if enrichment is not None else None,
        "enrichment_status": "enriched" if enrichment is not None else "unavailable",
        "qualification_status": qualification_status,
    }
