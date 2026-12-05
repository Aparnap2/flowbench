"""Enrichment payload contract and deterministic qualification rule (task 1.2).

The enrichment simulator (Mockoon, task 3.1) returns
``{domain, industry, company_size, confidence}`` per domain from a fixed
catalogue. This module freezes both that payload shape and the business
rule that consumes it, **independently of the simulator**: changing
catalogue data must never change what counts as a qualified lead.

Frozen rule (IMPLEMENTATION_PLAN.md, Qualification):

.. code-block:: text

    qualified = enrichment_status == "enriched"
                and company_size in {"smb", "mid"}
                and industry != "competitor"
                and confidence >= 0.5

``enrichment_status == "enriched"`` corresponds to ``enrichment is not
None`` in :func:`qualify`: unavailable or malformed-after-retries
enrichment is represented by the absence of a payload, never by a partial
one. Malformed payloads are rejected by :func:`parse_enrichment` with an
explicit taxonomy; retry policy around malformed responses belongs to the
implementations (one retry, then degrade — H8), not to this pure rule.
"""

from __future__ import annotations

import math
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from flowbench.contract.models import ContractFieldError, normalize_domain

__all__ = [
    "COMPETITOR_INDUSTRY",
    "CONFIDENCE_THRESHOLD",
    "ELIGIBLE_COMPANY_SIZES",
    "EnrichmentError",
    "EnrichmentResult",
    "EnrichmentValidationError",
    "EnrichmentValidationResult",
    "Qualification",
    "QualificationReason",
    "enrichment_json_schema",
    "normalize_company_size",
    "normalize_industry",
    "parse_enrichment",
    "qualify",
    "validate_enrichment",
]

EnrichmentErrorCode = Literal[
    "missing_field",
    "unknown_field",
    "invalid_type",
    "invalid_value",
    "blank_value",
    "field_too_long",
    "invalid_domain",
    "invalid_confidence",
]

#: Frozen business threshold: confidence >= 0.5 passes (0.49 fails, 0.50 passes).
CONFIDENCE_THRESHOLD: Final = 0.5

#: Frozen eligible company-size tokens after normalization. Any other token
#: (including "enterprise" and unrecognized future buckets) is ineligible.
ELIGIBLE_COMPANY_SIZES: Final[frozenset[str]] = frozenset({"smb", "mid"})

#: Frozen competitor marker: only this exact normalized industry fails. Any
#: other industry — including "software" — is a prospect industry.
COMPETITOR_INDUSTRY: Final = "competitor"

MAX_INDUSTRY_LENGTH: Final = 100
MAX_COMPANY_SIZE_LENGTH: Final = 50

_SIZE_SEPARATOR_RE: Final = re.compile(r"[\s-]+")


class _FieldError(ValueError):
    """Internal carrier for one enrichment field violation."""

    def __init__(self, code: EnrichmentErrorCode, message: str) -> None:
        super().__init__(message)
        self.code: EnrichmentErrorCode = code
        self.message: str = message


@dataclass(frozen=True)
class EnrichmentError:
    """One structured enrichment validation error."""

    code: EnrichmentErrorCode
    field: str | None
    message: str

    def to_dict(self) -> dict[str, object]:
        return {"code": self.code, "field": self.field, "message": self.message}


class EnrichmentValidationError(ValueError):
    """Raised by :func:`parse_enrichment` when a payload violates the contract."""

    def __init__(self, errors: tuple[EnrichmentError, ...]) -> None:
        self.errors: tuple[EnrichmentError, ...] = tuple(errors)
        summary = "; ".join(f"{e.field or '<root>'}: {e.code}: {e.message}" for e in self.errors)
        super().__init__(summary or "enrichment validation failed")


@dataclass(frozen=True)
class EnrichmentValidationResult:
    """Non-raising enrichment validation outcome."""

    result: EnrichmentResult | None
    errors: tuple[EnrichmentError, ...]

    @property
    def ok(self) -> bool:
        return self.result is not None


class QualificationReason(StrEnum):
    """Why a lead is not qualified, in frozen reporting order."""

    CONFIDENCE_BELOW_THRESHOLD = "confidence_below_threshold"
    COMPETITOR_INDUSTRY = "competitor_industry"
    COMPANY_SIZE_INELIGIBLE = "company_size_ineligible"
    ENRICHMENT_UNAVAILABLE = "enrichment_unavailable"


@dataclass(frozen=True)
class Qualification:
    """Deterministic qualification outcome. ``reasons`` is empty iff qualified."""

    qualified: bool
    reasons: tuple[QualificationReason, ...]


def _require_str(value: object, field: str) -> str:
    if not isinstance(value, str):
        raise _FieldError("invalid_type", f"{field} must be a string, got {type(value).__name__}")
    return value


def normalize_industry(value: object) -> str:
    """NFC, trim, casefold, and collapse whitespace in an industry label."""
    text = " ".join(
        unicodedata.normalize("NFC", _require_str(value, "industry")).casefold().split()
    )
    if not text:
        raise _FieldError("blank_value", "industry must not be blank")
    if len(text) > MAX_INDUSTRY_LENGTH:
        raise _FieldError("field_too_long", f"industry exceeds {MAX_INDUSTRY_LENGTH} characters")
    return text


def normalize_company_size(value: object) -> str:
    """Trim, casefold, and fold whitespace/hyphen runs to ``_`` in a size token."""
    text = _SIZE_SEPARATOR_RE.sub(
        "_", _require_str(value, "company_size").strip().casefold()
    ).strip("_")
    if not text:
        raise _FieldError("blank_value", "company_size must not be blank")
    if len(text) > MAX_COMPANY_SIZE_LENGTH:
        raise _FieldError(
            "field_too_long",
            f"company_size exceeds {MAX_COMPANY_SIZE_LENGTH} characters",
        )
    return text


def _normalize_confidence(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _FieldError(
            "invalid_type",
            f"confidence must be a number, got {type(value).__name__}",
        )
    confidence = float(value)
    if not math.isfinite(confidence) or not (0.0 <= confidence <= 1.0):
        raise _FieldError("invalid_confidence", "confidence must be a finite number in [0, 1]")
    return confidence


def _normalize_enrichment_domain(value: object) -> str:
    try:
        return normalize_domain(value, strip_www=True)
    except ContractFieldError as exc:
        # Codes raised by the domain normalizer (invalid_domain, blank_value,
        # field_too_long, invalid_type) all exist in the enrichment taxonomy.
        raise _FieldError(exc.code, exc.message) from exc  # type: ignore[arg-type]


class EnrichmentResult(BaseModel):
    """One normalized enrichment payload. Immutable after construction."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: str
    industry: str
    company_size: str
    confidence: float

    @field_validator("domain", mode="before")
    @classmethod
    def _validate_domain(cls, value: object) -> str:
        return _normalize_enrichment_domain(value)

    @field_validator("industry", mode="before")
    @classmethod
    def _validate_industry(cls, value: object) -> str:
        return normalize_industry(value)

    @field_validator("company_size", mode="before")
    @classmethod
    def _validate_company_size(cls, value: object) -> str:
        return normalize_company_size(value)

    @field_validator("confidence", mode="before")
    @classmethod
    def _validate_confidence(cls, value: object) -> float:
        return _normalize_confidence(value)


def qualify(enrichment: EnrichmentResult | None) -> Qualification:
    """Apply the frozen qualification rule. Pure: no I/O, no mutation.

    ``None`` means enrichment is unavailable (or malformed after the
    caller's bounded retry): not qualified, reason
    ``enrichment_unavailable``. Otherwise every failing condition is
    reported, in the frozen order confidence, competitor, company size.
    """
    if enrichment is None:
        return Qualification(
            qualified=False,
            reasons=(QualificationReason.ENRICHMENT_UNAVAILABLE,),
        )
    reasons: list[QualificationReason] = []
    if enrichment.confidence < CONFIDENCE_THRESHOLD:
        reasons.append(QualificationReason.CONFIDENCE_BELOW_THRESHOLD)
    if enrichment.industry == COMPETITOR_INDUSTRY:
        reasons.append(QualificationReason.COMPETITOR_INDUSTRY)
    if enrichment.company_size not in ELIGIBLE_COMPANY_SIZES:
        reasons.append(QualificationReason.COMPANY_SIZE_INELIGIBLE)
    return Qualification(qualified=not reasons, reasons=tuple(reasons))


def _map_errors(exc: ValidationError) -> tuple[EnrichmentError, ...]:
    mapped: list[EnrichmentError] = []
    for error in exc.errors(include_context=True):
        loc = error.get("loc") or ()
        field = str(loc[0]) if loc else None
        err_type = str(error.get("type", ""))
        ctx = error.get("ctx") or {}
        inner = ctx.get("error") if isinstance(ctx, dict) else None
        if isinstance(inner, _FieldError):
            mapped.append(EnrichmentError(code=inner.code, field=field, message=inner.message))
        elif err_type == "missing":
            mapped.append(
                EnrichmentError(
                    code="missing_field",
                    field=field,
                    message=f"{field} is required",
                )
            )
        elif err_type == "extra_forbidden":
            mapped.append(
                EnrichmentError(
                    code="unknown_field",
                    field=field,
                    message=f"unknown field: {field}",
                )
            )
        elif err_type.endswith(("_type", "_parsing")):
            mapped.append(
                EnrichmentError(
                    code="invalid_type",
                    field=field,
                    message=str(error.get("msg", err_type)),
                )
            )
        else:
            mapped.append(
                EnrichmentError(
                    code="invalid_value",
                    field=field,
                    message=str(error.get("msg", err_type)),
                )
            )
    return tuple(mapped)


def parse_enrichment(raw: Mapping[str, object]) -> EnrichmentResult:
    """Parse and normalize an enrichment payload, raising on any violation."""
    try:
        return EnrichmentResult.model_validate(dict(raw))
    except ValidationError as exc:
        raise EnrichmentValidationError(_map_errors(exc)) from exc


def validate_enrichment(raw: Mapping[str, object]) -> EnrichmentValidationResult:
    """Non-raising parse for intake paths that must report every violation."""
    try:
        return EnrichmentValidationResult(
            result=EnrichmentResult.model_validate(dict(raw)), errors=()
        )
    except ValidationError as exc:
        return EnrichmentValidationResult(result=None, errors=_map_errors(exc))


def enrichment_json_schema() -> dict[str, object]:
    """JSON Schema (validation mode) for the frozen enrichment artifact."""
    schema: dict[str, object] = EnrichmentResult.model_json_schema(mode="validation")
    return schema
