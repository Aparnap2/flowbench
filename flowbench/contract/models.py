"""Canonical lead event contract ``lead-crm/v1`` (task 1.1).

This module is the frozen contract both implementations must satisfy. The
controller and workload generator emit raw payloads; each implementation
parses them with :func:`parse_lead_event` (Python) or its mirror
implementation (n8n Code node, task 6.x) and works only with the normalized
:class:`LeadEvent`. Normalization, the error taxonomy, canonical
serialization, and duplicate semantics are specified in
``docs/contract.md`` and must be implemented identically by both sides.

Key semantics (decisions D8, D9, D12, D27, D28):

* ``event_id`` identifies one delivery's payload. The same ``event_id`` with
  byte-identical normalized content is a *duplicate delivery*; the same
  ``event_id`` with different content is a *conflicting duplicate* and must
  never be silently treated as a redelivery.
* ``business_key`` is the normalized email. A new ``event_id`` carrying an
  already-seen business key is a *repeat lead*; the CRM converges it with
  deterministic last-write-wins by ``received_at``, tie-broken by ``event_id``.
* Invalid events are rejected with an explicit error taxonomy and are never
  counted as verified outcomes.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Literal

from pydantic import BaseModel, ConfigDict, ValidationError, ValidationInfo, field_validator

from flowbench.contract.version import CONTRACT_VERSION

__all__ = [
    "COUNTRY_CODES",
    "SOURCES",
    "ContractError",
    "ContractFieldError",
    "ContractValidationError",
    "DuplicateMode",
    "ErrorCode",
    "LeadEvent",
    "LeadSource",
    "ValidationResult",
    "business_key_from_email",
    "canonical_dict",
    "canonical_json",
    "classify_duplicate_modes",
    "lead_event_json_schema",
    "normalize_country",
    "normalize_domain",
    "normalize_email",
    "normalize_event_id",
    "parse_lead_event",
    "payload_hash",
    "validate_lead_event",
]

ErrorCode = Literal[
    "missing_field",
    "unknown_field",
    "invalid_type",
    "invalid_value",
    "blank_value",
    "field_too_long",
    "invalid_event_id",
    "invalid_email",
    "invalid_domain",
    "invalid_country",
    "invalid_name",
    "invalid_company",
    "invalid_timestamp",
    "unsupported_contract_version",
    "unsupported_source",
]

LeadSource = Literal["website", "referral", "partner", "event", "import"]

SOURCES: Final[frozenset[str]] = frozenset({"website", "referral", "partner", "event", "import"})

#: ISO 3166-1 alpha-2 codes assigned as of the ISO 3166-1 publication used by
#: the host ``iso-codes`` package (249 codes). Exceptionally reserved codes
#: such as ``UK`` and ``EU`` are deliberately absent: ``GB`` is the code for
#: the United Kingdom. The list is frozen with contract v1; the workload
#: generator samples from it, so membership is the definition of validity.
COUNTRY_CODES: Final[frozenset[str]] = frozenset(
    [
        "AD",
        "AE",
        "AF",
        "AG",
        "AI",
        "AL",
        "AM",
        "AO",
        "AQ",
        "AR",
        "AS",
        "AT",
        "AU",
        "AW",
        "AX",
        "AZ",
        "BA",
        "BB",
        "BD",
        "BE",
        "BF",
        "BG",
        "BH",
        "BI",
        "BJ",
        "BL",
        "BM",
        "BN",
        "BO",
        "BQ",
        "BR",
        "BS",
        "BT",
        "BV",
        "BW",
        "BY",
        "BZ",
        "CA",
        "CC",
        "CD",
        "CF",
        "CG",
        "CH",
        "CI",
        "CK",
        "CL",
        "CM",
        "CN",
        "CO",
        "CR",
        "CU",
        "CV",
        "CW",
        "CX",
        "CY",
        "CZ",
        "DE",
        "DJ",
        "DK",
        "DM",
        "DO",
        "DZ",
        "EC",
        "EE",
        "EG",
        "EH",
        "ER",
        "ES",
        "ET",
        "FI",
        "FJ",
        "FK",
        "FM",
        "FO",
        "FR",
        "GA",
        "GB",
        "GD",
        "GE",
        "GF",
        "GG",
        "GH",
        "GI",
        "GL",
        "GM",
        "GN",
        "GP",
        "GQ",
        "GR",
        "GS",
        "GT",
        "GU",
        "GW",
        "GY",
        "HK",
        "HM",
        "HN",
        "HR",
        "HT",
        "HU",
        "ID",
        "IE",
        "IL",
        "IM",
        "IN",
        "IO",
        "IQ",
        "IR",
        "IS",
        "IT",
        "JE",
        "JM",
        "JO",
        "JP",
        "KE",
        "KG",
        "KH",
        "KI",
        "KM",
        "KN",
        "KP",
        "KR",
        "KW",
        "KY",
        "KZ",
        "LA",
        "LB",
        "LC",
        "LI",
        "LK",
        "LR",
        "LS",
        "LT",
        "LU",
        "LV",
        "LY",
        "MA",
        "MC",
        "MD",
        "ME",
        "MF",
        "MG",
        "MH",
        "MK",
        "ML",
        "MM",
        "MN",
        "MO",
        "MP",
        "MQ",
        "MR",
        "MS",
        "MT",
        "MU",
        "MV",
        "MW",
        "MX",
        "MY",
        "MZ",
        "NA",
        "NC",
        "NE",
        "NF",
        "NG",
        "NI",
        "NL",
        "NO",
        "NP",
        "NR",
        "NU",
        "NZ",
        "OM",
        "PA",
        "PE",
        "PF",
        "PG",
        "PH",
        "PK",
        "PL",
        "PM",
        "PN",
        "PR",
        "PS",
        "PT",
        "PW",
        "PY",
        "QA",
        "RE",
        "RO",
        "RS",
        "RU",
        "RW",
        "SA",
        "SB",
        "SC",
        "SD",
        "SE",
        "SG",
        "SH",
        "SI",
        "SJ",
        "SK",
        "SL",
        "SM",
        "SN",
        "SO",
        "SR",
        "SS",
        "ST",
        "SV",
        "SX",
        "SY",
        "SZ",
        "TC",
        "TD",
        "TF",
        "TG",
        "TH",
        "TJ",
        "TK",
        "TL",
        "TM",
        "TN",
        "TO",
        "TR",
        "TT",
        "TV",
        "TW",
        "TZ",
        "UA",
        "UG",
        "UM",
        "US",
        "UY",
        "UZ",
        "VA",
        "VC",
        "VE",
        "VG",
        "VI",
        "VN",
        "VU",
        "WF",
        "WS",
        "YE",
        "YT",
        "ZA",
        "ZM",
        "ZW",
    ]
)

MAX_EMAIL_LENGTH: Final = 254
MAX_EMAIL_LOCAL_LENGTH: Final = 64
MAX_DOMAIN_LENGTH: Final = 253
MAX_DOMAIN_LABEL_LENGTH: Final = 63
MAX_EVENT_ID_LENGTH: Final = 128
MAX_NAME_LENGTH: Final = 100
MAX_COMPANY_LENGTH: Final = 200
MAX_JOB_TITLE_LENGTH: Final = 100

_EVENT_ID_RE: Final = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]*$")
_DOMAIN_LABEL_RE: Final = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_EMAIL_LOCAL_CHARS: Final = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#$%&'*+-/=?^_`{|}~."
)


class ContractFieldError(ValueError):
    """One field-level contract violation, raised by normalizers."""

    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)
        self.code: ErrorCode = code
        self.message: str = message


@dataclass(frozen=True)
class ContractError:
    """One structured validation error in the frozen taxonomy."""

    code: ErrorCode
    field: str | None
    message: str

    def to_dict(self) -> dict[str, object]:
        return {"code": self.code, "field": self.field, "message": self.message}


class ContractValidationError(ValueError):
    """Raised by :func:`parse_lead_event` when a payload violates the contract."""

    def __init__(self, errors: Sequence[ContractError]) -> None:
        self.errors: tuple[ContractError, ...] = tuple(errors)
        summary = "; ".join(f"{e.field or '<root>'}: {e.code}: {e.message}" for e in self.errors)
        super().__init__(summary or "lead event validation failed")


@dataclass(frozen=True)
class ValidationResult:
    """Non-raising validation outcome for implementation intake paths."""

    event: LeadEvent | None
    errors: tuple[ContractError, ...]

    @property
    def ok(self) -> bool:
        return self.event is not None


class DuplicateMode(StrEnum):
    """How an event relates to earlier events in the same dataset (D8)."""

    NONE = "none"
    DUPLICATE_DELIVERY = "duplicate_delivery"
    REPEAT_LEAD = "repeat_lead"
    CONFLICTING_DUPLICATE = "conflicting_duplicate"


def _require_str(value: object, field: str) -> str:
    if not isinstance(value, str):
        raise ContractFieldError(
            "invalid_type", f"{field} must be a string, got {type(value).__name__}"
        )
    return value


def _reject_control_chars(value: str, field: str, code: ErrorCode) -> None:
    if any(unicodedata.category(ch) == "Cc" for ch in value):
        raise ContractFieldError(code, f"{field} contains control characters")


def normalize_event_id(value: object) -> str:
    """Trim and validate ``event_id``. Internal whitespace is never allowed."""
    text = _require_str(value, "event_id").strip()
    if not text:
        raise ContractFieldError("blank_value", "event_id must not be blank")
    if len(text) > MAX_EVENT_ID_LENGTH:
        raise ContractFieldError(
            "field_too_long",
            f"event_id exceeds {MAX_EVENT_ID_LENGTH} characters",
        )
    if not _EVENT_ID_RE.match(text):
        raise ContractFieldError(
            "invalid_event_id",
            "event_id must start alphanumeric and contain only "
            "letters, digits, '.', '_', ':' or '-'",
        )
    return text


def _validate_domain_labels(domain: str, *, code: ErrorCode, field: str) -> None:
    labels = domain.split(".")
    if len(labels) < 2:
        raise ContractFieldError(
            code, f"{field} must contain at least two labels (e.g. 'acme.com')"
        )
    for label in labels:
        if not (1 <= len(label) <= MAX_DOMAIN_LABEL_LENGTH) or not (_DOMAIN_LABEL_RE.match(label)):
            raise ContractFieldError(code, f"{field} contains an invalid label: {label!r}")
    tld = labels[-1]
    if len(tld) < 2 or not tld.isalpha():
        raise ContractFieldError(
            code, f"{field} must end in an alphabetic TLD of at least 2 characters"
        )


def normalize_domain(value: object, *, strip_www: bool = True) -> str:
    """Normalize a company domain: trim, casefold, drop trailing dot and www.

    Used for ``company_domain`` (enrichment lookup key). Email domains must
    call with ``strip_www=False``: identity of an email address must not
    depend on a ``www.`` prefix.
    """
    field = "company_domain" if strip_www else "email domain"
    text = _require_str(value, field).strip().casefold()
    if not text:
        raise ContractFieldError("blank_value", f"{field} must not be blank")
    if len(text) > MAX_DOMAIN_LENGTH:
        raise ContractFieldError(
            "field_too_long", f"{field} exceeds {MAX_DOMAIN_LENGTH} characters"
        )
    if any(ch in text for ch in "://@_") or "/" in text or " " in text:
        raise ContractFieldError(
            "invalid_domain",
            f"{field} must be a bare domain (no scheme, path, '@' or '_')",
        )
    if not text.isascii():
        raise ContractFieldError(
            "invalid_domain",
            f"{field} must be ASCII; use punycode for internationalized names",
        )
    text = text.rstrip(".")
    if strip_www and text.startswith("www."):
        text = text[4:]
    _validate_domain_labels(text, code="invalid_domain", field=field)
    return text


def normalize_email(value: object) -> str:
    """Trim, casefold, and validate an email address (D9 business key input).

    Emails are ASCII-only in contract v1. The local part follows RFC 5321
    ``atext`` plus dot rules; the domain part must be a multi-label domain
    with an alphabetic TLD. A leading ``www.`` in the domain part is kept.
    """
    text = _require_str(value, "email").strip().casefold()
    if not text:
        raise ContractFieldError("blank_value", "email must not be blank")
    if len(text) > MAX_EMAIL_LENGTH:
        raise ContractFieldError("field_too_long", f"email exceeds {MAX_EMAIL_LENGTH} characters")
    if not text.isascii() or text.count("@") != 1:
        raise ContractFieldError("invalid_email", "email must contain exactly one '@'")
    local, domain = text.split("@")
    if not (1 <= len(local) <= MAX_EMAIL_LOCAL_LENGTH):
        raise ContractFieldError(
            "invalid_email",
            f"email local part must be 1-{MAX_EMAIL_LOCAL_LENGTH} characters",
        )
    if (
        local.startswith(".")
        or local.endswith(".")
        or ".." in local
        or any(ch not in _EMAIL_LOCAL_CHARS for ch in local)
    ):
        raise ContractFieldError("invalid_email", "email local part is malformed")
    try:
        domain = normalize_domain(domain, strip_www=False)
    except ContractFieldError as exc:
        raise ContractFieldError(
            "invalid_email", f"email domain is invalid: {exc.message}"
        ) from exc
    return f"{local}@{domain}"


def business_key_from_email(value: object) -> str:
    """Return the business key (normalized email) for a raw email value (D9)."""
    return normalize_email(value)


def _collapse_whitespace(value: str) -> str:
    return " ".join(unicodedata.normalize("NFC", value).split())


def normalize_person_name(value: object, field: str) -> str:
    """NFC-normalize, trim, and collapse internal whitespace in a name."""
    text = _collapse_whitespace(_require_str(value, field))
    if not text:
        raise ContractFieldError("blank_value", f"{field} must not be blank")
    if len(text) > MAX_NAME_LENGTH:
        raise ContractFieldError("field_too_long", f"{field} exceeds {MAX_NAME_LENGTH} characters")
    _reject_control_chars(text, field, "invalid_name")
    if not any(ch.isalpha() for ch in text):
        raise ContractFieldError("invalid_name", f"{field} must contain at least one letter")
    return text


def normalize_company_name(value: object) -> str:
    """NFC-normalize, trim, and collapse internal whitespace in a company name."""
    text = _collapse_whitespace(_require_str(value, "company_name"))
    if not text:
        raise ContractFieldError("blank_value", "company_name must not be blank")
    if len(text) > MAX_COMPANY_LENGTH:
        raise ContractFieldError(
            "field_too_long", f"company_name exceeds {MAX_COMPANY_LENGTH} characters"
        )
    _reject_control_chars(text, "company_name", "invalid_company")
    if not any(ch.isalnum() for ch in text):
        raise ContractFieldError(
            "invalid_company", "company_name must contain at least one letter or digit"
        )
    return text


def normalize_country(value: object) -> str:
    """Trim, uppercase, and validate an ISO 3166-1 alpha-2 country code."""
    text = _require_str(value, "country").strip().casefold().upper()
    if not text:
        raise ContractFieldError("blank_value", "country must not be blank")
    if text not in COUNTRY_CODES:
        raise ContractFieldError(
            "invalid_country", f"country is not an ISO 3166-1 alpha-2 code: {text!r}"
        )
    return text


def _normalize_optional_text(value: object, field: str, max_length: int) -> str | None:
    if value is None:
        return None
    text = _collapse_whitespace(_require_str(value, field))
    if not text:
        return None
    if len(text) > max_length:
        raise ContractFieldError("field_too_long", f"{field} exceeds {max_length} characters")
    _reject_control_chars(text, field, "invalid_value")
    return text


def _normalize_source(value: object) -> str | None:
    if value is None:
        return None
    text = _require_str(value, "source").strip().casefold()
    if not text:
        return None
    if text not in SOURCES:
        raise ContractFieldError(
            "unsupported_source",
            f"source must be one of {sorted(SOURCES)}, got {text!r}",
        )
    return text


def _normalize_contract_version(value: object) -> str:
    text = _require_str(value, "contract_version").strip()
    if text != CONTRACT_VERSION:
        raise ContractFieldError(
            "unsupported_contract_version",
            f"contract_version must be {CONTRACT_VERSION!r}, got {text!r}",
        )
    return text


def _normalize_received_at(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ContractFieldError("blank_value", "received_at must not be blank")
        candidate = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError as exc:
            raise ContractFieldError(
                "invalid_timestamp", f"received_at is not ISO 8601: {text!r}"
            ) from exc
    else:
        raise ContractFieldError(
            "invalid_type",
            f"received_at must be a string or datetime, got {type(value).__name__}",
        )
    if parsed.tzinfo is None:
        raise ContractFieldError(
            "invalid_timestamp", "received_at must carry a UTC offset (timezone)"
        )
    return parsed.astimezone(UTC)


def _format_timestamp(value: datetime) -> str:
    """Format as ``2026-12-04T05:00:00Z`` (fractional digits trimmed)."""
    utc = value.astimezone(UTC)
    base = utc.strftime("%Y-%m-%dT%H:%M:%S")
    if utc.microsecond:
        fraction = f"{utc.microsecond:06d}".rstrip("0")
        return f"{base}.{fraction}Z"
    return f"{base}Z"


class LeadEvent(BaseModel):
    """One normalized lead event. Immutable after construction."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str
    contract_version: str = CONTRACT_VERSION
    email: str
    first_name: str
    last_name: str
    company_name: str
    company_domain: str
    country: str
    job_title: str | None = None
    source: LeadSource | None = None
    received_at: datetime

    @field_validator("event_id", mode="before")
    @classmethod
    def _validate_event_id(cls, value: object) -> str:
        return normalize_event_id(value)

    @field_validator("contract_version", mode="before")
    @classmethod
    def _validate_contract_version(cls, value: object) -> str:
        return _normalize_contract_version(value)

    @field_validator("email", mode="before")
    @classmethod
    def _validate_email(cls, value: object) -> str:
        return normalize_email(value)

    @field_validator("first_name", "last_name", mode="before")
    @classmethod
    def _validate_person_name(cls, value: object, info: ValidationInfo) -> str:
        return normalize_person_name(value, info.field_name or "first_name")

    @field_validator("company_name", mode="before")
    @classmethod
    def _validate_company_name(cls, value: object) -> str:
        return normalize_company_name(value)

    @field_validator("company_domain", mode="before")
    @classmethod
    def _validate_company_domain(cls, value: object) -> str:
        return normalize_domain(value, strip_www=True)

    @field_validator("country", mode="before")
    @classmethod
    def _validate_country(cls, value: object) -> str:
        return normalize_country(value)

    @field_validator("job_title", mode="before")
    @classmethod
    def _validate_job_title(cls, value: object) -> str | None:
        return _normalize_optional_text(value, "job_title", MAX_JOB_TITLE_LENGTH)

    @field_validator("source", mode="before")
    @classmethod
    def _validate_source(cls, value: object) -> str | None:
        return _normalize_source(value)

    @field_validator("received_at", mode="before")
    @classmethod
    def _validate_received_at(cls, value: object) -> datetime:
        return _normalize_received_at(value)

    @property
    def business_key(self) -> str:
        """Normalized email: the one-CRM-record-per-key identity (D9)."""
        return self.email

    @property
    def payload_hash_value(self) -> str:
        return payload_hash(self)


def canonical_dict(event: LeadEvent) -> dict[str, object]:
    """Normalized event as a plain dict with the frozen timestamp format."""
    data: dict[str, Any] = event.model_dump(mode="json")
    data["received_at"] = _format_timestamp(event.received_at)
    return data


def canonical_json(event: LeadEvent) -> str:
    """Deterministic JSON: sorted keys, compact separators, UTF-8 unicode."""
    return json.dumps(
        canonical_dict(event),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def payload_hash(event: LeadEvent) -> str:
    """SHA-256 of the canonical JSON bytes — the receipt ``payload_hash``."""
    return hashlib.sha256(canonical_json(event).encode("utf-8")).hexdigest()


def _map_errors(exc: ValidationError) -> tuple[ContractError, ...]:
    mapped: list[ContractError] = []
    for error in exc.errors(include_context=True):
        loc = error.get("loc") or ()
        field = str(loc[0]) if loc else None
        err_type = str(error.get("type", ""))
        ctx = error.get("ctx") or {}
        inner = ctx.get("error") if isinstance(ctx, dict) else None
        if isinstance(inner, ContractFieldError):
            mapped.append(ContractError(code=inner.code, field=field, message=inner.message))
        elif err_type == "missing":
            mapped.append(
                ContractError(
                    code="missing_field",
                    field=field,
                    message=f"{field} is required",
                )
            )
        elif err_type == "extra_forbidden":
            mapped.append(
                ContractError(
                    code="unknown_field",
                    field=field,
                    message=f"unknown field: {field}",
                )
            )
        elif err_type.endswith(("_type", "_parsing")) or err_type in {
            "string_type",
            "datetime_type",
        }:
            code: ErrorCode = "invalid_timestamp" if field == "received_at" else "invalid_type"
            mapped.append(
                ContractError(code=code, field=field, message=str(error.get("msg", err_type)))
            )
        else:
            mapped.append(
                ContractError(
                    code="invalid_value",
                    field=field,
                    message=str(error.get("msg", err_type)),
                )
            )
    return tuple(mapped)


def parse_lead_event(raw: Mapping[str, object]) -> LeadEvent:
    """Parse and normalize a raw payload, raising on any contract violation."""
    try:
        return LeadEvent.model_validate(dict(raw))
    except ValidationError as exc:
        raise ContractValidationError(_map_errors(exc)) from exc


def validate_lead_event(raw: Mapping[str, object]) -> ValidationResult:
    """Non-raising parse for intake paths that must report every violation."""
    try:
        return ValidationResult(event=LeadEvent.model_validate(dict(raw)), errors=())
    except ValidationError as exc:
        return ValidationResult(event=None, errors=_map_errors(exc))


def classify_duplicate_modes(
    events: Sequence[LeadEvent],
) -> tuple[DuplicateMode, ...]:
    """Classify each event against earlier events in dataset order (D8).

    First occurrence of an ``event_id`` registers its payload hash; a later
    event with the same ``event_id`` is a duplicate delivery when the hash
    matches and a conflicting duplicate when it does not. A new ``event_id``
    whose business key was already seen is a repeat lead.
    """
    seen_events: dict[str, str] = {}
    seen_keys: set[str] = set()
    modes: list[DuplicateMode] = []
    for event in events:
        digest = payload_hash(event)
        if event.event_id in seen_events:
            modes.append(
                DuplicateMode.DUPLICATE_DELIVERY
                if seen_events[event.event_id] == digest
                else DuplicateMode.CONFLICTING_DUPLICATE
            )
            continue
        seen_events[event.event_id] = digest
        if event.business_key in seen_keys:
            modes.append(DuplicateMode.REPEAT_LEAD)
        else:
            seen_keys.add(event.business_key)
            modes.append(DuplicateMode.NONE)
    return tuple(modes)


def lead_event_json_schema() -> dict[str, object]:
    """JSON Schema (validation mode) for the frozen contract artifact."""
    schema: dict[str, object] = LeadEvent.model_json_schema(mode="validation")
    return schema
