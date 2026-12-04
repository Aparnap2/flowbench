"""Redaction for structured logs.

Two classes of value must never reach a log sink:

- credentials: passwords, tokens, cookies, API keys, private keys, DSNs;
- lead PII: email addresses, phone numbers, and personal names.

Redaction is applied recursively to the whole event dictionary, so it also
covers nested ``payload``/``headers`` structures.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Final, cast

from structlog.typing import EventDict, WrappedLogger

REDACTED: Final[str] = "[REDACTED]"

#: Case-insensitive fragments that mark a key as credential material.
CREDENTIAL_KEY_FRAGMENTS: Final[tuple[str, ...]] = (
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "api_key",
    "apikey",
    "api-key",
    "cookie",
    "credential",
    "private_key",
    "access_key",
    "session_id",
)

#: Case-insensitive fragments that mark a key as personal data.
PII_KEY_FRAGMENTS: Final[tuple[str, ...]] = (
    "email",
    "phone",
    "full_name",
    "first_name",
    "last_name",
    "surname",
    "address",
    "date_of_birth",
    "birthdate",
)

_DSN_PASSWORD: Final[re.Pattern[str]] = re.compile(r"(://[^:/@\s]+:)[^@\s]+(@)")
_BEARER: Final[re.Pattern[str]] = re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]+", re.IGNORECASE)


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(fragment in lowered for fragment in CREDENTIAL_KEY_FRAGMENTS + PII_KEY_FRAGMENTS)


def _scrub_string(value: str) -> str:
    value = _DSN_PASSWORD.sub(rf"\1{REDACTED}\2", value)
    return _BEARER.sub(rf"\1{REDACTED}", value)


def redact(value: Any, key: str | None = None) -> Any:
    """Return ``value`` with credential and PII fields replaced."""

    if key is not None and _is_sensitive_key(key):
        return REDACTED
    if isinstance(value, Mapping):
        return {str(k): redact(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        return _scrub_string(value)
    return value


def redaction_processor(
    _logger: WrappedLogger, _method_name: str, event_dict: EventDict
) -> EventDict:
    """structlog processor that redacts the whole event dictionary."""

    return cast(EventDict, redact(event_dict))
