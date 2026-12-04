"""structlog configuration with a stable JSON schema.

Every record carries ``timestamp``, ``level``, ``event``, and ``component``.
Correlation fields are always present, as ``null`` when they do not apply, so a
downstream parser never has to guess at the shape of a line.
"""

from __future__ import annotations

import logging as stdlib_logging
import sys
from typing import Any, Final, TextIO, cast

import structlog
from structlog.typing import EventDict, FilteringBoundLogger, Processor, WrappedLogger

from flowbench.logging.context import CORRELATION_FIELDS
from flowbench.logging.redaction import redaction_processor

BASE_FIELDS: Final[tuple[str, ...]] = ("timestamp", "level", "event", "component")
DEFAULT_COMPONENT: Final[str] = "flowbench"


def _level_number(level: str | int) -> int:
    if isinstance(level, int):
        return level
    resolved = stdlib_logging.getLevelName(level.upper())
    if not isinstance(resolved, int):
        raise ValueError(f"unknown log level {level!r}")
    return resolved


def _schema_processor(component: str) -> Processor:
    def processor(_logger: WrappedLogger, _method_name: str, event_dict: EventDict) -> EventDict:
        event_dict.setdefault("component", component)
        for field in CORRELATION_FIELDS:
            event_dict.setdefault(field, None)
        return event_dict

    return processor


def configure_logging(
    *,
    component: str = DEFAULT_COMPONENT,
    level: str | int = "INFO",
    stream: TextIO | None = None,
    json: bool = True,
) -> None:
    """Configure process-wide structured logging.

    ``json=True`` is the production/benchmark mode. ``json=False`` renders a
    human-readable console line for local debugging and tests.
    """

    renderer: Processor
    if json:
        renderer = structlog.processors.JSONRenderer(sort_keys=True, ensure_ascii=False)
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=False)

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True, key="timestamp"),
            _schema_processor(component),
            structlog.processors.format_exc_info,
            redaction_processor,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(_level_number(level)),
        context_class=dict,
        logger_factory=structlog.WriteLoggerFactory(file=stream or sys.stdout),
        cache_logger_on_first_use=False,
    )


def get_logger(component: str | None = None) -> FilteringBoundLogger:
    """Return a bound logger, optionally tagged with a component name."""

    logger: Any = structlog.get_logger()
    if component is not None:
        logger = logger.bind(component=component)
    return cast(FilteringBoundLogger, logger)


def reset_logging() -> None:
    """Restore structlog defaults (used by tests)."""

    structlog.reset_defaults()
