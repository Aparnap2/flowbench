"""ASGI middleware that binds and propagates correlation context.

The middleware never regenerates an incoming correlation ID. It derives one only
when the caller supplied ``run_id`` and ``event_id`` without a correlation ID,
and mints a random one only when there is nothing to derive from.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from flowbench.logging.context import (
    CORRELATION_HEADER,
    bind,
    derive_correlation_id,
    from_headers,
    reset,
)


def resolve(headers: Mapping[str, Any]) -> dict[str, Any]:
    """Return correlation fields for a request, reusing an inbound ID."""

    values = from_headers(headers)
    values.setdefault(
        "correlation_id",
        derive_correlation_id(values.get("run_id"), values.get("event_id")),
    )
    return values


class CorrelationMiddleware:
    """Bind request correlation for logs and add it to the response headers."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        values = resolve(Headers(scope=scope))
        tokens = bind(**values)
        correlation_id = str(values["correlation_id"])

        async def send_with_correlation(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                # A route may derive the final ID from the request body; keep
                # its value instead of appending a second header.
                if CORRELATION_HEADER not in headers:
                    headers.append(CORRELATION_HEADER, correlation_id)
            await send(message)

        try:
            await self.app(scope, receive, send_with_correlation)
        finally:
            reset(tokens)
