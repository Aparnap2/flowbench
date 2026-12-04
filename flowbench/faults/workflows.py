"""Probe workflow definitions used by the fault experiments.

These are deliberately tiny: each one isolates a single property of the queue
deployment. They are **not** the benchmark workload and must never be reported
as one.

``PROBE_VERSION`` is part of every workflow name. Change it whenever a
definition changes, so a stale workflow cannot be silently reused and make a
new experiment look like an old one.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any

PROBE_VERSION = "v1"
SINK_CREDENTIAL_ID = "fbprobe-pg"
SINK_CREDENTIAL_NAME = "fbprobe-pg"
HOLD_SECONDS = 20


class ProbeKind(StrEnum):
    """The four probe shapes."""

    FAST = "fast"
    SINK = "sink"
    HOLD = "hold"
    SINK_HOLD = "sink-hold"


def probe_name(kind: ProbeKind) -> str:
    return f"fbprobe-{kind.value}-{PROBE_VERSION}"


def probe_path(kind: ProbeKind) -> str:
    return probe_name(kind)


def _webhook_node(path: str) -> dict[str, Any]:
    return {
        "parameters": {
            "httpMethod": "POST",
            "path": path,
            "responseMode": "onReceived",
            "options": {},
        },
        "id": "aaaaaaaa-0000-4000-8000-000000000001",
        "name": "Webhook",
        "type": "n8n-nodes-base.webhook",
        "typeVersion": 2,
        "position": [0, 0],
        "webhookId": path,
    }


def _sink_node() -> dict[str, Any]:
    return {
        "parameters": {
            "operation": "executeQuery",
            "query": (
                "INSERT INTO probe.side_effect_attempt (event_id) VALUES "
                "('{{ $json.body.event_id }}') RETURNING id"
            ),
            "options": {},
        },
        "id": "aaaaaaaa-0000-4000-8000-000000000002",
        "name": "Sink",
        "type": "n8n-nodes-base.postgres",
        "typeVersion": 2.9,
        "position": [220, 0],
        "credentials": {"postgres": {"id": SINK_CREDENTIAL_ID, "name": SINK_CREDENTIAL_NAME}},
    }


def _hold_node(seconds: int) -> dict[str, Any]:
    return {
        "parameters": {
            "jsCode": (
                f"await new Promise((resolve) => setTimeout(resolve, {seconds * 1000}));\n"
                "return [{ json: { held: true } }];"
            )
        },
        "id": "aaaaaaaa-0000-4000-8000-000000000003",
        "name": "Hold",
        "type": "n8n-nodes-base.code",
        "typeVersion": 2,
        "position": [440, 0],
    }


def _noop_node() -> dict[str, Any]:
    return {
        "parameters": {},
        "id": "aaaaaaaa-0000-4000-8000-000000000004",
        "name": "Done",
        "type": "n8n-nodes-base.noOp",
        "typeVersion": 1,
        "position": [660, 0],
    }


def definition(kind: ProbeKind, *, hold_seconds: int = HOLD_SECONDS) -> list[dict[str, Any]]:
    """Build the import payload for one probe kind."""

    path = probe_path(kind)
    nodes: list[dict[str, Any]] = [_webhook_node(path)]
    connections: dict[str, Any] = {}
    previous = "Webhook"

    if kind in {ProbeKind.SINK, ProbeKind.SINK_HOLD}:
        nodes.append(_sink_node())
        connections[previous] = {"main": [[{"node": "Sink", "type": "main", "index": 0}]]}
        previous = "Sink"

    if kind in {ProbeKind.HOLD, ProbeKind.SINK_HOLD}:
        nodes.append(_hold_node(hold_seconds))
        connections[previous] = {"main": [[{"node": "Hold", "type": "main", "index": 0}]]}
        previous = "Hold"

    nodes.append(_noop_node())
    connections[previous] = {"main": [[{"node": "Done", "type": "main", "index": 0}]]}

    return [
        {
            "name": probe_name(kind),
            "nodes": nodes,
            "connections": connections,
            "settings": {"executionOrder": "v1"},
            "active": False,
        }
    ]
