"""Small helpers for human-readable CLI output.

Library and application code must use the structured logger
(:mod:`flowbench.logging`). Command-line entry points legitimately print
human-facing text to stdout/stderr, and this module keeps that output out of
``print()`` so a single lint rule can enforce "no bare print" everywhere.
"""

from __future__ import annotations

import sys
from typing import TextIO


def _write(stream: TextIO, values: tuple[object, ...], sep: str, end: str) -> None:
    stream.write(sep.join(str(value) for value in values) + end)


def out(*values: object, sep: str = " ", end: str = "\n") -> None:
    """Write human-facing text to stdout (never to a log stream)."""

    _write(sys.stdout, values, sep, end)


def err(*values: object, sep: str = " ", end: str = "\n") -> None:
    """Write human-facing text to stderr."""

    _write(sys.stderr, values, sep, end)
