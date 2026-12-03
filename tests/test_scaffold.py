"""Scaffolding smoke tests."""

from __future__ import annotations

from flowbench import __version__


def test_package_version_is_exposed() -> None:
    assert __version__ == "0.1.0"
