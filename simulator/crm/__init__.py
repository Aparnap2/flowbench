"""Stateful CRM simulator package (task 3.2)."""

from __future__ import annotations

from simulator.crm.app import create_app
from simulator.crm.service import AcceptedRow, Decision, decide

__all__ = ["AcceptedRow", "Decision", "create_app", "decide"]
