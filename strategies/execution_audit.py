"""Immutable observations handed to live audit infrastructure."""
from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping


@dataclass(frozen=True)
class OrderAuditObservation:
    trading_date: date
    time_ns: int
    target_version: str | None
    signal_date: date | None
    phase: str
    side: str
    status: str
    reason: str | None
    context: Mapping[str, Any]
    convergence_id: str | None = None
