from dataclasses import dataclass, field
from datetime import date
from types import MappingProxyType
from typing import Mapping

from nautilus_trader.model.identifiers import InstrumentId


CLIENT_QUANTITY_MODEL = "topn_openauction_qtylimits_client_g"


@dataclass(frozen=True)
class AuctionQuantitySnapshot:
    trading_date: date
    request_id: str
    snapshot_ts_ns: int
    quantities: Mapping[str, int]

    @classmethod
    def from_inputs(cls, day: date, request_id: str, inputs: dict) -> "AuctionQuantitySnapshot":
        context = inputs["context"]
        request = inputs["request"]
        timestamp = context["ts_init"]
        submitted = request["auction_virtual_match_quantities"]
        if (inputs["auction_quantity_snapshot_model"] != CLIENT_QUANTITY_MODEL
                or context["stage"] != "opening_auction" or not request_id
                or context["trading_date"] != day.isoformat() or request["trading_date"] != day.isoformat()
                or type(timestamp) is not int or timestamp <= 0
                or not isinstance(submitted, dict) or not submitted or not context["instruments"]):
            raise ValueError("Invalid opening auction quantity snapshot")
        quantities = {}
        for instrument_id, values in context["instruments"].items():
            quantity = values["auction_virtual_match_quantity"]
            if quantity is not None:
                code = InstrumentId.from_str(instrument_id).symbol.value.upper()
                quantities[code] = quantity
        quantities.update(submitted)
        if any(not code or type(value) is not int or value < 0 for code, value in quantities.items()):
            raise ValueError("Invalid opening auction share quantity")
        return cls(day, request_id, timestamp, MappingProxyType(quantities))


@dataclass
class AuctionSessionState:
    quantity_snapshot: AuctionQuantitySnapshot | None = None
    frozen_dates: set[date] = field(default_factory=set)
    failed_dates: dict[date, str] = field(default_factory=dict)
    execution_ready_dates: set[date] = field(default_factory=set)
    ranks: dict[str, int] = field(default_factory=dict)

    def fail(self, day, reason):
        self.failed_dates[day] = reason
