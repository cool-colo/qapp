from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import time
from decimal import Decimal
from typing import Any

AUCTION_PARTICIPATION_BANDS = (Decimal(".01"), Decimal(".10"), Decimal("1"))
AUCTION_PARTICIPATION_DEFAULT_BPS = (300.0, 100.0, 70.0, 20.0)


def auction_participation_band(quantity: Decimal, virtual_qty: Decimal) -> int:
    return sum(quantity > virtual_qty * upper for upper in AUCTION_PARTICIPATION_BANDS)


def auction_limit_price(reference: float, tick: float, offset_bps: float, *,
                        buy: bool, lower: float, upper: float) -> float:
    offset = max(reference * offset_bps / 10000, tick)
    return min(upper, max(lower, reference + offset if buy else reference - offset))


def auction_time(value: str) -> time:
    try:
        return time.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid auction time: {value!r}") from exc


def validate_auction_config(config: Any) -> None:
    start = auction_time(config.auction_start_time)
    execution = auction_time(config.auction_execution_time)
    cutoff = auction_time(config.auction_submit_cutoff)
    if not time(9, 15) <= start < execution < cutoff <= time(15, 0):
        raise ValueError("Auction times must satisfy 09:15 <= start < execution < cutoff <= 15:00")
    for name, value in (
        ("auction_buy_offset_bps", config.auction_buy_offset_bps),
        ("auction_sell_offset_bps", config.auction_sell_offset_bps),
        ("auction_commission_rate", config.auction_commission_rate),
        ("auction_minimum_fee", config.auction_minimum_fee),
        ("auction_min_buy_notional", config.auction_min_buy_notional),
        ("auction_min_partial_sell_notional", config.auction_min_partial_sell_notional),
    ):
        if not math.isfinite(float(value)) or float(value) < 0:
            raise ValueError(f"{name} must be finite and non-negative")
    if config.auction_commission_rate >= 1:
        raise ValueError("auction_commission_rate must be less than 1")
    bands = config.auction_participation_bps
    if bands and len(bands) != 4:
        raise ValueError("auction_participation_bps must be empty or contain four offsets")
    for index, value in enumerate(bands):
        if (isinstance(value, bool) or not isinstance(value, (int, float, Decimal))
                or not math.isfinite(value) or value < 0):
            raise ValueError(f"auction_participation_bps[{index}] must be a finite non-negative number")


@dataclass(frozen=True)
class AuctionReference:
    price: float
    ts_event: int | None
    ts_init: int
    source: str = "auction_indicative"
    virtual_qty: Decimal | None = None
