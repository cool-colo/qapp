from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field
from datetime import date
from types import MappingProxyType
from typing import Mapping
from typing import Any

from nautilus_trader.model.enums import MarketStatusAction


@dataclass(frozen=True)
class ModelTargetInstrumentContext:
    """Inputs for one instrument within a planning snapshot."""

    price: float | None = None
    open_price: float | None = None
    previous_close: float | None = None
    market_status: MarketStatusAction | None = None
    price_source: str | None = None
    price_ts_event: int | None = None
    auction_virtual_match_quantity: int | None = None


@dataclass(frozen=True)
class ModelTargetPlanningContext:
    """One immutable set of inputs for a planning attempt, independent of triggers."""

    trading_date: date
    stage: str
    instruments: Mapping[str, ModelTargetInstrumentContext]
    ts_init: int | None = None

    def __post_init__(self) -> None:
        if self.stage not in {"opening_auction", "pre_open", "continuous"}:
            raise ValueError(f"Unknown planning stage: {self.stage}")
        object.__setattr__(self, "instruments", MappingProxyType(dict(self.instruments)))


@dataclass(frozen=True)
class TargetContext:
    price: float | None = None
    price_source: str | None = None
    price_ts_event: int | None = None
    price_ts_init: int | None = None
    prediction_rank: int | None = None
    score: float | None = None
    expected_return: float | None = None
    current_qty: int | None = None
    recent_target_date: date | None = None
    recent_holding_days: int | None = None
    market_status: MarketStatusAction | None = None
    planning_stage: str | None = None


@dataclass(frozen=True)
class TargetInfo:
    stock_code: str
    weight: float | None
    quantity: int | None
    target_context: TargetContext
    target_version: str | None
    instrument_id: str
    is_locked: bool | None


@dataclass(frozen=True)
class ModelTargetPlan:
    trading_date: date
    signal_date: date | None
    targets: list[TargetInfo]
    reason: str
    request_id: str | None = None
    total_asset: float | None = None  # raw total asset
    investable_asset: float | None = None  # total asset net of trading buffer
    persistable: bool = True
    degraded_reason: str | None = None
    parent_version: str | None = None


@dataclass(frozen=True)
class ModelTargetCandidate:
    instrument_id: str
    stock_code: str
    score: float
    open_price: float | None = None  # sizing reference; provenance is recorded on the plan
    expected_return: float | None = None
    rank: int | None = None  # original prediction rank (score-desc, 1-based)
    can_buy: bool = True
    can_sell: bool = True


@dataclass(frozen=True)
class ForcedExit:
    reason: str
    target_quantity: int


@dataclass(frozen=True)
class CurrentHolding:
    """
    A currently-held position sent to the risk manager as ``current_weights``.

    ``recent_target_date`` is the internal name for the most recent date this stock
    carried a positive target (last ``target_qty > 0`` in live, or the entry date in
    backtests). It is serialized on the wire as ``recent_buy_date``.
    """

    instrument_id: str
    stock_code: str
    quantity: int
    price: float  # current price, defaults to today's open
    recent_target_date: date | None = None
    recent_holding_days: int = 0
    can_buy: bool = True
    can_sell: bool = True
    rank: int | None = None  # original prediction rank on signal_date; None if not ranked today


@dataclass(frozen=False)
class ModelTargetPlanningRequest:
    trading_date: date
    signal_date: date | None
    active_instrument_ids: list[str]
    candidates: list[ModelTargetCandidate]
    current_holdings: list[CurrentHolding]
    target_cash_buffer_percent: float
    max_position_percent: float
    total_asset: float | None = None  # raw total asset
    investable_asset: float | None = None  # total asset net of trading buffer (sizing basis)
    open_prices: dict[str, float] = field(default_factory=dict)  # instrument_id -> price
    account_id: str | None = None
    auction_virtual_match_quantities: dict[str, int] | None = None


class ModelTargetPlanner:
    def plan(self, request: ModelTargetPlanningRequest) -> ModelTargetPlan:
        raise NotImplementedError


def normalize_stock_code(value: Any) -> str:
    return str(value or "").strip().upper()
