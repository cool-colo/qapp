from __future__ import annotations

from strategies.tick_snapshot import TickSnapshot, _OPEN_INT_TO_MARKET_STATUS

import asyncio
import inspect
import json
import math
import random
import threading
import time
import uuid
from collections import deque
from concurrent.futures import Future as ConcurrentFuture
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import date
from datetime import time as clock_time
from datetime import timedelta
from decimal import Decimal
from decimal import ROUND_FLOOR
from functools import lru_cache
from typing import Any
from typing import Callable
from typing import Mapping
from typing import Sequence

import pandas as pd

from nautilus_trader.config import StrategyConfig
from nautilus_trader.common.enums import LogColor
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import OrderBookDepth10
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import MarketStatusAction
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.events import OrderAccepted
from nautilus_trader.model.events import OrderExpired
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.objects import Price
from nautilus_trader.trading.strategy import Strategy

from strategies.async_scheduling import AsyncAwaitableScheduler
from strategies.execution_audit import OrderAuditObservation
from strategies.execution_timing import ConvergenceEvent
from strategies.execution_timing import ConvergenceTiming
from strategies.execution_timing import ExecutionTiming
from strategies.cancellation import A_SHARE_CANCEL_WINDOWS
from strategies.cancellation import cancel_window_index
from strategies.cancellation import validate_cancel_config
from strategies.opening_auction import AuctionReference
from strategies.opening_auction import AUCTION_PARTICIPATION_BANDS
from strategies.opening_auction import auction_limit_price
from strategies.opening_auction import auction_participation_band
from strategies.opening_auction import auction_time
from strategies.opening_auction import validate_auction_config
from strategies.convergence import ConvergenceTrigger
from strategies.execution_reconciliation import ExecutionStateReconciler
from strategies.execution_reconciliation import is_reconciliation_fill
from strategies.execution_reconciliation import is_reconciliation_order
from strategies.replan_triggers import price_limit_state
from strategies.order_splitter import LimitOrderQuantityRules
from strategies.order_splitter import AuctionAllocation
from strategies.order_splitter import AuctionOrderSplitter
from strategies.order_splitter import NotionalOrderSplitter
from strategies.order_splitter.auction_order_splitter import AuctionSellAllocator, AuctionSellCandidate
from strategies.pricing import PriceContext
from strategies.pricing import SameSideBestBuyPriceStrategy
from strategies.pricing import SameSideBestSellPriceStrategy
from strategies.trading_control import TradingController
from trading_orchestration.adapters.formal_target_adapter import formal_target_from_plan
from trading_orchestration.contexts.trading_state import TradingState
from trading_orchestration.contexts.target_state_owner import TargetStateOwner

# QMT repurposes the full-tick ``open_int`` field as a real-time market-status code
# (the ISO-10383-style trading-phase state machine). Map each known code to a
# nautilus ``MarketStatusAction``. Codes not in this table (0/10/21 未知/异常, or any
# other int) map to ``MarketStatusAction.NONE``; a non-int / missing value maps to
# Python ``None`` (status unknown). Only code 1 (停牌) is treated as SUSPEND.


_DEPTH_EVENT_PROBE_CUTOFF = pd.Timestamp("09:35").time()
_ORDER_BOOK_DEPTH_FULL_LOG_WINDOWS = "09:20-09:35,14:55-15:05"
_PREOPEN_LATENCY_EVENT_START = pd.Timestamp("09:25").time()
_PREOPEN_LATENCY_EVENT_END = pd.Timestamp("09:30").time()
_A_SHARE_SHARES_PER_LOT = 100.0


@lru_cache(maxsize=128)
def _parsed_time_windows(windows: str) -> tuple[tuple[int, clock_time, clock_time], ...]:
    parsed = []
    for index, session in enumerate(windows.split(",")):
        session = session.strip()
        if not session or "-" not in session:
            continue
        open_str, close_str = session.split("-", 1)
        try:
            open_t = pd.Timestamp(open_str.strip()).time()
            close_t = pd.Timestamp(close_str.strip()).time()
        except Exception:
            continue
        parsed.append((index, open_t, close_t))
    return tuple(parsed)


@dataclass(frozen=True)
class DepthBookSnapshot:
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    ts_event: int
    ts_init: int
    observed_ns: int | None = None
    observed_monotonic_ns: int | None = None
    source: str = "depth"
    indicative_price_without_volume: float | None = None

    @property
    def best_bid(self) -> float | None:
        return self.bids[0][0] if self.bids else None

    @property
    def best_ask(self) -> float | None:
        return self.asks[0][0] if self.asks else None


@dataclass(frozen=True)
class PreopenLatencySample:
    trade_date: date
    source: str
    instrument_id: str
    ts_event_ns: int
    ts_init_ns: int
    observed_ns: int
    event_to_init_ms: int
    init_to_observed_ms: int
    applied_advance_ms: int
    fixed_advance_ms: int
    scheduled_ts_ns: int

    @property
    def total_advance_ms(self) -> int:
        return self.applied_advance_ms + self.fixed_advance_ms


@dataclass(frozen=True)
class TargetQuantityTargetEvent:
    target_id: str
    target_date: date
    execute_date: date
    instrument_id: str
    target_qty: Decimal
    current_qty: Decimal | None
    delta_qty: Decimal | None
    reason: str
    extra: dict[str, Any]


@dataclass(frozen=True)
class TargetQuantityOrderEvent:
    order_id: str
    trading_date: date
    instrument_id: str
    side: str
    quantity: int
    target_qty: Decimal
    status: str
    reason: str | None
    extra: dict[str, Any]


@dataclass(frozen=True)
class OrderDecisionEvent:
    """One append-only strategy decision, independent of broker lifecycle facts."""

    decision_id: str
    trading_date: date
    decision_ns: int
    intent_id: str
    decision_type: str
    decision_status: str
    reason_code: str
    instrument_id: str
    parent_decision_id: str | None = None
    order_chain_id: str | None = None
    client_order_id: str | None = None
    trigger_client_order_id: str | None = None
    side: str | None = None
    signal_date: date | None = None
    target_version: str | None = None
    target_qty: Decimal | None = None
    current_qty: Decimal | None = None
    delta_qty: Decimal | None = None
    order_qty: Decimal | None = None
    order_price: Decimal | None = None
    policy_name: str | None = None
    context_version: int = 1
    context: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OrderDecisionLineage:
    intent_id: str
    order_chain_id: str
    client_order_id: str
    instrument_id: str
    side: OrderSide


@dataclass(frozen=True)
class IntentContext:
    instrument_id: str
    target_qty: Decimal
    current_qty: Decimal
    delta_qty: Decimal
    price_context: PriceContext | None
    pricer_class: str | None
    intent_id: str
    details: dict[str, Any] = field(default_factory=dict)

    def record(self, **details: Any) -> None:
        for key, value in details.items():
            if value is not None:
                self.details[key] = value

    def snapshot(self) -> dict[str, Any]:
        result = {
            "instrument_id": self.instrument_id,
            "target_qty": self.target_qty,
            "current_qty": self.current_qty,
            "delta_qty": self.delta_qty,
            "pricer_class": self.pricer_class,
            "intent_id": self.intent_id,
            "price_context": self._price_context_snapshot(),
        }
        result.update(self.details)
        return result

    def log_text(self) -> str:
        return self._format_value(self.snapshot())

    def _price_context_snapshot(self) -> dict[str, Any] | None:
        ctx = self.price_context
        if ctx is None:
            return None
        return {
            "instrument_id": str(ctx.instrument_id),
            "side": ctx.side.name,
            "open_price": ctx.open_price,
            "last_close": ctx.last_close,
            "tick": ctx.tick,
            "quantity": ctx.quantity,
            "cancel_count": ctx.cancel_count,
            "best_bid": ctx.best_bid,
            "best_ask": ctx.best_ask,
            "ts_event": ctx.ts_event,
            "ts_init": ctx.ts_init,
            "observed_ns": ctx.observed_ns,
            "captured_ns": ctx.captured_ns,
            "book_source": ctx.book_source,
            "observed_to_capture_ns": ctx.observed_to_capture_ns,
            "bids": ctx.bids,
            "asks": ctx.asks,
            "price_return_bps": ctx.price_return_bps,
            "volume_confirmation": ctx.volume_confirmation,
            "book_imbalance": ctx.book_imbalance,
            "confirmation_score": ctx.confirmation_score,
            "trend_bps": ctx.trend_bps,
            "trend_severity": ctx.trend_severity,
            "price_trend_effect_enabled": ctx.price_trend_effect_enabled,
            "timeout_multiplier": ctx.timeout_multiplier,
            "offset_multiplier": ctx.offset_multiplier,
        }

    @classmethod
    def _format_value(cls, value: Any) -> str:
        if isinstance(value, dict):
            return "{" + ", ".join(
                f"{key}={cls._format_value(item)}"
                for key, item in sorted(value.items())
            ) + "}"
        if isinstance(value, list):
            return "[" + ", ".join(cls._format_value(item) for item in value) + "]"
        if isinstance(value, tuple):
            return "(" + ", ".join(cls._format_value(item) for item in value) + ")"
        return str(value)


@dataclass(frozen=True)
class TargetOrderIntent:
    instrument_id: InstrumentId
    instrument: Any
    side: OrderSide
    quantity: Decimal
    price: Any
    context: IntentContext
    replacement: OrderDecisionLineage | None = None


@dataclass(frozen=True)
class TodayFillSnapshot:
    buy_qty: Decimal
    sell_qty: Decimal
    fill_count: int
    latest_ts_event: int


@dataclass
class OrderQuoteState:
    """Market-data state used to price and later consider canceling one order."""

    source_ts_event: int | None
    source_ts_init: int | None
    source_same_side_best: Decimal | None
    mismatch_since_ns: int | None = None
    recovered: bool = False
    last_decision_state: str | None = None


@dataclass(frozen=True)
class OrderFillStats:
    filled_notional: Decimal = Decimal("0")
    latest_fill_ts_init: int | None = None
    event_filled_qty: Decimal = Decimal("0")
    order_filled_qty: Decimal | None = None
    history_complete: bool = True
    history_error: str | None = None


@dataclass(frozen=True)
class PriceTrendSample:
    ts_ns: int
    price: float
    volume: int | None


@dataclass(frozen=True)
class ExecutionTrend:
    price_return_bps: float = 0.0
    volume_confirmation: float | None = None
    book_imbalance: float | None = None
    confirmation_score: float = 0.0
    trend_bps: float = 0.0
    severity: float = 0.0
    timeout_multiplier: float = 1.0
    offset_multiplier: float = 1.0




class TargetQuantityStrategyConfig(StrategyConfig, kw_only=True, frozen=True):
    instrument_ids: list[InstrumentId]
    bar_types: dict[str, BarType]
    initial_cash: Decimal = Decimal("1000000")
    timezone_name: str = "Asia/Shanghai"
    trading_windows: str = "09:29-11:30,13:00-14:55"
    exchange_trading_windows: str = "09:30-11:30,13:00-14:55"
    execution_windows: str = "14:30-14:55"
    exchange_execution_windows: str = "14:30-14:55"
    cancel_windows: str = "09:30-11:30,13:00-14:57"
    exchange_cancel_windows: str = "09:30-11:30,13:00-14:57"
    stop_time: str | None = "14:55"
    initial_last_closes: dict[str, float] | None = None
    resubmit_check_interval_secs: float = 0.5
    submission_book_max_age_secs: float = 4.0
    cancel_book_max_age_secs: float = 4.0
    same_side_price_improvement_threshold: Decimal = Decimal("20")
    price_mismatch_cancel_delay_secs: float = 30.0
    partial_fill_cancel_grace_secs: float = 300.0
    partial_fill_notional_threshold: Decimal = Decimal("30000")
    small_leaves_notional_threshold: Decimal = Decimal("20000")
    # A broker sellable-position denial that lands shortly after this strategy
    # cancels its own sell for the same instrument is treated as a transient
    # freeze-release race (the broker has not yet released the shares frozen by
    # the just-canceled order) rather than day-long sellable exhaustion, so the
    # periodic convergence retries instead of latching the instrument out.
    sellable_denial_retry_window_secs: float = 30.0
    # A venue can acknowledge our cancel and then still fill the *same* order a few
    # ms later (a cancel/fill race). Convergence triggered by OrderCanceled is
    # therefore deferred onto the node event loop and delayed by this many seconds,
    # so a racing OrderFilled is dispatched and applied to net_position before we
    # recompute the buy/sell delta — otherwise we re-submit a replacement order and
    # over-trade. Set to 0 to skip the delay (still deferred onto the loop).
    cancel_reconverge_delay_secs: float = 0.1
    cash_buffer_percent: float = 0.01
    target_cash_buffer_percent: float = 0.05
    price_trend_effect_enabled: bool = True
    price_trend_window_secs: float = 10.0
    price_trend_threshold_bps: float = 20.0
    price_trend_max_bps: float = 40.0
    price_trend_confirmation_strength: float = 0.5
    price_trend_book_max_age_secs: float = 2.0
    price_trend_min_timeout_multiplier: float = 0.3
    price_trend_max_offset_multiplier: float = 3.0
    exit_non_targets: bool = True
    limit_stop_mode: str = "freeze_symbol"
    order_slice_notional: Decimal = Decimal("300000")
    continuous_buy_min_notional: Decimal = Decimal("10000")
    require_account_cash: bool = True
    trade_tick_log_sample_rate: float = 0.0
    order_book_depth_log_sample_rate: float = 0.0
    subscribe_bars: bool = True
    subscribe_quote_ticks: bool = True
    subscribe_trade_ticks: bool = True
    quote_tick_window_probe_instrument_ids: tuple[InstrumentId, ...] = ()
    subscribe_order_book_depth: bool = False
    preopen_latency_execution_enabled: bool = False
    preopen_latency_max_advance_ms: int = 3000
    preopen_latency_fixed_advance_ms: int = 50
    # Opening call auction; independent of continuous execution windows.
    auction_enabled: bool = True
    auction_start_time: str = "09:24:01"
    auction_execution_time: str = "09:24:58"
    auction_submit_cutoff: str = "09:25:00"
    auction_buy_offset_bps: float = 80.0
    auction_sell_offset_bps: float = 50.0
    auction_participation_bps: tuple[float, ...] = ()
    auction_depth_quantity_multiplier: int = 100  # Live depth sizes are in lots.
    auction_commission_rate: float = 0.000085
    auction_minimum_fee: float = 5.0
    auction_min_buy_notional: Decimal = Decimal("10000")
    auction_min_partial_sell_notional: Decimal = Decimal("10000")

    full_tick_refresh_secs: float = 1.0
    full_tick_prefetch_time: str | None = "09:27"
    # Whole-market (京沪深A) full-tick snapshot cadence. Intraday it is kept only in
    # memory (latest-wins, mirroring ``_market_status``); the recorder persists the
    # final snapshot once after market close. Fetched once at startup, at
    # ``whole_market_full_tick_time`` daily, then every ``..._interval_secs`` while
    # the whole-market refresh window is open. A final refresh runs after trading
    # stops and before the recorder exports.
    whole_market_full_tick_enabled: bool = True
    whole_market_full_tick_time: str | None = "09:26"
    whole_market_full_tick_interval_secs: float = 600.0
    whole_market_refresh_windows: str = "09:26-11:30,13:00-15:00"
    whole_market_final_refresh_time: str | None = "15:01"


class TargetQuantityStrategy(TargetStateOwner, Strategy):
    """
    Nautilus-first target-quantity executor.

    Subclasses or external controllers provide per-instrument target share counts
    (固定目标股数). This class owns the account-aware convergence loop: exits,
    cash-gated buys, stale-order cancel/resubmit, symbol freezes, and achievement
    checks. Sizing is a direct share-count delta (target_qty - current_qty); no
    weights are consulted.
    """

    _UP_LIMIT_KEYS = ("UpStopPrice", "up_stop_price", "high_limit", "up_limit", "limit_up", "\u6da8\u505c\u4ef7")
    _DOWN_LIMIT_KEYS = (
        "DownStopPrice",
        "down_stop_price",
        "low_limit",
        "down_limit",
        "limit_down",
        "\u8dcc\u505c\u4ef7",
    )
    _FULL_TICK_REFRESH_TIMER = "TARGET-WEIGHT-FULL-TICK-REFRESH"
    _FULL_TICK_PREFETCH_ALERT = "TARGET-WEIGHT-FULL-TICK-PREFETCH"
    _PREOPEN_LATENCY_ALERT = "TARGET-WEIGHT-PREOPEN-LATENCY"
    _TERMINAL_ORDER_STATUSES = {
        OrderStatus.DENIED,
        OrderStatus.REJECTED,
        OrderStatus.CANCELED,
        OrderStatus.EXPIRED,
        OrderStatus.FILLED,
    }

    def __init__(self, config: TargetQuantityStrategyConfig) -> None:
        self.trading_state = TradingState()
        super().__init__(config)
        validate_cancel_config(config)
        validate_auction_config(config)
        self._auction_references: dict[str, AuctionReference] = {}
        self._auction_attempted: set[str] = set()
        self._auction_execution_active = False
        self._auction_exposure_tolerance: Decimal | None = None
        from trading_orchestration.contexts.auction_session import AuctionSessionState
        self.auction_session = AuctionSessionState()
        self._auction_order_splitter = AuctionOrderSplitter(
            Decimal(str(config.auction_commission_rate)), Decimal(str(config.auction_minimum_fee)),
        )
        self._auction_budget: Decimal | None = None
        self._auction_committed_cost = Decimal("0")
        self._auction_buy_committed_notional = Decimal("0")
        self._auction_sell_allocator = AuctionSellAllocator(config.auction_min_partial_sell_notional)
        self._validate_price_trend_config(config)
        self._validate_execution_config(config)
        if int(config.preopen_latency_max_advance_ms) < 0:
            raise ValueError("preopen_latency_max_advance_ms must be non-negative")
        if int(config.preopen_latency_fixed_advance_ms) < 0:
            raise ValueError("preopen_latency_fixed_advance_ms must be non-negative")
        self._instrument_ids = list(config.instrument_ids)
        self._bar_types = {str(key): value for key, value in config.bar_types.items()}
        self._last_close = normalize_initial_last_closes(config.initial_last_closes)
        # Per-instrument target share count (固定目标股数). ``0`` is a valid target
        # (liquidate / hold-none) and is retained. This is the sole sizing input:
        # each cycle converges current_qty -> target_qty. No weights are consulted.
        self._target_quantities: dict[str, Decimal] = {}
        self._target_date: date | None = None
        self._target_reason = "target_quantity"
        self._target_version = ""
        self._target_signal_date: date | None = None
        self._achieved_versions: set[str] = set()
        self._frozen_instruments: dict[str, str] = {}
        self._deferred_buys: dict[str, Decimal] = {}
        self._converge_lock = threading.Lock()
        self._execution_timing = ExecutionTiming(lambda: int(self.clock.timestamp_ns()))
        self._execution_audit_sink: Callable[[list[OrderAuditObservation]], None] | None = None
        self._quote_observations: dict[str, tuple[int, int, int, int]] = {}
        self._rejected_order_ids: set[str] = set()
        self._insufficient_funds: set[str] = set()
        # Set in on_start; guards against reconciliation-replayed historical events
        # latching live cash-backoff state. -1 means "not yet started" (treat all
        # events as live) so behaviour is unchanged before on_start runs.
        self._startup_ts_ns: int = -1
        self._order_target_versions: dict[str, str] = {}
        self._order_signal_dates: dict[str, date] = {}
        self._order_intent_contexts: dict[str, IntentContext] = {}
        self._execution_intent_ids: dict[tuple[str, str], str] = {}
        self._order_decision_lineages: dict[str, OrderDecisionLineage] = {}
        self._pending_replacements: dict[str, OrderDecisionLineage] = {}
        self._order_decision_listeners: list[Callable[[OrderDecisionEvent], None]] = []
        self._order_splitter = NotionalOrderSplitter(config.order_slice_notional)
        price_improvement_threshold = float(config.same_side_price_improvement_threshold)
        self._buy_pricer = SameSideBestBuyPriceStrategy(
            price_improvement_threshold=price_improvement_threshold,
            logger=self.log,
        )
        self._sell_pricer = SameSideBestSellPriceStrategy(
            price_improvement_threshold=price_improvement_threshold,
            logger=self.log,
        )
        self._order_quote_states: dict[str, OrderQuoteState] = {}
        self._stale_book_warning_ts: dict[str, int] = {}
        # Today's open price per instrument (first bar of the trading date wins).
        self._today_open: dict[str, float] = {}
        # Instruments whose _today_open came from an authoritative source (real
        # bar open or QMT full-tick).
        self._authoritative_open: set[str] = set()
        # Latest normalized full tick per instrument. ``market_status`` on each value
        # is derived from QMT's repurposed ``open_int`` field. Reset daily.
        self._market_status: dict[str, TickSnapshot] = {}
        self._market_status_updated_at_ns: int | None = None
        # True once the first depth-driven convergence of the current trading day
        # has fired (reset per day in _roll_trading_day). Lets the earliest
        # order-book depth callback submit orders as early as possible.
        self._depth_converged_today = False
        self._depth_books: dict[str, DepthBookSnapshot] = {}
        # Before 09:35, trace every ts_event change for one data-bearing depth
        # subscription. This is independent of the general random sample so the
        # pre-open event-time progression can be reconstructed from logs.
        self._depth_event_probe_date: date | None = None
        self._depth_event_probe_instrument_id: str | None = None
        self._depth_event_probe_ts_event: int | None = None
        self._price_trend_samples: dict[str, deque[PriceTrendSample]] = {}
        self._subscribed_order_book_depth_instruments: set[str] = set()
        self._sleep = time.sleep
        self._trading_day: date | None = None
        # Latest quote tick event timestamp. The order gate requires both the
        # local clock and the exchange event timestamp to be inside their
        # configured windows, preventing stale/pre-open quotes from unlocking
        # trading purely because local time has advanced.
        self._last_quote_tick_ts_event: int = 0
        self._last_market_data_ts_event: int = 0
        self._quote_tick_window_probe_ids = {
            str(instrument_id)
            for instrument_id in config.quote_tick_window_probe_instrument_ids
        }
        self._subscribed_quote_tick_probe_instruments: set[str] = set()
        self._preopen_latency_sample: PreopenLatencySample | None = None
        self._preopen_latency_persister: Callable[[PreopenLatencySample], None] | None = None
        self._convergence_suspended = False
        # Persistent manual-pause flag, controlled via the live-node control API.
        # When set, ordinary convergence is skipped, but a manual SELL still runs
        # because its typed trigger bypasses the pause without clearing it.
        # Loaded from MySQL at node startup; mutated only by set_trading_paused.
        self._trading_paused = False
        self._replanning_blocked = False
        self._trading_action_lock = threading.RLock()
        self._execution_activity = 0
        self._restored_today_fills: dict[tuple[date, str], dict[str, tuple[OrderSide, Decimal]]] = {}
        self._live_today_fills: dict[tuple[date, str], dict[str, tuple[OrderSide, Decimal]]] = {}
        self._today_fills_loader: Callable[[date], list[dict[str, Any]]] | None = None
        # Persistent guard, controlled via the live-node control API, that freezes
        # automatic target acceptance (daily/hourly refresh, snapshot recorder) so a
        # fresh target map cannot clobber a manual sell in the window between
        # control_apply_targets and control_converge. Orthogonal to
        # _trading_paused: it blocks target *writes*, not convergence, and the manual
        # sell bypasses it (control_apply_targets passes bypass_pause=True).
        self._target_updates_paused = False
        # Standalone manual trading-control state/logic (pause flag + manual sell),
        # driven from the live-node control-server thread via the host primitives.
        self._trading_controller = TradingController(self)
        self._async_scheduler = AsyncAwaitableScheduler()
        self._execution_state_reconciler = ExecutionStateReconciler(
            timezone_name=config.timezone_name,
            async_scheduler=self._async_scheduler,
        )
        self._full_tick_source: Any | None = None
        self._full_tick_prefetch_time: tuple[int, int] | None = self._parse_hh_mm(
            config.full_tick_prefetch_time,
        )
        self._full_tick_task: asyncio.Future[Any] | ConcurrentFuture[Any] | None = None
        from trading_orchestration.services.whole_market_snapshot import WholeMarketSnapshotService
        from trading_orchestration.adapters.market_runtime import NautilusMarketRuntime
        self.market_snapshots = WholeMarketSnapshotService(config, NautilusMarketRuntime(self))
        self._sellable_exhausted: dict[str, date] = {}
        # ts_event (ns) of this strategy's most recent SELL cancel, per instrument.
        # Used to recognise a broker sellable-position denial that races the
        # broker's freeze-release for the just-canceled order (see
        # `_handle_order_not_accepted`).
        self._recent_sell_cancel_ts: dict[str, int] = {}
        # Full-tick fetches (per-universe + whole-market 京沪深A) do a blocking,
        # chunked RPC to the broker. Running that on the timer callback thread (a Rust
        # tokio worker that also delivers order events) stalls the worker. The fetch
        # is framework-independent — only applying the result mutates strategy state —
        # so it runs on this dedicated worker thread and the apply is marshaled back
        # onto the node loop. One shared single worker serializes both fetch kinds;
        # each kind additionally has its own overlap guard. Created in on_start.
        self._fetch_executor: ThreadPoolExecutor | None = None
        self._last_account_sizing_snapshot: str | None = None
        self.target_events: list[TargetQuantityTargetEvent] = []
        self.order_events: list[TargetQuantityOrderEvent] = []
        self.order_decision_events: list[OrderDecisionEvent] = []

    @staticmethod
    def _validate_price_trend_config(config: TargetQuantityStrategyConfig) -> None:
        if float(config.price_trend_window_secs) <= 0:
            raise ValueError("price_trend_window_secs must be positive")
        threshold = float(config.price_trend_threshold_bps)
        maximum = float(config.price_trend_max_bps)
        if threshold < 0:
            raise ValueError("price_trend_threshold_bps must be non-negative")
        if maximum <= threshold:
            raise ValueError("price_trend_max_bps must be greater than price_trend_threshold_bps")
        if not 0.0 <= float(config.price_trend_confirmation_strength) <= 1.0:
            raise ValueError("price_trend_confirmation_strength must be between 0 and 1")
        if float(config.price_trend_book_max_age_secs) < 0:
            raise ValueError("price_trend_book_max_age_secs must be non-negative")
        timeout_multiplier = float(config.price_trend_min_timeout_multiplier)
        if not 0.0 < timeout_multiplier <= 1.0:
            raise ValueError("price_trend_min_timeout_multiplier must be in (0, 1]")
        if float(config.price_trend_max_offset_multiplier) < 1.0:
            raise ValueError("price_trend_max_offset_multiplier must be at least 1")

    @staticmethod
    def _validate_execution_config(config: TargetQuantityStrategyConfig) -> None:
        minimum = Decimal(str(config.continuous_buy_min_notional))
        if not minimum.is_finite() or minimum < 0:
            raise ValueError("continuous_buy_min_notional must be finite and non-negative")
        non_negative = {
            "submission_book_max_age_secs": config.submission_book_max_age_secs,
            "cancel_book_max_age_secs": config.cancel_book_max_age_secs,
            "same_side_price_improvement_threshold": (
                config.same_side_price_improvement_threshold
            ),
            "price_mismatch_cancel_delay_secs": config.price_mismatch_cancel_delay_secs,
            "partial_fill_cancel_grace_secs": config.partial_fill_cancel_grace_secs,
            "partial_fill_notional_threshold": config.partial_fill_notional_threshold,
            "small_leaves_notional_threshold": config.small_leaves_notional_threshold,
        }
        for name, value in non_negative.items():
            if Decimal(str(value)) < 0:
                raise ValueError(f"{name} must be non-negative")

    def configure_pre_open_reconciliation(
        self,
        reconcile: Callable[..., Any],
        reconcile_time: str,
        timeout_secs: float,
        loop: asyncio.AbstractEventLoop | None = None,
        event_reporter: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> None:
        if loop is not None:
            self._async_scheduler.set_loop(loop)
        self._execution_state_reconciler.configure(
            reconcile=reconcile,
            reconcile_time=reconcile_time,
            timeout_secs=timeout_secs,
            event_reporter=event_reporter,
        )

    def configure_full_tick_source(self, fetch_full_tick: Any | None) -> None:
        """
        Inject an async callback returning today's authoritative full-tick snapshot
        as ``{instrument_id_text: {"open": ..., ...}}``. Called at start, at the
        configured pre-open prefetch time, and every ``full_tick_refresh_secs``
        during the trading window. Nautilus has no full-tick data type, so this
        callback reaches the QMT proxy directly (infrastructure plumbing). The
        normalized scalar fields are retained in the strategy's daily tick state.
        """
        self._full_tick_source = fetch_full_tick

    def configure_preopen_latency_persister(
        self,
        persist: Callable[[PreopenLatencySample], None] | None,
    ) -> None:
        """Inject the infrastructure-owned non-blocking sample persistence hook."""
        self._preopen_latency_persister = persist

    def restore_preopen_latency_sample(
        self,
        *,
        trade_date: date,
        source: str,
        instrument_id: str,
        ts_event_ns: int,
        ts_init_ns: int,
        observed_ns: int,
        event_to_init_ms: int,
        init_to_observed_ms: int,
    ) -> bool:
        """Restore an existing same-day probe row before the strategy starts."""
        if trade_date != self._clock_date() or self._preopen_latency_sample is not None:
            return False
        self._preopen_latency_sample = self._build_preopen_latency_sample(
            trade_date=trade_date,
            source=source,
            instrument_id=instrument_id,
            ts_event_ns=ts_event_ns,
            ts_init_ns=ts_init_ns,
            observed_ns=observed_ns,
            event_to_init_ms=event_to_init_ms,
            init_to_observed_ms=init_to_observed_ms,
        )
        return True

    def on_start(self) -> None:
        self._async_scheduler.capture_running_loop()
        # Startup wall-clock. Order rejection/denial events replayed by execution
        # reconciliation on restart carry their original (historical) ts_event; we
        # use this to distinguish them from live rejections so stale insufficient-
        # funds rejections do not latch the live cash-backoff state.
        self._startup_ts_ns = self.clock.timestamp_ns()
        self._execution_state_reconciler.bind_runtime(
            clock=self.clock,
            log=self.log,
        )
        self.log.info(
            f"target-weight executor start: instruments={len(self._instrument_ids)} "
            f"bar_types={len(self._bar_types)} target_version={self._target_version or '<none>'}",
            color=LogColor.BLUE,
        )
        if self._execution_state_reconciler.is_configured:
            self._execution_state_reconciler.schedule_daily()
        if self._instrument_ids:
            self._execution_state_reconciler.subscribe_mass_status(
                venue=self._instrument_ids[0].venue,
                msgbus=self.msgbus,
            )
        if not self._bar_types:
            self.log.warning("target-weight executor has no bar_types configured")
        for bar_type in self._bar_types.values():
            self._subscribe_market_data(bar_type)
        self._subscribe_quote_tick_window_probes()
        self._schedule_preopen_latency_alert()
        interval_secs = float(self.config.resubmit_check_interval_secs)
        if interval_secs > 0:
            self.clock.set_timer(
                name="TARGET-WEIGHT-CONVERGE",
                interval=timedelta(seconds=interval_secs),
                callback=self._on_converge_timer,
                fire_immediately=False,
            )
        if self._fetch_executor is None:
            self._fetch_executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="full-tick-fetch",
            )
        self._start_full_tick_refresh()
        self.market_snapshots.start()

    def on_stop(self) -> None:
        self.market_snapshots.stop()
        executor = self._fetch_executor
        self._fetch_executor = None
        if executor is not None:
            # Do not block on the node/timer thread waiting for an in-flight blocking
            # RPC; let the worker drain on its own.
            executor.shutdown(wait=False)

    def _schedule_fetch(
        self,
        source: Any,
    ) -> ConcurrentFuture[Any] | asyncio.Future[Any] | None:
        """
        Run a full-tick source and return a future for its result.

        A synchronous source (blocking RPC) runs on the dedicated fetch worker so it
        never stalls the node loop or a Rust timer thread; an awaitable source is
        scheduled on the node loop as before. Returns None when neither a worker nor a
        loop is available (fetch cannot be started).
        """
        executor = self._fetch_executor
        if executor is not None:
            # Call the source inside the worker too, so even constructing the request
            # (and any synchronous work before the first await) is off the loop.
            return executor.submit(self._resolve_fetch_source, source)
        # No worker (e.g. never started): fall back to the loop scheduler, which
        # resolves an awaitable on the loop and a sync result inline.
        try:
            result = source()
        except Exception as exc:  # noqa: BLE001 - surfaced via a resolved future
            failed: ConcurrentFuture[Any] = ConcurrentFuture()
            failed.set_exception(exc)
            return failed
        if inspect.isawaitable(result):
            return self._async_scheduler.schedule(result)
        resolved: ConcurrentFuture[Any] = ConcurrentFuture()
        resolved.set_result(result)
        return resolved

    @staticmethod
    def _resolve_fetch_source(source: Any) -> Any:
        """Invoke a fetch source on the worker thread, resolving an awaitable if needed."""
        result = source()
        if inspect.isawaitable(result):

            async def _await() -> Any:
                return await result

            return asyncio.run(_await())
        return result

    def _run_on_loop(self, fn: Callable[[], None]) -> None:
        """
        Run ``fn`` on the node event loop so strategy-state mutation stays single-
        threaded, regardless of which thread invoked this.

        In backtests / tests there is no running node loop; ``schedule`` then resolves
        the wrapping coroutine inline, so ``fn`` still runs (synchronously here).
        """

        async def _invoke() -> None:
            fn()

        self._async_scheduler.schedule(_invoke())

    def _start_full_tick_refresh(self) -> None:

        refresh_secs = float(self.config.full_tick_refresh_secs)
        self.clock.set_timer(
            name=self._FULL_TICK_REFRESH_TIMER,
            interval=timedelta(seconds=refresh_secs),
            callback=self._on_full_tick_refresh_timer,
            fire_immediately=False,
        )
        self._schedule_full_tick_prefetch()
        # Prime the snapshot immediately on start (e.g. mid-session restart) so the
        # first convergence prices against real opens.
        self._run_full_tick_fetch(trigger="start")

    def _schedule_full_tick_prefetch(self) -> None:
        alert_time = self._next_daily_time(self._full_tick_prefetch_time)
        self.clock.set_time_alert(
            name=self._FULL_TICK_PREFETCH_ALERT,
            alert_time=alert_time,
            callback=self._on_full_tick_prefetch_timer,
            override=True,
        )
        self.log.info(
            f"Next full-tick prefetch scheduled for {alert_time.isoformat()} "
            f"({self.config.timezone_name})",
            color=LogColor.BLUE,
        )

    def _on_full_tick_prefetch_timer(self, _event: Any) -> None:
        if self._full_tick_prefetch_time is not None:
            self._schedule_full_tick_prefetch()
        self._run_full_tick_fetch(trigger="prefetch")

    def _on_full_tick_refresh_timer(self, _event: Any) -> None:
        if not self._within_trading_window():
            return
        self._run_full_tick_fetch(trigger="refresh")

    def _run_full_tick_fetch(
        self,
        trigger: str,
        on_complete: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:

        if self._full_tick_task is not None and not self._full_tick_task.done():
            if on_complete is not None:
                self._notify_full_tick_completion(
                    on_complete,
                    "skipped",
                    {"reason": "previous full-tick fetch is still running"},
                )
            return
        task = self._schedule_fetch(self._full_tick_source)
        if task is None:
            self.log.warning(
                f"full-tick fetch failed to start ({trigger}): no executor or loop available",
            )
            if on_complete is not None:
                self._notify_full_tick_completion(
                    on_complete,
                    "failed",
                    {"error": "no executor or loop available"},
                )
            return
        self._full_tick_task = task
        task.add_done_callback(
            lambda t: self._on_full_tick_fetch_done(t, trigger, on_complete),
        )

    def _on_full_tick_fetch_done(
        self,
        task: asyncio.Future[Any],
        trigger: str,
        on_complete: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self._full_tick_task = None
        try:
            result = task.result()
        except Exception as exc:
            self.log.warning(f"full-tick fetch failed ({trigger}): {exc}")
            if on_complete is not None:
                self._notify_full_tick_completion(on_complete, "failed", {"error": str(exc)})
            return
        # The done-callback fires on the fetch worker thread; marshal the state-
        # mutating apply (and the ordered completion notification) back onto the
        # node loop so strategy state stays single-threaded.
        self._run_on_loop(lambda: self._apply_full_tick_and_notify(result, trigger, on_complete))

    def _apply_full_tick_and_notify(
        self,
        result: Any,
        trigger: str,
        on_complete: Callable[[str, dict[str, Any]], None] | None,
    ) -> None:
        self._apply_full_tick(result, trigger)
        valid = isinstance(result, dict) and bool(result)
        if on_complete is not None:
            self._notify_full_tick_completion(
                on_complete,
                "success" if valid else "failed",
                {"instruments": len(result) if isinstance(result, dict) else 0},
            )

    def _notify_full_tick_completion(
        self,
        callback: Callable[[str, dict[str, Any]], None] | None,
        status: str,
        details: dict[str, Any],
    ) -> None:
        if callback is None:
            return
        try:
            callback(status, details)
        except Exception as exc:
            self.log.warning(f"full-tick completion callback failed: {exc}")

    def apply_full_tick_snapshot(self, snapshot: Any, trigger: str) -> None:
        """Apply a full-tick snapshot supplied by live infrastructure."""
        self._apply_full_tick(snapshot, trigger)

    def _apply_full_tick(self, snapshot: Any, trigger: str) -> None:
        """
        Apply an authoritative full-tick snapshot keyed by instrument id. Each
        value is a per-instrument field mapping (e.g. ``{"open": ..., "last_price":
        ..., "open_int": ...}``). The ``open`` field anchors pricing and ``open_int``
        carries QMT's real-time market status; the requested scalar fields are retained
        in ``TickSnapshot`` for persistence and later consumers.
        """
        if not isinstance(snapshot, dict) or not snapshot:
            self.log.warning(f"full-tick snapshot is invalid! ({trigger})")
            return
        sorted_snapshot = sorted(snapshot.items(), key=lambda item: str(item[0]))
        first_tick = sorted_snapshot[0]
        # self.log.info(
        #     f"first full-tick snapshot record ({trigger}): {first_tick!r}",
        #     color=LogColor.BLUE,
        # )
        trading_date = self._clock_date()
        snapshot_ts_ns = self.clock.timestamp_ns()
        updated = 0
        for instrument_id, fields in sorted_snapshot:
            # Store the market status first: a suspended stock has open==0 and would
            # otherwise `continue` on the invalid-open path before status is recorded.
            self._roll_trading_day(trading_date)
            tick = TickSnapshot.from_fields(fields)
            self._market_status[str(instrument_id)] = tick
            self._record_price_trend_sample(str(instrument_id), tick, snapshot_ts_ns)
            # Record the snapshot's last_close (previous session close) before the
            # invalid-open gate: a held name outside today's subscription universe has
            # neither an initial_last_closes seed nor a bar to feed _last_close, so the
            # full tick is its only price source. Storing last_close here lets such a
            # holding still be priced (and thus kept, not dropped) even when today's open
            # is invalid.
            if tick.last_close is not None and tick.last_close > 0:
                self._last_close[str(instrument_id)] = float(tick.last_close)
            if (self.config.auction_enabled
                    and pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
                    < auction_time("09:25")):
                continue
            open_price = self._full_tick_open(fields)
            if open_price is None:
                self.log.warning(f"full-tick snapshot contains invalid open price for {instrument_id} ({trigger})")
                continue
            if self._set_authoritative_open(str(instrument_id), trading_date, open_price):
                updated += 1
        self._market_status_updated_at_ns = snapshot_ts_ns
        self.on_price_snapshot(trading_date)
        if updated:
            self.log.info(
                f"applied authoritative opens from full-tick ({trigger}): "
                f"date={trading_date} count={updated}",
                color=LogColor.BLUE,
            )

    def on_price_snapshot(self, trading_date: date) -> None:
        """Hook after a complete authoritative market snapshot is installed."""

    @staticmethod
    def _market_status_from_open_int(fields: Any) -> MarketStatusAction | None:
        """
        Derive a ``MarketStatusAction`` from a full-tick value's ``open_int`` field.

        Returns ``None`` when the value is missing/unparseable (status unknown), and
        ``MarketStatusAction.NONE`` when it is a valid int with no known mapping.
        """
        raw = fields.get("open_int", fields.get("openInt")) if isinstance(fields, dict) else None
        try:
            code = int(raw)
        except (TypeError, ValueError):
            return None
        return _OPEN_INT_TO_MARKET_STATUS.get(code, MarketStatusAction.NONE)

    def _market_status_for(self, instrument_id: str) -> MarketStatusAction | None:
        """Latest market status for an instrument, or None if unknown."""
        snapshot = self._market_status.get(instrument_id)
        return None if snapshot is None else snapshot.market_status

    def tick_snapshot_for(self, instrument_id: str) -> TickSnapshot | None:
        """Return the latest normalized full tick for ``instrument_id``."""
        return self._market_status.get(instrument_id)

    def market_snapshot_updated_at_ns(self) -> int | None:
        """Return when the latest per-target full-tick batch was applied."""
        return self._market_status_updated_at_ns

    def _is_suspended_status(self, instrument_id: str) -> bool:
        """True when the instrument's latest full-tick status is SUSPEND (停牌)."""
        snapshot = self._market_status.get(instrument_id)
        return (
            snapshot is not None
            and snapshot.market_status == MarketStatusAction.SUSPEND
        )

    @staticmethod
    def _full_tick_open(fields: Any) -> float | None:
        """Extract a positive open price from a full-tick value (mapping or float)."""
        raw = fields.get("open") if isinstance(fields, dict) else fields
        try:
            price = float(raw)
        except (TypeError, ValueError):
            return None
        return price if price > 0 else None

    def _set_authoritative_open(
        self,
        instrument_id: str,
        trading_date: date,
        open_price: float,
    ) -> bool:
        """Set today's open from an authoritative source."""
        if open_price <= 0:
            return False
        self._roll_trading_day(trading_date)
        previous = self._today_open.get(instrument_id)
        self._today_open[instrument_id] = float(open_price)
        self._authoritative_open.add(instrument_id)
        return previous != float(open_price)

    @staticmethod
    def _parse_hh_mm(value: str | None) -> tuple[int, int] | None:
        if not value or not str(value).strip():
            return None
        hh, mm = str(value).strip().split(":")
        return int(hh), int(mm)

    def _next_daily_time(self, hh_mm: tuple[int, int] | None) -> pd.Timestamp:
        if hh_mm is None:
            raise RuntimeError("daily time is not configured")
        tz = self.config.timezone_name
        now = pd.Timestamp(self.clock.utc_now()).tz_convert(tz)
        hh, mm = hh_mm
        target = now.normalize() + pd.Timedelta(hours=hh, minutes=mm)
        if target <= now:
            target = target + pd.Timedelta(days=1)
        return target

    def request_execution_reconcile(self) -> None:
        """
        Trigger an execution-state reconcile using the configured pre-open callback,
        if available. Used to refresh broker-reported sellable quantities
        outside the scheduled pre-open window (e.g. on the periodic refresh timer).
        Live target-model nodes configure this callback during startup.
        """
        self._execution_state_reconciler.run()

    def venue_sellable_quantity(self, instrument_id: str) -> Decimal | None:
        """Return the latest broker-reconciled sellable quantity for an instrument."""
        return self._execution_state_reconciler.venue_sellable_quantity(instrument_id)

    def _awaiting_pre_open_reconcile(self) -> bool:
        """
        True when the strategy-side pre-open (mass-status) reconciliation is configured
        (live path) but has not yet populated the broker sellable map since start.

        Convergence gates on this so it never trades against a restart-rebuilt cache
        that the pre-open reconcile has not yet corrected. In backtests / tests the
        reconciler is never configured, so this is always False and convergence runs
        normally.
        """
        reconciler = self._execution_state_reconciler
        return reconciler.is_configured and not reconciler.has_reconciled_once

    # ------------------------------------------------------------------
    # Manual trading control host primitives
    # ------------------------------------------------------------------
    # These implement the ``TradingControlHost`` protocol so the standalone
    # ``TradingController`` (which owns the pause flag and the manual-sell logic) can
    # drive convergence without reaching into strategy internals. The control server
    # calls the controller, never these directly.
    @property
    def trading_controller(self) -> TradingController:
        """The manual trading-control state/logic for this strategy."""
        return self._trading_controller

    @property
    def control_converge_lock(self) -> threading.Lock:
        return self._converge_lock

    def control_set_paused_flag(self, paused: bool) -> None:
        self._trading_paused = bool(paused)
        # Keep the suspend guard consistent so update_target_quantities' early-return
        # matches the pause state outside the on_bar window handling.
        self._convergence_suspended = self._trading_paused

    def control_set_target_updates_paused_flag(self, paused: bool) -> None:
        self._target_updates_paused = bool(paused)

    def control_target_updates_paused(self) -> bool:
        return self._target_updates_paused

    def control_replanning_blocked(self) -> bool:
        return self._replanning_blocked

    def control_current_targets(self) -> dict[str, Decimal]:
        return dict(self._target_quantities)

    def control_open_long_quantities(self) -> dict[str, Decimal]:
        held: dict[str, Decimal] = {}
        try:
            open_positions = self.cache.positions_open()
        except Exception:
            open_positions = []
        for position in open_positions:
            try:
                if not position.is_long:
                    continue
                iid_text = str(position.instrument_id)
                qty = Decimal(str(position.quantity))
            except Exception:
                continue
            if qty > 0:
                held[iid_text] = qty
        return held

    def control_sellable_quantity(self, instrument_id: str) -> Decimal | None:
        return self.venue_sellable_quantity(instrument_id)

    def control_clock_date(self) -> date:
        return self._clock_date()

    def control_event_date(self, ts_event: int) -> date | None:
        """Exchange-local date for a nanosecond event timestamp (control host)."""
        return self._event_trading_date(ts_event)

    def control_apply_targets(
        self,
        targets: dict[str, Decimal],
        target_date: date,
        reason: str,
    ) -> None:
        self.update_target_quantities(
            targets,
            target_date=target_date,
            reason=reason,
            version=target_version(target_date, targets, reason),
            bypass_pause=True,
            signal_date=None,
        )

    def control_converge(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
    ) -> None:
        self._converge_to_target(current_date=current_date, trigger=trigger)

    def control_log(self, message: str) -> None:
        self.log.info(message, color=LogColor.YELLOW)

    def refresh_target_instruments(
        self,
        instrument_ids: list[InstrumentId],
        bar_types: dict[str, BarType],
        last_closes: dict[str, float] | None = None,
        subscribe_new_bars: bool = True,
        unsubscribe_removed_bars: bool = False,
    ) -> None:
        existing_bar_type_keys = set(self._bar_types)
        refreshed_bar_types = {str(key): value for key, value in bar_types.items()}
        if unsubscribe_removed_bars:
            removable = existing_bar_type_keys.difference(refreshed_bar_types).difference(self._target_quantities)
            for key in sorted(removable):
                if self._current_quantity(InstrumentId.from_str(key)) > 0:
                    continue
                self._unsubscribe_market_data(self._bar_types[key])
                self._bar_types.pop(key, None)
        self._bar_types.update(refreshed_bar_types)
        known_ids = {str(instrument_id): instrument_id for instrument_id in self._instrument_ids}
        for instrument_id in instrument_ids:
            known_ids[str(instrument_id)] = instrument_id
        self._instrument_ids = list(known_ids.values())
        self._last_close.update(normalize_initial_last_closes(last_closes))
        if subscribe_new_bars:
            for key, bar_type in self._bar_types.items():
                if key in existing_bar_type_keys:
                    continue
                try:
                    self.request_instrument(bar_type.instrument_id)
                except Exception as exc:
                    self.log.warning(f"Instrument request failed for {bar_type.instrument_id}: {exc}")
                self._subscribe_market_data(bar_type)

    def _subscribe_market_data(self, bar_type: BarType) -> None:
        if bool(self.config.subscribe_bars):
            self.subscribe_bars(bar_type)
        if bool(self.config.subscribe_quote_ticks):
            self.subscribe_quote_ticks(bar_type.instrument_id)
        if bool(self.config.subscribe_trade_ticks):
            self.subscribe_trade_ticks(bar_type.instrument_id)

    def _subscribe_quote_tick_window_probes(self) -> None:
        for instrument_id_text in sorted(self._quote_tick_window_probe_ids):
            instrument_id = InstrumentId.from_str(instrument_id_text)
            if (
                not bool(self.config.subscribe_quote_ticks)
                and instrument_id_text not in self._subscribed_quote_tick_probe_instruments
            ):
                try:
                    self.subscribe_quote_ticks(instrument_id)
                except Exception as exc:
                    self.log.warning(
                        f"Quote-tick window probe subscribe failed for {instrument_id}: {exc}",
                    )
                else:
                    self._subscribed_quote_tick_probe_instruments.add(instrument_id_text)
            if instrument_id_text not in self._subscribed_order_book_depth_instruments:
                try:
                    self.subscribe_order_book_depth(
                        instrument_id,
                        book_type=BookType.L2_MBP,
                        depth=10,
                    )
                except Exception as exc:
                    self.log.warning(
                        f"Order-book depth window probe subscribe failed for {instrument_id}: {exc}",
                    )
                else:
                    self._subscribed_order_book_depth_instruments.add(instrument_id_text)
        if self._subscribed_quote_tick_probe_instruments:
            self.log.info(
                "Subscribed quote-tick window probes: "
                f"count={len(self._subscribed_quote_tick_probe_instruments)} "
                f"instruments={sorted(self._subscribed_quote_tick_probe_instruments)}",
                color=LogColor.BLUE,
            )
        if self._quote_tick_window_probe_ids:
            subscribed_depth = self._quote_tick_window_probe_ids.intersection(
                self._subscribed_order_book_depth_instruments,
            )
            self.log.info(
                "Subscribed order-book depth window probes: "
                f"count={len(subscribed_depth)} instruments={sorted(subscribed_depth)}",
                color=LogColor.BLUE,
            )

    def _unsubscribe_market_data(self, bar_type: BarType) -> None:
        if bool(self.config.subscribe_bars):
            try:
                self.unsubscribe_bars(bar_type)
            except Exception as exc:
                self.log.warning(f"Bar unsubscribe failed for {bar_type}: {exc}")

    def update_target_quantities(
        self,
        quantities: dict[str | InstrumentId, int | Decimal],
        target_date: date,
        reason: str,
        version: str | None = None,
        bypass_pause: bool = False,
        signal_date: date | None = None,
        bypass_replanning: bool = False,
    ) -> None:
        """
        Accept the day's per-instrument target share counts (固定目标股数).

        Quantity is the sole sizing input: each convergence cycle drives current_qty
        toward target_qty per instrument. ``0`` is a valid target (liquidate / hold
        none) and is retained. Called from the bar/timer path and from the snapshot
        recorder (once per day, after the target is generated or loaded from MySQL on
        restart).

        ``bypass_pause`` is set only by the manual-sell path (control_apply_targets):
        while ``_target_updates_paused`` is set, every other caller (daily/hourly
        refresh, snapshot recorder) early-returns without touching the target map, so
        a fresh target cannot clobber the sell before its forced convergence runs.
        """
        with self._trading_action_lock:
            if self._replanning_blocked and not bypass_replanning:
                self.log.info("target update skipped while replanning")
                return
            if self._target_updates_paused and not bypass_pause:
                self.log.info(
                    f"target update skipped (target_updates_paused) date={target_date} "
                    f"count={len(quantities)} reason={reason}",
                    color=LogColor.YELLOW,
                )
                return
            self._target_signal_date = signal_date
            normalized: dict[str, Decimal] = {}
            for instrument_id, quantity in quantities.items():
                instrument_id_text = str(instrument_id)
                try:
                    value = Decimal(str(quantity))
                except Exception:
                    continue
                if value < 0:
                    continue
                normalized[instrument_id_text] = value
            version_value = version or target_version(target_date, normalized, reason)
            if (
                version_value == self._target_version
                and normalized == self._target_quantities
            ):
                self.log.info(
                    f"target quantities unchanged for version={version_value} date={target_date} "
                    f"count={len(normalized)} reason={reason}",
                    color=LogColor.BLUE,
                )
                return
            self._refresh_order_book_depth_subscriptions(normalized)
            self._target_quantities = dict(sorted(normalized.items()))
            self._target_date = target_date
            self._target_reason = reason
            self._target_version = version_value
            self._frozen_instruments = {}
            self._deferred_buys = {}
            self._insufficient_funds = set()
            self._pending_replacements = {}
            self._achieved_versions.discard(version_value)
            detail = self._target_quantities_log_detail(self._target_quantities)
            self.log.info(
                f"accepted target quantities version={version_value} date={target_date} "
                f"count={len(self._target_quantities)} reason={reason} detail={detail}",
                color=LogColor.BLUE,
            )
        if self._convergence_suspended or self._trading_paused or self._replanning_blocked:
            return
        self._converge_to_target(
            current_date=target_date,
            trigger=ConvergenceTrigger.TARGET_UPDATE,
        )

    def _refresh_order_book_depth_subscriptions(self, quantities: dict[str, Decimal]) -> None:
        subscribed_ids = set(self._subscribed_order_book_depth_instruments)
        desired_ids = (
            set(quantities)
            .union(self._held_instrument_ids())
            .union(self._quote_tick_window_probe_ids)
        )
        removable_ids = subscribed_ids.difference(desired_ids)
        addable_ids = desired_ids.difference(subscribed_ids)
        removed_ids: set[str] = set()
        for instrument_id_text in sorted(removable_ids):
            try:
                self.unsubscribe_order_book_depth(InstrumentId.from_str(instrument_id_text))
            except Exception as exc:
                self.log.warning(
                    f"Order-book depth unsubscribe failed for {instrument_id_text}: {exc}",
                )
                continue
            subscribed_ids.discard(instrument_id_text)
            removed_ids.add(instrument_id_text)
        added_ids: set[str] = set()
        for instrument_id_text in sorted(addable_ids):
            instrument_id = InstrumentId.from_str(instrument_id_text)
            try:
                self.subscribe_order_book_depth(
                    instrument_id,
                    book_type=BookType.L2_MBP,
                    depth=10,
                )
            except Exception as exc:
                self.log.warning(
                    f"Order-book depth subscribe failed for {instrument_id_text}: {exc}",
                )
                continue
            subscribed_ids.add(instrument_id_text)
            added_ids.add(instrument_id_text)
        self._subscribed_order_book_depth_instruments = subscribed_ids
        if added_ids:
            self.log.info(
                "Updated order-book depth subscriptions: "
                f"subscribed={sorted(added_ids)} unsubscribed={sorted(removed_ids)} "
                f"active_count={len(subscribed_ids)}",
                color=LogColor.BLUE,
            )
            self._wait_for_order_book_depth_subscriptions()

    def _wait_for_order_book_depth_subscriptions(self) -> None:
        self._sleep(5.0)

    @staticmethod
    def _target_quantities_log_detail(quantities: dict[str, Decimal]) -> str:
        if not quantities:
            return "[]"
        return "[" + ", ".join(
            f"{instrument_id}={int(quantity)}"
            for instrument_id, quantity in sorted(quantities.items())
        ) + "]"

    def on_bar(self, bar: Bar) -> None:
        instrument_id = str(bar.bar_type.instrument_id)
        trading_date = bar_date(bar, self.config.timezone_name)
        self._update_price_state(
            instrument_id=instrument_id,
            trading_date=trading_date,
            last_price=float(bar.close),
        )
        # The first real bar of the day carries the true daily open; later intraday
        # bars must not clobber it. Full-tick fetches (below) remain authoritative
        # and may still refine it.
        self._roll_trading_day(trading_date)
        if instrument_id not in self._authoritative_open:
            self.log.info(
                f"accepting authoritative open from bar for {instrument_id} "
                f"date={trading_date} open={bar.open}",
                color=LogColor.BLUE,
            )
            self._set_authoritative_open(instrument_id, trading_date, float(bar.open))
        within_window = self._within_trading_window()
        # Suspend during on_target_bar if outside the window OR manually paused, so
        # update_target_quantities' early-return stays consistent. Restore to the
        # persistent pause flag (not False) so a paused strategy keeps its guard.
        self._convergence_suspended = (not within_window) or self._trading_paused
        self.on_target_bar(bar)
        self._convergence_suspended = self._trading_paused
        self._converge_to_target(
            current_date=trading_date,
            trigger=ConvergenceTrigger.BAR,
        )

    def on_target_bar(self, bar: Bar) -> None:
        """Hook for subclasses to update targets before convergence."""

    def _roll_trading_day(self, trading_date: date) -> None:
        """Roll intraday state to ``trading_date``.

        Idempotent within a day: when the trading date is unchanged this is a
        no-op. On a day boundary it resets all per-day intraday state (today's
        opens, depth books, the first-depth convergence flag, cancel counts) and
        drops stale quote timestamps so they cannot satisfy the exchange window
        gate.
        """
        if trading_date == self._trading_day:
            return
        self._trading_day = trading_date
        if self.config.auction_enabled:
            self._auction_references = {}
            self._auction_attempted = set()
            self._auction_budget = None
            self._auction_committed_cost = Decimal("0")
            self._auction_buy_committed_notional = Decimal("0")
            self.auction_session.ranks = {}
        self._today_open = {}
        self._authoritative_open = set()
        self._market_status = {}
        self._market_status_updated_at_ns = None
        self.market_snapshots.clear()
        self._depth_books = {}
        self._order_quote_states = {}
        self._execution_intent_ids = {}
        self._order_decision_lineages = {}
        self._pending_replacements = {}
        self._stale_book_warning_ts = {}
        self._price_trend_samples = {}
        self._depth_converged_today = False
        self._recent_sell_cancel_ts = {}
        if (
            self._preopen_latency_sample is not None
            and self._preopen_latency_sample.trade_date != trading_date
        ):
            self._preopen_latency_sample = None
        # New trading day: stale quote timestamps must not satisfy the exchange
        # window gate.
        if self._event_trading_date(self._last_quote_tick_ts_event) != trading_date:
            self._last_quote_tick_ts_event = 0
        if self._event_trading_date(self._last_market_data_ts_event) != trading_date:
            self._last_market_data_ts_event = 0

    def _update_price_state(
        self,
        instrument_id: str,
        trading_date: date,
        last_price: float | None = None,
    ) -> None:
        self._roll_trading_day(trading_date)
        if last_price is not None and last_price > 0:
            self._last_close[instrument_id] = float(last_price)

    def _record_price_trend_sample(
        self,
        instrument_id: str,
        tick: TickSnapshot,
        ts_ns: int,
    ) -> None:
        price = tick.last_price
        if price is None or price <= 0 or ts_ns <= 0:
            return
        volume = tick.volume if tick.volume is not None and tick.volume >= 0 else None
        samples = self._price_trend_samples.setdefault(instrument_id, deque())
        sample = PriceTrendSample(ts_ns=ts_ns, price=float(price), volume=volume)
        if samples and ts_ns < samples[-1].ts_ns:
            return
        if samples and ts_ns == samples[-1].ts_ns:
            samples[-1] = sample
        else:
            samples.append(sample)
        cutoff = ts_ns - int(float(self.config.price_trend_window_secs) * 1_000_000_000)
        # Keep the newest sample at or before the window boundary so endpoint
        # return and the first incremental-volume interval remain well-defined.
        while len(samples) >= 2 and samples[1].ts_ns <= cutoff:
            samples.popleft()

    @staticmethod
    def _volume_direction_confirmation(
        samples: Sequence[PriceTrendSample],
        price_direction: float,
    ) -> float | None:
        directional_volume = 0.0
        total_volume = 0.0
        ordered_samples = list(samples)
        for previous, current in zip(ordered_samples, ordered_samples[1:]):
            if previous.volume is None or current.volume is None:
                continue
            delta_volume = current.volume - previous.volume
            if delta_volume <= 0:
                continue
            price_delta = current.price - previous.price
            interval_direction = 1.0 if price_delta > 0 else -1.0 if price_delta < 0 else 0.0
            directional_volume += delta_volume * interval_direction * price_direction
            total_volume += delta_volume
        if total_volume <= 0:
            return None
        return max(-1.0, min(1.0, directional_volume / total_volume))

    def _five_level_book_imbalance(
        self,
        instrument_id: str,
        now_ns: int,
    ) -> float | None:
        book = self._depth_books.get(instrument_id)
        if book is None:
            return None
        max_age_ns = int(float(self.config.price_trend_book_max_age_secs) * 1_000_000_000)
        age_ns = now_ns - book.ts_init
        if age_ns < 0 or age_ns > max_age_ns:
            return None
        bids, asks = book.bids, book.asks
        if not bids or not asks or bids[0][0] >= asks[0][0]:
            return None
        bid_pressure = sum(
            size / level
            for level, (_price, size) in enumerate(bids[:5], start=1)
        )
        ask_pressure = sum(
            size / level
            for level, (_price, size) in enumerate(asks[:5], start=1)
        )
        total_pressure = bid_pressure + ask_pressure
        if bid_pressure <= 0 or ask_pressure <= 0 or total_pressure <= 0:
            return None
        return max(
            -1.0,
            min(1.0, (bid_pressure - ask_pressure) / total_pressure),
        )

    def _execution_trend(
        self,
        instrument_id: str,
        side: OrderSide,
        now_ns: int | None = None,
    ) -> ExecutionTrend:
        current_ns = self.clock.timestamp_ns() if now_ns is None else int(now_ns)
        book_imbalance = self._five_level_book_imbalance(instrument_id, current_ns)
        samples = self._price_trend_samples.get(instrument_id)
        if not samples or len(samples) < 2:
            return ExecutionTrend(book_imbalance=book_imbalance)
        window_ns = int(float(self.config.price_trend_window_secs) * 1_000_000_000)
        if samples[-1].ts_ns - samples[0].ts_ns < window_ns:
            return ExecutionTrend(book_imbalance=book_imbalance)
        first = samples[0]
        last = samples[-1]
        price_return_bps = (last.price / first.price - 1.0) * 10_000.0
        if price_return_bps == 0:
            return ExecutionTrend(book_imbalance=book_imbalance)
        price_direction = 1.0 if price_return_bps > 0 else -1.0
        volume_confirmation = self._volume_direction_confirmation(samples, price_direction)
        confirmations = []
        if volume_confirmation is not None:
            confirmations.append(volume_confirmation)
        if book_imbalance is not None:
            confirmations.append(price_direction * book_imbalance)
        confirmation_score = sum(confirmations) / len(confirmations) if confirmations else 0.0
        confirmation_factor = 1.0 + (
            float(self.config.price_trend_confirmation_strength) * confirmation_score
        )
        trend_bps = price_return_bps * confirmation_factor
        adverse = (
            side == OrderSide.BUY and trend_bps > 0
        ) or (
            side == OrderSide.SELL and trend_bps < 0
        )
        severity = 0.0
        if adverse:
            threshold = float(self.config.price_trend_threshold_bps)
            maximum = float(self.config.price_trend_max_bps)
            severity = max(0.0, min(1.0, (abs(trend_bps) - threshold) / (maximum - threshold)))
        timeout_multiplier = 1.0
        offset_multiplier = 1.0
        if self.config.price_trend_effect_enabled:
            timeout_multiplier -= severity * (
                1.0 - float(self.config.price_trend_min_timeout_multiplier)
            )
            offset_multiplier += severity * (
                float(self.config.price_trend_max_offset_multiplier) - 1.0
            )
        return ExecutionTrend(
            price_return_bps=price_return_bps,
            volume_confirmation=volume_confirmation,
            book_imbalance=book_imbalance,
            confirmation_score=confirmation_score,
            trend_bps=trend_bps,
            severity=severity,
            timeout_multiplier=timeout_multiplier,
            offset_multiplier=offset_multiplier,
        )

    def on_quote_tick(self, tick: QuoteTick) -> None:
        observed = self._execution_timing.point()
        self._quote_observations[str(tick.instrument_id)] = (
            int(tick.ts_event), int(tick.ts_init), observed.timestamp_ns, observed.monotonic_ns,
        )
        self._note_quote_tick(tick)
        self._capture_preopen_latency_sample(
            source="quote_tick",
            instrument_id=str(tick.instrument_id),
            ts_event_ns=int(tick.ts_event),
            ts_init_ns=int(tick.ts_init),
        )
        if not self._within_pre_open_quote_log_window():
            return
        self.log.info(
            "Quote tick order-book sample (forced pre-open diagnostics), "
            f"instrument_id={tick.instrument_id}, "
            f"bid_price={tick.bid_price}, bid_size={tick.bid_size}, "
            f"ask_price={tick.ask_price}, ask_size={tick.ask_size}, "
            f"ts_event={tick.ts_event}, ts_init={tick.ts_init}",
            color=LogColor.CYAN,
        )

    def on_trade_tick(self, tick: TradeTick) -> None:
        if not self._should_log_sample(self.config.trade_tick_log_sample_rate):
            return
        self.log.info(
            "Trade tick sample, "
            f"instrument_id={tick.instrument_id}, "
            f"price={tick.price}, size={tick.size}, "
            f"aggressor_side={tick.aggressor_side}, trade_id={tick.trade_id}, "
            f"ts_event={tick.ts_event}, ts_init={tick.ts_init}",
            color=LogColor.CYAN,
        )

    def on_order_book_depth(self, depth: OrderBookDepth10) -> None:
        observed = self._execution_timing.point()
        bid_orders, ask_orders = depth.bids, depth.asks
        bids = self._ladder_levels(bid_orders)
        asks = self._ladder_levels(ask_orders)
        depth_ts_event = int(depth.ts_event)
        if depth_ts_event <= 0:
            raise ValueError(f"Order-book depth ts_event must be positive, got {depth_ts_event}")
        event_date = self._event_trading_date(depth_ts_event)
        if event_date is None or (self._trading_day is not None and event_date < self._trading_day):
            return
        self._roll_trading_day(event_date)
        previous = self._depth_books.get(str(depth.instrument_id))
        if previous is not None and depth_ts_event < previous.ts_event:
            return
        self._last_market_data_ts_event = max(
            self._last_market_data_ts_event,
            depth_ts_event,
        )
        self._capture_preopen_latency_sample(
            source="order_book_depth",
            instrument_id=str(depth.instrument_id),
            ts_event_ns=depth_ts_event,
            ts_init_ns=int(depth.ts_init),
        )
        trading_date = event_date
        # Continuous execution uses the ladder and auction execution can select
        # its midpoint. Neither should feed _today_open / _last_close: today's
        # open still comes from real bars or the QMT full-tick snapshot.
        # A price-only indicative update replaces the ladder without supplying size.
        indicative_price = None
        if not bids and not asks and bid_orders and ask_orders:
            bid, ask = float(bid_orders[0].price), float(ask_orders[0].price)
            if bid == ask and bid > 0:
                indicative_price = bid
        self._depth_books[str(depth.instrument_id)] = DepthBookSnapshot(
            bids=tuple(bids),
            asks=tuple(asks),
            ts_event=int(depth.ts_event),
            ts_init=int(depth.ts_init),
            observed_ns=observed.timestamp_ns,
            observed_monotonic_ns=observed.monotonic_ns,
            indicative_price_without_volume=indicative_price,
        )
        self._log_depth_event_probe(depth, depth_ts_event)
        # On the first depth callback of each trading day, converge immediately so
        # orders are submitted as early as possible (priced against real depth)
        # rather than waiting for the next bar/timer. Gated on the trading window.
        if not self._depth_converged_today and self._converge_to_target(
            current_date=trading_date,
            trigger=ConvergenceTrigger.ORDER_BOOK_DEPTH,
            ts_event=depth_ts_event,
        ):
            self._depth_converged_today = True
        if not self._should_log_order_book_depth_sample(depth):
            return
        self.log.info(
            "Order-book depth sample, "
            f"instrument_id={depth.instrument_id}, "
            f"bids={self._format_depth_side(depth.bids)}, "
            f"asks={self._format_depth_side(depth.asks)}, "
            f"ts_event={depth.ts_event}, ts_init={depth.ts_init}",
            color=LogColor.CYAN,
        )

    def _log_depth_event_probe(
        self,
        depth: OrderBookDepth10,
        ts_event: int,
    ) -> None:
        """Log each event-time change for one depth subscription before 09:35."""
        ts_init = int(depth.ts_init)
        local_init = pd.Timestamp(ts_init, unit="ns", tz="UTC").tz_convert(
            self.config.timezone_name,
        )
        if local_init.time() >= _DEPTH_EVENT_PROBE_CUTOFF:
            return

        local_date = local_init.date()
        if local_date != self._depth_event_probe_date:
            self._depth_event_probe_date = local_date
            self._depth_event_probe_instrument_id = None
            self._depth_event_probe_ts_event = None

        instrument_id = str(depth.instrument_id)
        active_subscriptions = self._subscribed_order_book_depth_instruments
        if instrument_id not in active_subscriptions:
            return
        if self._depth_event_probe_instrument_id not in active_subscriptions:
            self._depth_event_probe_instrument_id = None
            self._depth_event_probe_ts_event = None
        if self._depth_event_probe_instrument_id is None:
            # Taking the first data-bearing subscription avoids selecting a
            # suspended instrument which never produces depth callbacks.
            self._depth_event_probe_instrument_id = instrument_id
        if instrument_id != self._depth_event_probe_instrument_id:
            return
        if ts_event == self._depth_event_probe_ts_event:
            return

        previous_event_ns = self._depth_event_probe_ts_event
        self._depth_event_probe_ts_event = ts_event
        event_to_init_ms = (ts_init - ts_event) / 1_000_000
        self.log.info(
            "Order-book depth ts_event change, "
            f"instrument_id={depth.instrument_id}, "
            f"previous_event_ns={previous_event_ns}, "
            f"bids={self._format_depth_side(depth.bids)}, "
            f"asks={self._format_depth_side(depth.asks)}, "
            f"ts_event={ts_event}, ts_init={ts_init}, "
            f"event_to_init_ms={event_to_init_ms:.3f}",
            color=LogColor.CYAN,
        )

    def _order_book_depth_logging_enabled(self) -> bool:
        return float(self.config.order_book_depth_log_sample_rate) > 0.0

    def _should_log_order_book_depth_sample(self, depth: OrderBookDepth10) -> bool:
        """Force full depth logs around open/close; sample at all other times."""
        try:
            ts_init = int(depth.ts_init)
            if ts_init <= 0:
                raise ValueError("ts_init must be positive")
            local_time = pd.Timestamp(ts_init, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name,
            ).time()
        except Exception:
            try:
                local_time = pd.Timestamp(self.clock.utc_now()).tz_convert(
                    self.config.timezone_name,
                ).time()
            except Exception:
                return self._should_log_sample(self.config.order_book_depth_log_sample_rate)
        if self._time_in_windows(local_time, _ORDER_BOOK_DEPTH_FULL_LOG_WINDOWS):
            return True
        return self._should_log_sample(self.config.order_book_depth_log_sample_rate)

    @staticmethod
    def _should_log_sample(sample_rate: float) -> bool:
        rate = max(0.0, min(1.0, float(sample_rate)))
        if rate <= 0.0:
            return False
        return rate >= 1.0 or random.random() < rate

    @staticmethod
    def _format_depth_side(orders: list[Any]) -> str:
        levels = []
        for order in orders[:10]:
            try:
                price = float(order.price)
                size = float(order.size)
            except Exception:
                continue
            if price <= 0 or size <= 0:
                continue
            levels.append(f"{order.price}@{order.size}")
        return "[" + ", ".join(levels) + "]"

    def on_order_filled(self, event: Any) -> None:
        self._execution_activity += 1
        self._remember_today_fill(event)
        client_order_id = str(event.client_order_id)
        instrument_id_text = str(getattr(event, "instrument_id", ""))
        order_side = getattr(event, "order_side", None)
        self._forget_submitted_order(client_order_id)
        try:
            filled_order = self.cache.order(event.client_order_id)
        except Exception:
            filled_order = None
        if filled_order is not None and not self._is_active_order(filled_order):
            self._forget_order_quote_state(client_order_id)
        self._deferred_buys.pop(instrument_id_text, None)
        self._insufficient_funds.discard(instrument_id_text)
        # A SELL fill frees cash. Re-converge immediately so deferred / cash-backed-off
        # buys are retried now instead of waiting for the periodic timer (up to
        # resubmit_check_interval_secs). BUY fills already reach target for their
        # instrument, so they do not need to trigger convergence. The convergence path
        # is guarded by a non-blocking lock and the trading-window gate.
        if order_side == OrderSide.SELL:
            # A SELL fill injects cash, which invalidates every prior
            # insufficient-funds rejection — not just this instrument's. An
            # instrument is latched in `_insufficient_funds` because a BUY was
            # rejected for lack of cash; the event that frees that cash is a SELL of
            # a *different* instrument, so per-instrument discard never releases the
            # latched buys and the book deadlocks (buys skipped before the cash gate).
            # Clearing the whole set here lets those buys be re-evaluated against the
            # new cash on this convergence. If the broker still rejects a re-probed
            # buy, `_handle_order_not_accepted` re-latches it until the next SELL fill,
            # so this does not hammer a broker whose cash is genuinely short.
            self._insufficient_funds.clear()
            # A SELL fill replayed by execution reconciliation on restart carries its
            # original (pre-startup) ts_event. Convergence must NOT be triggered by it:
            # the cache is still being rebuilt, so a converge here computes a delta
            # against half-reconciled state and can trade before reconciliation
            # completes. Bookkeeping above is still correct; the periodic timer drives
            # convergence once the strategy is live.
            if self._is_historical_event(event):
                self.log.info(
                    "Ignoring reconciliation-replayed SELL fill for convergence "
                    f"({instrument_id_text}); periodic timer will converge once live",
                )
                return
            # on_order_filled runs inside the LiveExecutionEngine event-queue task on
            # the node loop. Scheduling converge as a fresh loop task (rather than
            # calling it inline) lets the event queue drain any events already enqueued
            # behind this fill before the converge runs, so it sees settled position
            # state. The non-blocking lock in _converge_to_target still applies.
            self._schedule_convergence(
                current_date=self._clock_date(),
                trigger=ConvergenceTrigger.SELL_FILL,
            )

    def on_order_expired(self, event: OrderExpired) -> None:
        self._execution_activity += 1
        client_order_id = str(event.client_order_id)
        self._forget_submitted_order(client_order_id)
        self._forget_order_quote_state(client_order_id)

    def on_order_canceled(self, event: Any) -> None:
        self._execution_activity += 1
        client_order_id = str(event.client_order_id)
        replacement = self._order_decision_lineages.get(client_order_id)
        self._forget_submitted_order(client_order_id)
        self._forget_order_quote_state(client_order_id)
        # Record when we cancel our own SELL so a sellable-position denial that
        # races the broker's freeze-release can be recognised as transient.
        instrument_id_text = str(getattr(event, "instrument_id", ""))
        if instrument_id_text:
            if replacement is not None:
                self._pending_replacements[instrument_id_text] = replacement
            order = self.cache.order(event.client_order_id)
            if order is not None and order.side == OrderSide.SELL:
                self._recent_sell_cancel_ts[instrument_id_text] = self.clock.timestamp_ns()
        # A venue can acknowledge our cancel and then still fill the *same* order a
        # few ms later (a cancel/fill race). on_order_canceled runs inside the
        # LiveExecutionEngine event-queue task on the node loop; the racing OrderFilled
        # is typically already sitting in that same event queue behind this cancel.
        # Running convergence inline here recomputes the buy/sell delta before that
        # queued fill is applied to net_position, so it re-submits a replacement order
        # and over-trades. Schedule converge as a fresh loop task so the event queue
        # drains the racing fill first, and additionally delay it by
        # `cancel_reconverge_delay_secs` as a margin for a fill the adapter enqueues a
        # beat later. Then re-converge against the settled state.
        #
        # A cancel replayed by execution reconciliation on restart carries its
        # original (pre-startup) ts_event. Skip convergence for it: the cache is
        # still being rebuilt, so converging here trades against half-reconciled
        # state. Bookkeeping above is still correct; the periodic timer converges
        # once live.
        if self._is_historical_event(event):
            self.log.info(
                "Ignoring reconciliation-replayed cancel for convergence "
                f"({instrument_id_text}); periodic timer will converge once live",
            )
            return
        self._schedule_convergence(
            current_date=self._clock_date(),
            trigger=ConvergenceTrigger.CANCEL,
            delay_secs=float(self.config.cancel_reconverge_delay_secs),
            replacement=replacement,
        )

    def _schedule_convergence(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
        delay_secs: float = 0.0,
        replacement: OrderDecisionLineage | None = None,
        *,
        timer_event_ns: int | None = None,
    ) -> Any:
        # Capture before creating/scheduling the coroutine: coroutine entry is too
        # late to observe time spent waiting for the node event loop.
        timing = self._execution_timing.request(
            current_date, trigger.value, scheduled=True, delay_secs=delay_secs,
        )
        if timer_event_ns is not None:
            timing.context["timer_event_ns"] = timer_event_ns
        coroutine = self._converge_async(
            current_date, trigger, delay_secs, replacement, timing=timing,
        )
        try:
            task = self._async_scheduler.schedule(coroutine)
        except Exception as exc:
            coroutine.close()
            timing.status, timing.reason = "failed", "schedule_exception"
            timing.context["error_type"] = type(exc).__name__
            self._emit_convergence(self._execution_timing.finish(timing))
            raise

        def on_done(future: Any) -> None:
            if future.cancelled():
                event = self._execution_timing.finish(timing, cancel_unstarted=True)
                if event is not None:
                    coroutine.close()
                    self._emit_convergence(event)

        task.add_done_callback(on_done)
        return task

    async def _converge_async(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
        delay_secs: float = 0.0,
        replacement: OrderDecisionLineage | None = None,
        *,
        timing: ConvergenceTiming | None = None,
    ) -> None:
        timing = timing or self._execution_timing.request(
            current_date, trigger.value, delay_secs=delay_secs,
        )
        if not self._execution_timing.start(timing):
            return
        try:
            # Preserve the cancel/fill settlement delay and measure it separately
            # from initial task queueing and synchronous convergence execution.
            if delay_secs > 0:
                await asyncio.sleep(delay_secs)
            self._converge_to_target(
                current_date=current_date,
                trigger=trigger,
                replacement=replacement,
                timing=timing,
            )
        except asyncio.CancelledError:
            timing.status, timing.reason = "cancelled", "task_cancelled"
            raise
        except Exception as exc:
            timing.status, timing.reason = "failed", "execution_exception"
            timing.context["error_type"] = type(exc).__name__
            raise
        finally:
            self._emit_convergence(self._execution_timing.finish(timing))

    def on_order_denied(self, event: Any) -> None:
        self._handle_order_not_accepted(event)

    def on_order_rejected(self, event: Any) -> None:
        self._handle_order_not_accepted(event)

    def _handle_order_not_accepted(self, event: Any) -> None:
        client_order_id = str(event.client_order_id)
        instrument_id_text = str(getattr(event, "instrument_id", ""))
        reason = str(getattr(event, "reason", "") or "")
        self._forget_submitted_order(client_order_id)
        self._forget_order_quote_state(client_order_id)
        self._rejected_order_ids.add(client_order_id)
        if _is_insufficient_funds(reason):
            # A rejection replayed by execution reconciliation on restart carries its
            # original (pre-startup) ts_event. Its cash situation no longer applies —
            # free cash has since changed and there may be no sell today to clear the
            # latch — so latching it would deadlock the book with stale history. Skip
            # the cash-backoff for such events; the next convergence re-probes the buy
            # against current cash and re-latches only if the broker rejects it now.
            if self._is_historical_event(event):
                self.log.info(
                    f"Ignoring reconciliation-replayed insufficient-funds rejection for "
                    f"{client_order_id} {instrument_id_text}; predates startup. reason={reason}",
                )
                return
            order = self.cache.order(event.client_order_id)
            order_qty = self._decimal_quantity(order.quantity)
            if instrument_id_text:
                self._insufficient_funds.add(instrument_id_text)
                if order_qty > 0:
                    self._deferred_buys[instrument_id_text] = order_qty
            self.log.warning(
                f"Order {client_order_id} {instrument_id_text} rejected for insufficient funds; "
                f"will retry after cash changes. reason={reason}",
            )
            return
        if _is_sellable_position_denial(reason):
            if instrument_id_text and self._is_transient_sellable_denial(instrument_id_text):
                # The shares are still frozen by our just-canceled sell; the broker
                # has not released them yet. Do NOT latch `_sellable_exhausted`
                # (which would block this instrument for the rest of the day) — let
                # the periodic convergence retry once the freeze clears.
                self.log.warning(
                    f"Order {client_order_id} {instrument_id_text} denied for sellable-position "
                    f"exhaustion shortly after our own sell cancel; treating as transient "
                    f"freeze-release race and will retry. reason={reason}",
                )
                return
            if instrument_id_text:
                self._sellable_exhausted[instrument_id_text] = self._clock_date()
            self.log.warning(
                f"Order {client_order_id} {instrument_id_text} rejected for sellable-position exhaustion; "
                f"will not retry this instrument today. reason={reason}",
            )
            return
        if instrument_id_text:
            self._deferred_buys.pop(instrument_id_text, None)

    def _is_transient_sellable_denial(self, instrument_id_text: str) -> bool:
        """
        True when a sellable-position denial for this instrument arrives within
        `sellable_denial_retry_window_secs` of this strategy canceling its own
        SELL for the same instrument — i.e. the broker's `can_use_volume` is
        transiently 0 because the freeze from the just-canceled order has not
        been released yet, not because the position is genuinely exhausted.
        """
        window_secs = float(self.config.sellable_denial_retry_window_secs)
        if window_secs <= 0:
            return False
        cancel_ts = self._recent_sell_cancel_ts.get(instrument_id_text)
        if cancel_ts is None:
            return False
        elapsed_ns = self.clock.timestamp_ns() - cancel_ts
        return 0 <= elapsed_ns <= int(window_secs * 1_000_000_000)

    def _on_converge_timer(self, _event: Any) -> None:
        # The converge timer fires on a Rust tokio worker thread (see nautilus timer
        # threads), which can overlap order-event delivery. Marshal onto the node loop
        # so convergence runs single-threaded behind any queued events. The
        # non-blocking lock in _converge_to_target still makes an overlapping cycle a
        # no-op rather than stacking.
        try:
            self._schedule_convergence(
                current_date=self._clock_date(),
                trigger=ConvergenceTrigger.TIMER,
                timer_event_ns=int(_event.ts_event) if _event is not None else None,
            )
        except Exception as exc:
            self.log.warning(f"target convergence failed: {exc}")

    def auction_reference(self, instrument_id: str) -> AuctionReference | None:
        """Return the last reference actually used to submit an auction order."""
        return self._auction_references.get(instrument_id)

    def _select_opening_auction_reference(
        self, instrument_id: str,
    ) -> tuple[AuctionReference | None, dict[str, Any]]:
        """Select subscribed indicative depth or the configured fixed-offset reference."""
        book = self._depth_books.get(instrument_id)
        if self.config.auction_participation_bps:
            if book is None or len(book.bids) != 1 or book.bids != book.asks:
                return None, {"auction_depth_reason": "missing_indicative_depth"}
            price, size = book.bids[0]
            event = pd.Timestamp(book.ts_event, unit="ns", tz="UTC").tz_convert(self.config.timezone_name)
            if (event.date() != self._clock_date()
                    or not auction_time("09:15") <= event.time() < auction_time("09:25")
                    or not all(math.isfinite(value) and value > 0 for value in (price, size))):
                return None, {"auction_depth_reason": "invalid_indicative_depth"}
            shares = Decimal(str(size)) * self.config.auction_depth_quantity_multiplier
            return AuctionReference(price, book.ts_event, book.ts_init, "order_book_depth", shares), {}
        tick = self.market_snapshots.latest_snapshot().get(instrument_id)
        whole_price = None if tick is None else tick.last_price
        whole_ts = None if tick is None else tick.ts_event
        depth_prices = [] if book is None else [
            price for price in (book.best_bid, book.best_ask)
            if price is not None and math.isfinite(price) and price > 0
        ]
        depth_price = None if book is None else book.indicative_price_without_volume
        if depth_prices:
            depth_price = sum(price / len(depth_prices) for price in depth_prices)
        depth_ts = None if book is None else book.ts_event

        def valid(price: float | None, ts_event: int | None) -> bool:
            return (price is not None and math.isfinite(price) and price > 0
                    and ts_event is not None and ts_event > 0
                    and self._event_trading_date(ts_event) == self._clock_date())

        whole_valid = valid(whole_price, whole_ts)
        depth_valid = valid(depth_price, depth_ts)
        details = dict(whole_market_price=whole_price, whole_market_ts_event=whole_ts,
                       depth_price=depth_price, depth_ts_event=depth_ts,
                       whole_market_reference_valid=whole_valid, depth_reference_valid=depth_valid)
        if whole_valid and (not depth_valid or whole_ts >= depth_ts):
            return AuctionReference(whole_price, whole_ts, self.market_snapshots.updated_at_ns,
                                    source="whole_market_full_tick"), details
        if depth_valid:
            return AuctionReference(depth_price, depth_ts, book.ts_init,
                                    source="order_book_depth"), details
        return None, details

    def _within_auction_submit_time(self) -> bool:
        now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
        return self.config.auction_enabled and now < auction_time(self.config.auction_submit_cutoff)

    def submit_order(self, order, position_id=None, client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                raise RuntimeError("order submission blocked during replanning")
            super().submit_order(order, position_id=position_id, client_id=client_id, params=params)

    def submit_order_list(self, order_list, position_id=None, client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                raise RuntimeError("order submission blocked during replanning")
            super().submit_order_list(order_list, position_id=position_id, client_id=client_id, params=params)

    def modify_order(self, order, quantity=None, price=None, trigger_price=None,
                     client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                raise RuntimeError("order modification blocked during replanning")
            super().modify_order(order, quantity=quantity, price=price, trigger_price=trigger_price,
                                 client_id=client_id, params=params)

    def cancel_order(self, order, client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                return
            if not self._within_cancel_window():
                self.log.warning(f"Cancel suppressed outside cancellation window: {order.client_order_id}")
                return
            super().cancel_order(order, client_id=client_id, params=params)

    def cancel_orders(self, orders, client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                return
            if not self._within_cancel_window():
                self.log.warning("Batch cancel suppressed outside cancellation window")
                return
            super().cancel_orders(orders, client_id=client_id, params=params)

    def cancel_all_orders(self, instrument_id, order_side=OrderSide.NO_ORDER_SIDE,
                          client_id=None, params=None) -> None:
        with self._trading_action_lock:
            if self._replanning_blocked:
                return
            if not self._within_cancel_window():
                self.log.warning("Cancel all suppressed outside cancellation window")
                return
            super().cancel_all_orders(instrument_id, order_side=order_side,
                                      client_id=client_id, params=params)

    def cancel_for_replanning(self, order) -> None:
        with self._trading_action_lock:
            if not self._replanning_blocked or not self._within_cancel_window():
                raise RuntimeError("replanning cancellation requires its gate and cancellation window")
            super().cancel_order(order)

    def execute_opening_auction(self, exposure_tolerance: Decimal) -> bool:
        if not self._within_auction_submit_time():
            return False
        self._auction_execution_active = True
        self._auction_exposure_tolerance = exposure_tolerance
        try:
            return self._converge_to_target(self._clock_date(), ConvergenceTrigger.OPENING_AUCTION)
        finally:
            self._auction_execution_active = False
            self._auction_exposure_tolerance = None

    def opening_auction_orders_accepted(self) -> bool:
        """Complete submission only after every participating member is acknowledged.

        Auction allocation may intentionally submit only part of a target. Remaining
        position convergence belongs to normal execution, not this acknowledgment gate.
        Members without a submitted order remain eligible until the auction cutoff.
        """
        day = self._clock_date()
        orders = [
            order for order in self.cache.orders(strategy_id=self.id)
            if "opening_auction" in (order.tags or [])
            and pd.Timestamp(order.ts_init, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name).date() == day
        ]
        submitted_members = {str(order.instrument_id) for order in orders}
        for instrument_id, quantity in self._desired_quantities().items():
            if (self._current_quantity(InstrumentId.from_str(instrument_id)) != quantity
                    and instrument_id not in submitted_members):
                return False
        return all(
            any(isinstance(event, OrderAccepted) for event in order.events)
            and (not order.is_closed or order.status == OrderStatus.FILLED)
            for order in orders
        )

    def _initialize_auction_budget(self, current_date: date, free_cash: Decimal) -> None:
        """Recover same-day auction commitments before capturing a fixed budget."""
        previous_buy_notional = Decimal("0")
        for order in self.cache.orders(strategy_id=self.id):
            day = pd.Timestamp(order.ts_init, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name).date()
            if day != current_date or "opening_auction" not in (order.tags or []):
                continue
            self._auction_attempted.add(str(order.instrument_id))
            if order.side == OrderSide.BUY and self._is_active_order(order):
                notional = order.leaves_qty.as_decimal() * order.price.as_decimal()
                previous_buy_notional += notional
                self._auction_buy_committed_notional += notional
                self._auction_committed_cost += notional + self._auction_order_splitter.commission(notional)
        # Before 09:25 there are no auction fills. Add acknowledged buy locks back
        # to available cash to reconstruct the initial budget across a restart.
        self._auction_budget = max(Decimal("0"), (free_cash + previous_buy_notional)
                                   * Decimal(str(1.0 - self.config.cash_buffer_percent)))

    def _submit_auction_orders(self, current_date: date,
                               buy_intents: dict[str, TargetOrderIntent],
                               sell_intents: dict[str, TargetOrderIntent], reason: str) -> None:
        # Prior in-flight buys can still change free cash. Auction sale proceeds
        # are unavailable when this pass submits new buys.
        if self.cache.orders_inflight(strategy_id=self.id, side=OrderSide.BUY):
            return
        free_cash = self._nautilus_free_cash()
        if free_cash is None:
            if self._execution_audit_sink is not None:
                for intent in buy_intents.values():
                    self._audit_cash_gate(current_date, intent.context, "missing_free_cash")
            return
        if self._auction_budget is None:
            self._initialize_auction_budget(current_date, free_cash)
        self._submit_auction_buys(current_date, buy_intents, reason)
        if sell_intents and self._within_auction_submit_time():
            self._submit_auction_sells(current_date, sell_intents, reason)

    def _submit_auction_buys(self, current_date: date, intents: dict[str, TargetOrderIntent],
                             reason: str) -> None:
        side = OrderSide.BUY
        ranks = {instrument_id: self.auction_session.ranks.get(instrument_id)
                 for instrument_id in intents}
        ranked = self._auction_order_splitter.ranked_ids(ranks, side)
        for instrument_id in ranked:
            if not self._within_auction_submit_time():
                break
            if instrument_id in self._auction_attempted:
                continue
            original = intents[instrument_id]
            quantity_left = original.quantity
            submitted_quantity = Decimal("0")
            index = 0
            recorded_target = False
            while quantity_left > 0 and self._within_auction_submit_time():
                # Re-read both caches for every physical order, including slices.
                # Allocation and commitments must use this same selected price.
                intent = self._target_order_intent(instrument_id, original.context.target_qty)
                if intent is None or intent.side != side:
                    break
                intent.context.record(
                    convergence_trigger=original.context.details.get("convergence_trigger"),
                    trading_date=current_date,
                )
                free_cash = self._nautilus_free_cash()
                if free_cash is None:
                    self._audit_cash_gate(current_date, intent.context, "missing_free_cash")
                    return
                remaining = min(max(Decimal(0), self._auction_budget - self._auction_committed_cost),
                                max(Decimal(0), free_cash))
                quantity = min(quantity_left, intent.quantity)
                minimum = self.config.auction_min_buy_notional
                if self.config.auction_participation_bps:
                    intent, allocation = self._allocate_auction_participation(
                        intent, quantity, remaining, False, minimum)
                else:
                    allocation = self._auction_order_splitter.allocate(
                        intent.instrument, quantity, Decimal(str(intent.price)), remaining,
                        min_order_notional=minimum,
                    )
                intent.context.record(
                    auction_budget=self._auction_budget, auction_side_budget_remaining=remaining,
                    auction_side_budget=self._auction_budget,
                    prediction_rank=ranks[instrument_id], splitter="AuctionOrderSplitter",
                    auction_allocation_reason=allocation.reason,
                    auction_allocated_notional=allocation.notional,
                    auction_estimated_commission=allocation.commission,
                    auction_min_buy_notional=self.config.auction_min_buy_notional,
                    auction_whole_small_target=(submitted_quantity == 0
                                                and quantity == original.quantity
                                                and sum(allocation.quantities) == quantity
                                                and allocation.reason == "whole_target"
                                                and allocation.notional <= self.config.auction_min_buy_notional),
                )
                if self._execution_audit_sink is not None:
                    intent.context.record(audit_requested_qty=original.quantity,
                                          audit_allocated_slices=allocation.quantities)
                if not recorded_target:
                    self._record_target(current_date, instrument_id, intent.context.target_qty,
                                        reason, intent.context)
                    recorded_target = True
                if not allocation.quantities:
                    self._record_order(current_date, instrument_id, side.name.lower(), 0,
                                       intent.context.target_qty, "skipped", allocation.reason,
                                       intent.context)
                    break
                requested = allocation.quantities[0]
                price = Decimal(str(intent.price))
                expected_cost = requested * price + self._auction_order_splitter.commission(requested * price)
                free_cash = self._nautilus_free_cash()
                if free_cash is None or free_cash < expected_cost:
                    self._audit_cash_gate(current_date, intent.context,
                                          "missing_free_cash" if free_cash is None else "insufficient_cash",
                                          free_cash, expected_cost)
                    break
                index += 1
                if not self._submit_order_quantity(current_date, intent, requested, reason,
                                                   slice_index=index,
                                                   slice_count=index - 1 + len(allocation.quantities)):
                    break
                quantity = Decimal(str(intent.context.details["submitted_quantity"]))
                notional = quantity * price
                cost = notional + self._auction_order_splitter.commission(notional)
                submitted_quantity += quantity
                # A partial allocation must not expand back to the full target on
                # the next iteration; only its unsubmitted slices remain eligible.
                quantity_left = sum(allocation.quantities, Decimal("0")) - quantity
                self._auction_committed_cost += cost
                self._auction_buy_committed_notional += notional
                self._auction_attempted.add(instrument_id)
            if submitted_quantity < original.quantity:
                self._deferred_buys[instrument_id] = original.context.target_qty
            else:
                self._deferred_buys.pop(instrument_id, None)

    def _auction_sell_projection(
        self, current_date: date, marks: dict[str, Decimal],
    ) -> tuple[Decimal, Decimal, Decimal, Decimal]:
        plan = self.trading_state.formal_model
        if (plan is None or plan.trading_date != current_date
                or self.trading_state.planned_models.get(self._target_version) is not plan):
            raise ValueError("formal_target_version_mismatch")
        formal = formal_target_from_plan(plan, self._target_version, value_unweighted_targets=True)
        account = (self.portfolio.account(venue=self._instrument_ids[0].venue)
                   if self._instrument_ids else self.portfolio.account())
        balance = None if account is None else account.balance_total()
        if balance is None:
            raise ValueError("missing_account_balance")

        whole = self.market_snapshots.latest_snapshot()

        def mark(instrument_id):
            if instrument_id in marks:
                return marks[instrument_id]
            reference, _ = self._select_opening_auction_reference(instrument_id)
            tick = whole.get(instrument_id)
            if self._is_suspended_status(instrument_id):
                price = None if tick is None else tick.last_close
                if price is None or not math.isfinite(price) or price <= 0:
                    price = self._last_close.get(instrument_id)
            elif reference is not None:
                price = reference.price
            elif (tick is not None and tick.ts_event
                  and self._event_trading_date(tick.ts_event) == current_date):
                # Full-tick prices can value holdings with no executable indicative depth.
                price = tick.last_price
            else:
                price = None
            if price is None or not math.isfinite(price) or price <= 0:
                raise ValueError(f"missing_auction_mark:{instrument_id}")
            marks[instrument_id] = Decimal(str(price))
            return marks[instrument_id]

        held_value = Decimal(0)
        for position in self.cache.positions_open(account_id=account.id):
            quantity = position.signed_decimal_qty()
            if quantity:
                held_value += quantity * mark(str(position.instrument_id))
        denominator = held_value + balance.as_decimal() - formal.buffer_amount
        if not denominator.is_finite() or denominator <= 0:
            raise ValueError("invalid_asset_denominator")

        # Active leaves exclude any fills already reflected in the positions.
        pending_sell = pending_buy = Decimal(0)
        for order in self.replanning_orders():
            leaves = order.leaves_qty.as_decimal()
            if leaves <= 0:
                continue
            if order.side == OrderSide.SELL:
                pending_sell += leaves * mark(str(order.instrument_id))
            elif ("opening_auction" in (order.tags or [])
                  and self._event_trading_date(order.ts_init) == current_date):
                pending_buy += leaves * mark(str(order.instrument_id))
        return formal.ratio, denominator, held_value - pending_sell, pending_buy

    @staticmethod
    def _auction_sell_limit_price(intent: TargetOrderIntent, offset: float) -> Price:
        details = intent.context.details
        price = auction_limit_price(
            details["reference_price"], float(intent.instrument.price_increment), offset,
            buy=False, lower=details["price_limit_down"], upper=details["price_limit_up"],
        )
        return intent.instrument.make_price(price)

    def _auction_sell_quote(self, intent: TargetOrderIntent, quantity: Decimal) -> tuple[Price, float]:
        if not self.config.auction_participation_bps:
            return intent.price, self.config.auction_sell_offset_bps
        virtual_qty = intent.context.details["reference_virtual_qty"]
        offset = self.config.auction_participation_bps[auction_participation_band(quantity, virtual_qty)]
        return self._auction_sell_limit_price(intent, offset), offset

    def _submit_auction_sells(self, current_date: date, intents: dict[str, TargetOrderIntent],
                             reason: str) -> None:
        tolerance = self._auction_exposure_tolerance
        assert tolerance is not None
        marks = {key: Decimal(str(intent.context.details["reference_price"]))
                 for key, intent in intents.items()}
        try:
            target_ratio, denominator, value_without_buys, pending_buy = self._auction_sell_projection(
                current_date, marks)
        except ValueError as exc:
            self._execution_timing.active.context["auction_sell_deferred"] = str(exc)
            self.log.warning(f"Auction sell allocation deferred: {exc}")
            return

        projected = value_without_buys + pending_buy
        floor = max(Decimal(0), target_ratio - tolerance) * denominator
        ceiling = (target_ratio + tolerance) * denominator
        center = target_ratio * denominator
        ranks = {key: self.auction_session.ranks.get(key) for key in intents}
        candidates = []
        for key in self._auction_order_splitter.ranked_ids(ranks, OrderSide.SELL):
            if key in self._auction_attempted:
                continue
            intent = intents[key]
            sellable = self._clamp_sell_quantity(current_date, intent.instrument_id,
                                                 intent.quantity, reason, intent.context)
            if sellable:
                maximum_price = (self._auction_sell_limit_price(intent, min(self.config.auction_participation_bps))
                                 if self.config.auction_participation_bps else intent.price)
                all_sellable = sellable == intent.context.details["sellable_qty"]
                candidates.append(AuctionSellCandidate(
                    instrument_id=key, instrument=intent.instrument, target_quantity=intent.quantity,
                    sellable_quantity=sellable, mark=marks[key], allow_odd_lot=all_sellable,
                    allow_odd_lot_remainder=intent.context.target_qty == 0,
                    maximum_price=maximum_price.as_decimal(),
                    price_for_quantity=lambda quantity, intent=intent: self._auction_sell_quote(
                        intent, quantity)[0].as_decimal(),
                ))
        selections = self._auction_sell_allocator.select(candidates, projected, floor, center, ceiling)
        convergence = self._execution_timing.active.context
        convergence.update(auction_target_ratio=target_ratio,
                           auction_projected_ratio_before_sell=projected / denominator,
                           auction_projected_ratio_after_sell=projected / denominator,
                           auction_exposure_floor=floor / denominator,
                           auction_exposure_ceiling=ceiling / denominator)
        for key, selection in selections.items():
            original = intents[key]
            limit_notional = sum(q * self._auction_sell_quote(original, q)[0].as_decimal()
                                 for q in selection.quantities)
            tail_notional = (original.quantity - selection.quantity) * marks[key]
            for index, quantity in enumerate(selection.quantities, start=1):
                if not self._within_auction_submit_time():
                    return
                intent = self._target_order_intent(key, original.context.target_qty)
                if intent is None or intent.side != OrderSide.SELL or intent.quantity < quantity:
                    return
                # Replan on the next pass if the executable quote moved during submission.
                # In particular a changed participation band can change the split's minimum.
                price, offset = self._auction_sell_quote(intent, quantity)
                planned_price, _ = self._auction_sell_quote(original, quantity)
                if (price != planned_price
                        or Decimal(str(intent.context.details["reference_price"])) != marks[key]):
                    return
                intent = replace(intent, price=price)
                virtual_qty = intent.context.details.get("reference_virtual_qty")
                if virtual_qty is not None:
                    intent.context.record(auction_participation=float(quantity / virtual_qty),
                                          auction_offset_bps=offset)
                value = quantity * marks[key]
                intent.context.record(
                    convergence_trigger=original.context.details.get("convergence_trigger"),
                    trading_date=current_date, splitter="AuctionSellAllocator",
                    auction_allocation_reason=selection.reason,
                    auction_allocated_notional=limit_notional,
                    auction_tail_notional=tail_notional,
                    auction_min_partial_sell_notional=self.config.auction_min_partial_sell_notional,
                    auction_minimum_overridden=selection.reason == "exposure_minimum_override",
                    auction_projected_ratio=(projected - value) / denominator,
                    auction_ratio_without_buy_fills=(value_without_buys - value) / denominator,
                    auction_exposure_floor=floor / denominator,
                    auction_exposure_ceiling=ceiling / denominator,
                    auction_estimated_commission=self._auction_order_splitter.commission(
                        quantity * intent.price.as_decimal()),
                )
                if self._execution_audit_sink is not None:
                    intent.context.record(audit_requested_qty=original.quantity,
                                          audit_allocated_slices=selection.quantities)
                if index == 1:
                    self._record_target(current_date, key, intent.context.target_qty, reason, intent.context)
                if not self._submit_order_quantity(current_date, intent, quantity, reason,
                                                   slice_index=index, slice_count=len(selection.quantities)):
                    return
                projected -= value
                value_without_buys -= value
                convergence["auction_projected_ratio_after_sell"] = projected / denominator

    def _allocate_auction_participation(self, intent: TargetOrderIntent, quantity: Decimal,
                                        budget: Decimal, allow_odd_lot: bool,
                                        minimum: Decimal) -> tuple[TargetOrderIntent, AuctionAllocation]:
        details = intent.context.details
        virtual_qty = details["reference_virtual_qty"]
        buy = intent.side == OrderSide.BUY
        # Higher bands contain every order larger than a valid order in a lower band.
        # Try each price against the same budget and verify the physical slice size.
        largest_band = auction_participation_band(quantity, virtual_qty)
        for band in range(largest_band, -1, -1):
            offset = self.config.auction_participation_bps[band]
            raw_price = auction_limit_price(
                details["reference_price"], float(intent.instrument.price_increment), offset,
                buy=buy, lower=details["price_limit_down"], upper=details["price_limit_up"],
            )
            price = intent.instrument.make_price(raw_price)
            quoted_price = Decimal(str(price))
            allocation = self._auction_order_splitter.allocate(
                intent.instrument, quantity, quoted_price, budget,
                allow_odd_lot=allow_odd_lot, min_order_notional=minimum,
            )
            if (allocation.quantities
                    and auction_participation_band(allocation.quantities[0], virtual_qty) > band):
                cap = (virtual_qty * AUCTION_PARTICIPATION_BANDS[band]).to_integral_value(rounding=ROUND_FLOOR)
                allocation = self._auction_order_splitter.allocate(
                    intent.instrument, cap, quoted_price, budget, min_order_notional=minimum,
                )
                if allocation.quantities and allocation.quantities[0] * quoted_price <= minimum:
                    continue
            if allocation.quantities and auction_participation_band(allocation.quantities[0], virtual_qty) == band:
                intent.context.record(
                    auction_participation=float(allocation.quantities[0] / virtual_qty),
                    auction_offset_bps=offset,
                )
                return replace(intent, price=price), allocation
        return intent, AuctionAllocation(reason="no_affordable_participation_order")

    def _converge_to_target(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
        ts_event: int | None = None,
        replacement: OrderDecisionLineage | None = None,
        *,
        timing: ConvergenceTiming | None = None,
    ) -> bool:
        owned = timing is None
        if timing is None:
            timing = self._execution_timing.request(current_date, trigger.value)
            self._execution_timing.start(timing)
        with self._execution_timing.activate(timing):
            self._execution_timing.mark("execution_started")
            timing.context["target_version"] = self._target_version
            if ts_event is not None:
                timing.context["trigger_ts_event"] = ts_event
            try:
                return self._run_convergence(current_date, trigger, ts_event, replacement)
            except Exception as exc:
                timing.status, timing.reason = "failed", "execution_exception"
                timing.context["error_type"] = type(exc).__name__
                raise
            finally:
                if owned:
                    self._emit_convergence(self._execution_timing.finish(timing))
                if timing.order_audit:
                    self._publish_execution_audit(timing.order_audit)

    def _run_convergence(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
        ts_event: int | None = None,
        replacement: OrderDecisionLineage | None = None,
    ) -> bool:
        """Run convergence after passing its window gate and acquiring its lock."""
        if self._replanning_blocked:
            self._execution_timing.skip("replanning")
            return False
        if self._trading_paused and not trigger.bypasses_pause:
            self._execution_timing.skip("trading_paused")
            return False
        submission_open = (self._within_auction_submit_time()
                           if trigger == ConvergenceTrigger.OPENING_AUCTION
                           else self._within_execution_window(ts_event))
        cancellation_open = (trigger != ConvergenceTrigger.OPENING_AUCTION
                             and self._within_cancel_window(ts_event))
        self._execution_timing.mark("window_checked")
        if not submission_open and not cancellation_open:
            self._execution_timing.skip("outside_execution_window")
            return False
        if submission_open and trigger != ConvergenceTrigger.OPENING_AUCTION:
            if self.check_replanning_trigger(current_date):
                return False
        # A manual convergence must not be silently dropped when the trading thread
        # holds the lock. Ordinary and pre-open triggers remain non-blocking.
        if trigger.waits_for_lock:
            acquired = self._converge_lock.acquire(timeout=5.0)
        else:
            acquired = self._converge_lock.acquire(blocking=False)
        if not acquired:
            self._execution_timing.skip("lock_busy")
            return False
        self._execution_timing.mark("lock_acquired")
        try:
            if self._replanning_blocked:
                return False
            if cancellation_open and not self._awaiting_pre_open_reconcile():
                self._reconcile_unfilled_orders(current_date)
            self._execution_timing.mark("cancel_check_finished")
            if not submission_open:
                self._execution_timing.active.reason = "cancellation_only"
                return True
            self._converge_to_target_locked(
                current_date=current_date,
                trigger=trigger,
                replacement=replacement,
            )
        finally:
            self._converge_lock.release()
        return True

    def check_replanning_trigger(self, trading_date: date) -> bool:
        """Model strategies override this hook; ordinary target execution is unchanged."""
        return False

    def _converge_to_target_locked(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
        replacement: OrderDecisionLineage | None = None,
    ) -> None:
        trigger_value = trigger.value
        if not self._target_version:
            self._execution_timing.skip("no_target_version")
            self.log.warning("target convergence skipped: no target version set")
            return
        if self._awaiting_pre_open_reconcile():
            self._execution_timing.skip("awaiting_reconciliation")
            # On restart the kernel rebuilds the cache, but the broker's authoritative
            # sellable/position view (mass status) arrives a little later via the
            # strategy-side pre-open reconcile. Converging in that window trades against
            # an uncorrected cache (e.g. a holding that looks under-held), which can
            # over-buy. Skip until the first mass-status report lands; on-bar / depth /
            # timer triggers will re-drive convergence right after it does.
            self.log.info(
                f"target convergence skipped: awaiting pre-open execution-state "
                f"reconciliation (trigger={trigger_value})",
                color=LogColor.BLUE,
            )
            return
        if self._target_version in self._achieved_versions:
            self._execution_timing.skip("target_already_achieved")
            self.log.info(
                f"target convergence skipped: already achieved version={self._target_version}",
                color=LogColor.GREEN,
            )
            return
        self._sellable_exhausted = {
            instrument_id: exhausted_date
            for instrument_id, exhausted_date in self._sellable_exhausted.items()
            if exhausted_date == current_date
        }
        if self._stop_time_reached():
            self._execution_timing.skip("stop_time_reached")
            self.log.info(
                f"target convergence stopped by stop_time={self.config.stop_time} "
                f"version={self._target_version}",
                color=LogColor.BLUE,
            )
            return
        self._execution_timing.mark("account_scan_started")
        self._log_account_sizing_snapshot(trigger_value)
        open_order_instruments = self._open_order_instruments()
        desired = self._desired_quantities()
        self._execution_timing.mark("account_scan_finished")
        sell_intents: dict[str, TargetOrderIntent] = {}
        buy_intents: dict[str, TargetOrderIntent] = {}
        # Per-instrument classification tally for the convergence summary log below.
        # Every desired instrument lands in exactly one action/skip bucket so we can
        # explain each cycle. Missing mandatory order inputs are logged as errors by
        # _target_order_intent and counted as intent_error here.
        skip_open_order: list[str] = []
        skip_frozen: list[str] = []
        skip_sellable_exhausted: list[str] = []
        skip_on_target: list[str] = []
        skip_intent_error: list[str] = []
        for instrument_id_text, target_qty in desired.items():
            if (self.config.auction_enabled and self._auction_execution_active
                    and instrument_id_text in self._auction_attempted):
                continue
            if instrument_id_text in open_order_instruments:
                skip_open_order.append(instrument_id_text)
                continue
            if instrument_id_text in self._frozen_instruments:
                skip_frozen.append(instrument_id_text)
                continue
            instrument_replacement = (
                replacement
                if replacement is not None
                and replacement.instrument_id == instrument_id_text
                else self._pending_replacements.get(instrument_id_text)
            )
            intent = self._target_order_intent(
                instrument_id_text,
                target_qty,
                replacement=instrument_replacement,
            )
            if intent is None:
                current_qty = self._current_quantity(InstrumentId.from_str(instrument_id_text))
                if current_qty == Decimal(str(target_qty)):
                    self._pending_replacements.pop(instrument_id_text, None)
                    skip_on_target.append(instrument_id_text)
                else:
                    skip_intent_error.append(instrument_id_text)
                continue
            intent.context.record(
                convergence_trigger=trigger_value,
                target_version=self._target_version,
                trading_date=current_date,
            )
            limit_reason = self._price_limit_reason(instrument_id_text, intent.side)
            if (not (self.config.auction_enabled and self._auction_execution_active)
                    and limit_reason is not None and str(self.config.limit_stop_mode) == "freeze_symbol"):
                intent.context.record(limit_reason=limit_reason, action="freeze_symbol")
                self._frozen_instruments[instrument_id_text] = limit_reason
                self._deferred_buys.pop(instrument_id_text, None)
                self._insufficient_funds.discard(instrument_id_text)
                skip_frozen.append(instrument_id_text)
                self.log.warning(
                    f"Freezing {instrument_id_text} for target version={self._target_version}: "
                    f"{limit_reason} intent_context={intent.context.log_text()}",
                )
                continue
            if intent.side == OrderSide.SELL:
                if self._sellable_exhausted.get(instrument_id_text) == current_date:
                    intent.context.record(action="skip", skip_reason="sellable_exhausted")
                    skip_sellable_exhausted.append(instrument_id_text)
                    continue
                intent.context.record(action="sell_target")
                sell_intents[instrument_id_text] = intent
            elif intent.side == OrderSide.BUY:
                intent.context.record(action="buy_target")
                buy_intents[instrument_id_text] = intent
            else:
                intent.context.record(action="skip", skip_reason="unsupported_side")
                skip_intent_error.append(instrument_id_text)

        self._execution_timing.mark("intents_finished")
        self._execution_timing.active.context.update(
            desired_count=len(desired), sell_intent_count=len(sell_intents),
            buy_intent_count=len(buy_intents),
        )
        self._log_convergence_summary(
            trigger=trigger_value,
            desired_count=len(desired),
            sell_intents=sell_intents,
            buy_intents=buy_intents,
            skip_open_order=skip_open_order,
            skip_frozen=skip_frozen,
            skip_sellable_exhausted=skip_sellable_exhausted,
            skip_on_target=skip_on_target,
            skip_intent_error=skip_intent_error,
        )

        self._execution_timing.mark("summary_finished")
        if self.config.auction_enabled and self._auction_execution_active:
            self._submit_auction_orders(current_date, buy_intents, sell_intents, self._target_reason)
            self._execution_timing.mark("auction_submit_finished")
        else:
            for instrument_id_text, intent in sorted(sell_intents.items()):
                self._record_target(current_date, instrument_id_text, intent.context.target_qty,
                                    self._target_reason, intent.context)
                self._submit_target_quantity(current_date, intent, self._target_reason)
            self._execution_timing.mark("sells_finished")
            if buy_intents:
                self._submit_buys_within_cash(current_date, buy_intents, self._target_reason)
            self._execution_timing.mark("buys_finished")

        if self._target_achieved():
            self._achieved_versions.add(self._target_version)
            self.log.info(
                f"target achieved version={self._target_version} trigger={trigger_value} "
                f"count={len(self._target_quantities)}",
                color=LogColor.GREEN,
            )

        self._execution_timing.mark("achievement_check_finished")

    def _desired_quantities(self) -> dict[str, Decimal]:
        desired = dict(self._target_quantities)
        if not bool(self.config.exit_non_targets):
            return desired
        for instrument_id in self._held_instrument_ids():
            desired.setdefault(instrument_id, Decimal("0"))
        return desired

    def _held_instrument_ids(self) -> set[str]:
        result: set[str] = set()
        try:
            open_positions = self.cache.positions_open()
        except Exception:
            open_positions = []
        for position in open_positions:
            try:
                if not position.is_long:
                    continue
                instrument_id = position.instrument_id
            except Exception:
                continue
            if self._current_quantity(instrument_id) > 0:
                result.add(str(instrument_id))
        for instrument_id in self._instrument_ids:
            if self._current_quantity(instrument_id) > 0:
                result.add(str(instrument_id))
        return result

    def _log_convergence_summary(
        self,
        *,
        trigger: str,
        desired_count: int,
        sell_intents: dict[str, TargetOrderIntent],
        buy_intents: dict[str, TargetOrderIntent],
        skip_open_order: list[str],
        skip_frozen: list[str],
        skip_sellable_exhausted: list[str],
        skip_on_target: list[str],
        skip_intent_error: list[str],
    ) -> None:
        estimated_buy_cost = Decimal("0")
        unknown_buy_cost = 0
        for instrument_id_text, intent in buy_intents.items():
            cost = self._estimated_buy_cost(instrument_id_text, intent.context.target_qty)
            if cost is None:
                unknown_buy_cost += 1
                continue
            estimated_buy_cost += cost

        free_cash = self._free_cash()
        reserved_buy_cash = self._open_buy_order_notional()
        available_buy_cash: Decimal | None
        cash_gap: Decimal | None
        if free_cash is None:
            available_buy_cash = None
            cash_gap = None
        else:
            buffer_pct = max(0.0, float(self.config.cash_buffer_percent))
            available_buy_cash = free_cash * Decimal(str(1.0 - min(buffer_pct, 1.0)))
            if reserved_buy_cash > 0:
                available_buy_cash = max(Decimal("0"), available_buy_cash - reserved_buy_cash)
            cash_gap = max(Decimal("0"), estimated_buy_cost - available_buy_cash)

        self.log.info(
            "Target convergence summary "
            f"trigger={trigger} version={self._target_version} desired={desired_count} "
            f"sell_targets={len(sell_intents)} buy_targets={len(buy_intents)} "
            f"open_order={len(skip_open_order)} frozen={len(skip_frozen)} "
            f"sellable_exhausted={len(skip_sellable_exhausted)} "
            f"intent_error={len(skip_intent_error)} "
            f"on_target={len(skip_on_target)} "
            f"deferred_buys={len(self._deferred_buys)} "
            f"insufficient_funds={len(self._insufficient_funds)} "
            f"estimated_buy_cost={estimated_buy_cost} unknown_buy_cost={unknown_buy_cost} "
            f"free_cash={free_cash} reserved_buy_cash={reserved_buy_cash} "
            f"available_buy_cash={available_buy_cash} cash_gap={cash_gap} "
            f"intent_error_instruments={self._instrument_list_sample(skip_intent_error)} "
            f"open_order_instruments={self._instrument_list_sample(skip_open_order)} "
            f"frozen_instruments={self._instrument_list_sample(skip_frozen)} "
            f"sellable_exhausted_instruments={self._instrument_list_sample(skip_sellable_exhausted)}",
            color=LogColor.BLUE,
        )

    @staticmethod
    def _instrument_list_sample(instruments: list[str], limit: int = 8) -> str:
        if not instruments:
            return "[]"
        ordered = sorted(instruments)
        shown = ", ".join(ordered[:limit])
        remaining = len(ordered) - limit
        if remaining > 0:
            shown = f"{shown}, ...(+{remaining})"
        return f"[{shown}]"

    def _price_limit_reason(self, instrument_id_text: str, side: OrderSide) -> str | None:
        snapshot = self._market_status.get(instrument_id_text)
        price = None if snapshot is None else snapshot.last_price
        if price is None or price <= 0:
            return None
        up_limit, down_limit = self._price_limits(instrument_id_text)
        if side == OrderSide.BUY:
            return price_limit_state(price, up_limit, None)
        if side == OrderSide.SELL:
            return price_limit_state(price, None, down_limit)
        return None

    def _target_achieved(self) -> bool:
        if self._open_order_instruments():
            return False
        if self._deferred_buys or self._insufficient_funds:
            return False
        desired = self._desired_quantities()
        for instrument_id_text, target_qty in desired.items():
            if instrument_id_text in self._frozen_instruments:
                continue
            current_qty = self._current_quantity(InstrumentId.from_str(instrument_id_text))
            if current_qty != Decimal(str(target_qty)):
                return False
        return True

    def _reconcile_unfilled_orders(self, trading_date: date) -> None:
        if not self._within_cancel_window():
            return
        now = int(self.clock.timestamp_ns())
        try:
            open_orders = self.cache.orders_open(strategy_id=self.id)
        except Exception:
            open_orders = []
        for order in open_orders:
            client_order_id = str(order.client_order_id)
            instrument_id_text = str(order.instrument_id)
            if client_order_id in self._rejected_order_ids:
                continue
            try:
                if order.is_pending_cancel:
                    continue
            except Exception:
                pass
            if self._at_price_limit(order):
                continue

            instrument = self.cache.instrument(order.instrument_id)
            if instrument is None:
                self.log.warning(
                    f"Cannot evaluate cancel for {client_order_id}: missing instrument "
                    f"{instrument_id_text}",
                )
                continue
            state = self._order_quote_states.get(client_order_id)
            if state is None:
                state = OrderQuoteState(
                    source_ts_event=None,
                    source_ts_init=None,
                    source_same_side_best=None,
                    recovered=True,
                )
                self._order_quote_states[client_order_id] = state
            leaves_qty = self._decimal_quantity(order.leaves_qty)
            price_context = self._build_price_context(
                instrument,
                order.instrument_id,
                order.side,
                leaves_qty,
            )
            book_valid, book_reason, book_age_ms = self._execution_book_validation(
                price_context,
                max_age_secs=self.config.cancel_book_max_age_secs,
                purpose="cancel check",
                for_cancel=True,
            )
            if not book_valid:
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code=book_reason,
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                )
                continue
            current_ts_event = int(price_context.ts_event or 0)
            if state.source_ts_event is not None and current_ts_event == state.source_ts_event:
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="same_book_event",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                )
                continue

            current_best = (
                price_context.best_bid
                if order.side == OrderSide.BUY
                else price_context.best_ask
            )
            if current_best is None:
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="missing_same_side_best",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                )
                continue
            order_price = Decimal(str(order.price))
            current_best_price = Decimal(str(current_best))
            half_tick = Decimal(str(instrument.price_increment)) / Decimal("2")
            source_best_unchanged = (
                state.source_same_side_best is not None
                and abs(current_best_price - state.source_same_side_best) <= half_tick
            )
            if abs(current_best_price - order_price) <= half_tick or source_best_unchanged:
                had_mismatch = state.mismatch_since_ns is not None
                state.mismatch_since_ns = None
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type=("MISMATCH_CLEARED" if had_mismatch else "CANCEL_SUPPRESSED"),
                    decision_status=("cleared" if had_mismatch else "suppressed"),
                    reason_code=(
                        "source_best_unchanged"
                        if source_best_unchanged
                        else "order_at_current_best"
                    ),
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                )
                continue
            if state.mismatch_since_ns is None:
                state.mismatch_since_ns = now
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="MISMATCH_STARTED",
                    decision_status="observing",
                    reason_code="same_side_price_mismatch",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                )
                continue
            mismatch_age_ns = now - state.mismatch_since_ns
            cancel_delay_ns = int(
                float(self.config.price_mismatch_cancel_delay_secs) * 1_000_000_000,
            )
            if mismatch_age_ns < cancel_delay_ns:
                continue

            if self._partial_buy_has_untradeable_remainder(order):
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="invalid_replacement_quantity",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                    mismatch_age_ns=mismatch_age_ns,
                )
                self.log.warning(
                    "Keeping partially filled BUY open because its replacement "
                    "quantity would be invalid: "
                    f"client_order_id={client_order_id}, "
                    f"instrument_id={instrument_id_text}, "
                    f"filled_qty={order.filled_qty}, "
                    f"leaves_qty={order.leaves_qty}",
                )
                continue

            fill_stats = self._cancel_fill_stats(order)
            if not fill_stats.history_complete:
                decision = self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="partial_fill_history_unavailable",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                    mismatch_age_ns=mismatch_age_ns,
                    fill_stats=fill_stats,
                    error=fill_stats.history_error,
                )
                if decision is not None:
                    self.log.error(
                        "Keeping order open because its fill history cannot be verified: "
                        f"client_order_id={client_order_id}, "
                        f"instrument_id={instrument_id_text}, "
                        f"order_filled_qty={fill_stats.order_filled_qty}, "
                        f"event_filled_qty={fill_stats.event_filled_qty}, "
                        f"error={fill_stats.history_error}",
                    )
                continue
            leaves_notional = leaves_qty * order_price
            if leaves_notional < Decimal(str(self.config.small_leaves_notional_threshold)):
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="small_leaves_notional",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                    mismatch_age_ns=mismatch_age_ns,
                    fill_stats=fill_stats,
                    leaves_notional=leaves_notional,
                )
                continue
            partial_fill_threshold = Decimal(
                str(self.config.partial_fill_notional_threshold),
            )
            grace_ns = int(
                float(self.config.partial_fill_cancel_grace_secs) * 1_000_000_000,
            )
            if (
                Decimal("0") < fill_stats.filled_notional < partial_fill_threshold
                and fill_stats.latest_fill_ts_init is not None
                and now - fill_stats.latest_fill_ts_init < grace_ns
            ):
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_SUPPRESSED",
                    decision_status="suppressed",
                    reason_code="partial_fill_grace",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                    mismatch_age_ns=mismatch_age_ns,
                    fill_stats=fill_stats,
                    leaves_notional=leaves_notional,
                )
                continue

            cancel_decision = self._record_cancel_decision(
                trading_date=trading_date,
                order=order,
                state=state,
                decision_type="CANCEL_REQUESTED",
                decision_status="requested",
                reason_code="same_side_price_mismatch",
                decision_ns=now,
                price_context=price_context,
                book_reason=book_reason,
                book_age_ms=book_age_ms,
                mismatch_age_ns=mismatch_age_ns,
                fill_stats=fill_stats,
                leaves_notional=leaves_notional,
            )
            try:
                self.cancel_order(order)
            except Exception as exc:
                self._record_cancel_decision(
                    trading_date=trading_date,
                    order=order,
                    state=state,
                    decision_type="CANCEL_FAILED",
                    decision_status="failed",
                    reason_code="cancel_order_exception",
                    decision_ns=now,
                    price_context=price_context,
                    book_reason=book_reason,
                    book_age_ms=book_age_ms,
                    mismatch_age_ns=mismatch_age_ns,
                    fill_stats=fill_stats,
                    leaves_notional=leaves_notional,
                    parent_decision_id=(
                        None if cancel_decision is None else cancel_decision.decision_id
                    ),
                    error=str(exc),
                    deduplicate=False,
                )
                self.log.warning(f"cancel_order failed for {client_order_id}: {exc}")
                continue
            intent_context = self._order_intent_contexts.get(client_order_id)
            if intent_context is None:
                intent_context = self._intent_context_from_order(
                    order=order,
                    target_qty=self._target_quantities.get(instrument_id_text, Decimal("0")),
                )
            intent_context.record(
                cancel_reason="same_side_price_mismatch",
                canceled_order_id=client_order_id,
                source_book_ts_event=state.source_ts_event,
                source_same_side_best=state.source_same_side_best,
                current_book_ts_event=current_ts_event,
                current_same_side_best=current_best_price,
                order_price=order_price,
                mismatch_age_secs=mismatch_age_ns / 1_000_000_000,
                recovered_order=state.recovered,
                book_validation=book_reason,
                book_age_ms=book_age_ms,
                filled_notional=fill_stats.filled_notional,
                leaves_notional=leaves_notional,
            )
            self._forget_submitted_order(client_order_id)
            self._record_order(
                trading_date=trading_date,
                instrument_id=instrument_id_text,
                side="buy" if order.side == OrderSide.BUY else "sell",
                quantity=0,
                target_qty=self._target_quantities.get(instrument_id_text, Decimal("0")),
                status="canceled",
                reason="same_side_price_mismatch",
                order_id=client_order_id,
                intent_context=intent_context,
            )

    def _record_cancel_decision(
        self,
        *,
        trading_date: date,
        order: Any,
        state: OrderQuoteState,
        decision_type: str,
        decision_status: str,
        reason_code: str,
        decision_ns: int,
        price_context: PriceContext,
        book_reason: str,
        book_age_ms: float | None,
        mismatch_age_ns: int | None = None,
        fill_stats: OrderFillStats | None = None,
        leaves_notional: Decimal | None = None,
        parent_decision_id: str | None = None,
        error: str | None = None,
        deduplicate: bool = True,
    ) -> OrderDecisionEvent | None:
        state_key = f"{decision_type}:{reason_code}"
        if deduplicate and state.last_decision_state == state_key:
            return None
        state.last_decision_state = state_key
        client_order_id = str(order.client_order_id)
        instrument_id_text = str(order.instrument_id)
        intent_context = self._order_intent_contexts.get(client_order_id)
        if intent_context is None:
            intent_context = self._intent_context_from_order(
                order=order,
                target_qty=self._target_quantities.get(instrument_id_text, Decimal("0")),
            )
        lineage = self._order_decision_lineages.get(client_order_id)
        if lineage is None:
            lineage = OrderDecisionLineage(
                intent_id=intent_context.intent_id,
                order_chain_id=client_order_id,
                client_order_id=client_order_id,
                instrument_id=instrument_id_text,
                side=order.side,
            )
            self._order_decision_lineages[client_order_id] = lineage
        current_best = (
            price_context.best_bid
            if order.side == OrderSide.BUY
            else price_context.best_ask
        )
        stats = fill_stats or self._cancel_fill_stats(order)
        cancel_context: dict[str, Any] = {
            "source_book": {
                "ts_event": state.source_ts_event,
                "ts_init": state.source_ts_init,
                "same_side_best": state.source_same_side_best,
            },
            "current_book": {
                "ts_event": price_context.ts_event,
                "ts_init": price_context.ts_init,
                "same_side_best": current_best,
                "book_validation": book_reason,
                "book_age_ms": book_age_ms,
                "observed_ns": price_context.observed_ns,
                "captured_ns": price_context.captured_ns,
                "book_source": price_context.book_source,
            },
            "order_price": order.price,
            "mismatch_since_ns": state.mismatch_since_ns,
            "mismatch_age_ms": (
                None if mismatch_age_ns is None else mismatch_age_ns / 1_000_000
            ),
            "filled_notional": stats.filled_notional,
            "event_filled_qty": stats.event_filled_qty,
            "order_filled_qty": stats.order_filled_qty,
            "latest_fill_ts_init": stats.latest_fill_ts_init,
            "fill_history_complete": stats.history_complete,
            "fill_history_error": stats.history_error,
            "leaves_notional": leaves_notional,
            "recovered_order": state.recovered,
            "thresholds": {
                "cancel_delay_secs": self.config.price_mismatch_cancel_delay_secs,
                "cancel_check_interval_secs": self.config.resubmit_check_interval_secs,
                "cancel_book_max_age_secs": self.config.cancel_book_max_age_secs,
                "partial_fill_grace_secs": self.config.partial_fill_cancel_grace_secs,
                "partial_fill_notional_threshold": self.config.partial_fill_notional_threshold,
                "small_leaves_notional_threshold": self.config.small_leaves_notional_threshold,
            },
        }
        if error is not None:
            cancel_context["error"] = error
        return self._emit_order_decision(
            trading_date=trading_date,
            intent_context=intent_context,
            decision_type=decision_type,
            decision_status=decision_status,
            reason_code=reason_code,
            decision_ns=decision_ns,
            lineage=lineage,
            client_order_id=client_order_id,
            parent_decision_id=parent_decision_id,
            order_qty=self._decimal_quantity(order.leaves_qty),
            order_price=order.price,
            policy_name="SameSidePriceMismatchCancelPolicy",
            context={"cancel": cancel_context},
        )

    def _order_fill_stats(self, order: Any) -> OrderFillStats:
        filled_notional = Decimal("0")
        event_filled_qty = Decimal("0")
        latest_fill_ts_init: int | None = None
        for event in order.events:
            if not isinstance(event, OrderFilled):
                continue
            quantity = Decimal(str(event.last_qty.as_decimal()))
            price = Decimal(str(event.last_px.as_decimal()))
            if quantity <= 0 or price <= 0:
                raise ValueError(
                    "OrderFilled must have positive last_qty and last_px "
                    f"(client_order_id={order.client_order_id})",
                )
            event_filled_qty += quantity
            filled_notional += quantity * price
            ts_init = int(event.ts_init)
            if ts_init > 0:
                latest_fill_ts_init = max(latest_fill_ts_init or 0, ts_init)
        return OrderFillStats(
            filled_notional=filled_notional,
            latest_fill_ts_init=latest_fill_ts_init,
            event_filled_qty=event_filled_qty,
        )

    def _cancel_fill_stats(self, order: Any) -> OrderFillStats:
        """Read Nautilus interfaces strictly; classify only semantic history gaps."""
        order_filled_qty = Decimal(str(order.filled_qty.as_decimal()))
        stats = self._order_fill_stats(order)
        history_error = None
        if stats.event_filled_qty != order_filled_qty:
            history_error = (
                "fill quantity mismatch: "
                f"order={order_filled_qty}, events={stats.event_filled_qty}"
            )
        elif order_filled_qty > 0 and stats.latest_fill_ts_init is None:
            history_error = "positive filled_qty has no fill event ts_init"
        return OrderFillStats(
            filled_notional=stats.filled_notional,
            latest_fill_ts_init=stats.latest_fill_ts_init,
            event_filled_qty=stats.event_filled_qty,
            order_filled_qty=order_filled_qty,
            history_complete=history_error is None,
            history_error=history_error,
        )

    def _partial_buy_has_untradeable_remainder(self, order: Any) -> bool:
        if order.side != OrderSide.BUY:
            return False
        filled_qty = self._decimal_quantity(order.filled_qty)
        leaves_qty = self._decimal_quantity(order.leaves_qty)
        if filled_qty <= 0 or leaves_qty <= 0:
            return False
        instrument = self.cache.instrument(order.instrument_id)
        if instrument is None:
            raise ValueError(
                f"Missing instrument for open order {order.client_order_id}: "
                f"{order.instrument_id}",
            )
        rules = LimitOrderQuantityRules.from_instrument(instrument)
        return not rules.is_valid(leaves_qty)

    def _submit_buys_within_cash(
        self,
        trading_date: date,
        buy_intents: dict[str, TargetOrderIntent],
        reason: str,
    ) -> None:
        if not buy_intents:
            return
        free_cash = self._free_cash()
        if free_cash is None:
            for instrument_id, intent in buy_intents.items():
                target_qty = intent.context.target_qty
                intent.context.record(
                    cash_gate="missing_free_cash",
                    trading_date=trading_date,
                )
                self._deferred_buys[instrument_id] = target_qty
                self._record_order(
                    trading_date,
                    instrument_id,
                    "buy",
                    0,
                    target_qty,
                    "deferred",
                    "missing_free_cash",
                    intent_context=intent.context,
                )
            return
        original_free_cash = free_cash
        buffer_pct = max(0.0, float(self.config.cash_buffer_percent))
        if buffer_pct > 0:
            free_cash = free_cash * Decimal(str(1.0 - min(buffer_pct, 1.0)))
        reserved_buy_cash = self._open_buy_order_notional()
        if reserved_buy_cash > 0:
            free_cash = max(Decimal("0"), free_cash - reserved_buy_cash)
        ordered_candidates = sorted(
            buy_intents,
            key=lambda i: buy_intents[i].context.target_qty,
            reverse=True,
        )
        for candidate_index, instrument_id in enumerate(ordered_candidates):
            intent = buy_intents[instrument_id]
            target_qty = intent.context.target_qty
            intent.context.record(
                cash_gate="evaluating",
                cash_gate_index=candidate_index,
                free_cash_initial=original_free_cash,
                cash_buffer_percent=buffer_pct,
                reserved_buy_cash=reserved_buy_cash,
                available_cash_before_candidate=free_cash,
                trading_date=trading_date,
            )
            if instrument_id in self._insufficient_funds:
                intent.context.record(
                    cash_gate="deferred",
                    defer_reason="insufficient_funds_backoff",
                )
                self._deferred_buys[instrument_id] = target_qty
                self._audit_cash_gate(trading_date, intent.context, "insufficient_funds_backoff",
                                      free_cash)
                continue
            if intent.side != OrderSide.BUY:
                continue
            slices = self._order_slices(intent)
            intent.context.record(slice_count=len(slices))
            if not slices:
                skip_reason = intent.context.details.get("skip_reason", "no_legal_order_quantity")
                intent.context.record(cash_gate="skipped", skip_reason=skip_reason)
                self._deferred_buys.pop(instrument_id, None)
                self._record_order(
                    trading_date,
                    instrument_id,
                    "buy",
                    0,
                    target_qty,
                    "skipped",
                    skip_reason,
                    intent_context=intent.context,
                )
                continue
            submitted_any = False
            for slice_index, quantity in enumerate(slices):
                est_cost = self._estimated_order_cost(quantity, intent.price)
                intent.context.record(
                    slice_index=slice_index,
                    slice_quantity=quantity,
                    slice_estimated_cost=est_cost,
                    available_cash_before_slice=free_cash,
                )
                if est_cost > free_cash:
                    self._deferred_buys[instrument_id] = target_qty
                    intent.context.record(
                        cash_gate="deferred",
                        defer_reason="insufficient_cash",
                        available_cash_at_defer=free_cash,
                        deferred_slice_index=slice_index,
                    )
                    self._record_order(
                        trading_date,
                        instrument_id,
                        "buy",
                        0,
                        target_qty,
                        "deferred",
                        "insufficient_cash",
                        intent_context=intent.context,
                    )
                    break
                if not submitted_any:
                    self._record_target(trading_date, instrument_id, target_qty, reason, intent.context)
                submitted = self._submit_order_quantity(
                    trading_date=trading_date,
                    intent=intent,
                    quantity=quantity,
                    reason=reason,
                    slice_index=slice_index,
                    slice_count=len(slices),
                )
                if not submitted:
                    break
                submitted_any = True
                free_cash -= est_cost
                intent.context.record(
                    cash_gate="submitted",
                    available_cash_after_slice=free_cash,
                )
            if not submitted_any and instrument_id not in self._deferred_buys:
                self._deferred_buys[instrument_id] = target_qty
                intent.context.record(cash_gate="deferred", defer_reason="no_slice_submitted")

    def _target_order_intent(
        self,
        instrument_id_text: str,
        target_qty: Decimal,
        replacement: OrderDecisionLineage | None = None,
    ) -> TargetOrderIntent | None:
        intent_started = self._execution_timing.point()
        execution_timing = {"intent_started_ns": intent_started.timestamp_ns}
        instrument_id = InstrumentId.from_str(instrument_id_text)
        current_qty = self._current_quantity(instrument_id)
        target_qty = Decimal(str(target_qty))
        delta_qty = target_qty - current_qty
        if target_qty <= 0:
            if current_qty <= 0:
                return None
            quantity = abs(current_qty)
            side = OrderSide.SELL
        else:
            if delta_qty == 0:
                return None
            side = OrderSide.BUY if delta_qty > 0 else OrderSide.SELL
            quantity = abs(delta_qty)
        if replacement is not None and replacement.side != side:
            pending = self._pending_replacements.get(instrument_id_text)
            if pending is not None and pending.client_order_id == replacement.client_order_id:
                self._pending_replacements.pop(instrument_id_text, None)
            replacement = None

        instrument = self.cache.instrument(instrument_id)
        if instrument is None:
            self.log.error(
                f"Cannot create target order intent for {instrument_id_text}: missing instrument",
            )
            return None

        if self.config.auction_enabled and self._auction_execution_active:
            reference, reference_details = self._select_opening_auction_reference(instrument_id_text)
            if reference is None:
                self.log.warning(
                    f"Auction skipped: no valid reference for {instrument_id_text} "
                    f"candidates={IntentContext._format_value(reference_details)}",
                )
                return None
            if self._is_suspended_status(instrument_id_text):
                return None
            offset_bps = (self.config.auction_buy_offset_bps if side == OrderSide.BUY
                          else self.config.auction_sell_offset_bps)
            if reference.virtual_qty is not None:
                offset_bps = self.config.auction_participation_bps[
                    auction_participation_band(quantity, reference.virtual_qty)]
            up_limit, down_limit = self._price_limits(instrument_id_text)
            if (up_limit is None or down_limit is None
                    or not all(math.isfinite(p) and p > 0 for p in (up_limit, down_limit))
                    or down_limit > up_limit):
                self.log.warning(f"Auction skipped: missing price limits for {instrument_id_text}")
                return None
            raw = auction_limit_price(
                reference.price, float(instrument.price_increment), offset_bps,
                buy=side == OrderSide.BUY, lower=down_limit, upper=up_limit,
            )
            if raw <= 0:
                return None
            context = IntentContext(instrument_id_text, target_qty, current_qty, delta_qty,
                                    None, "AuctionOffset", self._execution_intent_id(instrument_id_text))
            captured = self._execution_timing.point()
            execution_timing.update(reference_captured_ns=captured.timestamp_ns)
            context.details.update(reference_details)
            context.record(execution_phase="opening_auction", reference_price=reference.price,
                           reference_ts_event=reference.ts_event, reference_ts_init=reference.ts_init,
                           price_source=reference.source, target_version=self._target_version,
                           prediction_rank=self.auction_session.ranks.get(instrument_id_text))
            if reference.virtual_qty is not None:
                context.record(reference_virtual_qty=reference.virtual_qty,
                               price_limit_down=down_limit, price_limit_up=up_limit)
            pricing_finished = self._execution_timing.point()
            execution_timing.update(
                pricing_finished_ns=pricing_finished.timestamp_ns,
                intent_duration_ns=pricing_finished.monotonic_ns - intent_started.monotonic_ns,
            )
            context.record(execution_timing=execution_timing)
            return TargetOrderIntent(instrument_id, instrument, side, quantity,
                                     instrument.make_price(raw), context)
        book_context_started = self._execution_timing.point()
        price_context = self._build_price_context(instrument, instrument_id, side, quantity)
        book_context_finished = self._execution_timing.point()
        execution_timing.update(
            book_context_started_ns=book_context_started.timestamp_ns,
            book_context_finished_ns=book_context_finished.timestamp_ns,
            book_context_duration_ns=book_context_finished.monotonic_ns - book_context_started.monotonic_ns,
        )
        pricer = self._pricer_for_side(side)
        validation_started = self._execution_timing.point()
        book_valid, book_reason, book_age_ms = self._execution_book_validation(
            price_context,
            max_age_secs=self.config.submission_book_max_age_secs,
            purpose="order submission",
            timing=execution_timing,
        )
        validation_finished = self._execution_timing.point()
        execution_timing.update(
            validation_finished_ns=validation_finished.timestamp_ns,
            validation_duration_ns=validation_finished.monotonic_ns - validation_started.monotonic_ns,
        )
        same_side_best = (
            price_context.best_bid
            if side == OrderSide.BUY
            else price_context.best_ask
        )
        improvement_threshold = Decimal(
            str(self.config.same_side_price_improvement_threshold),
        )
        price_improvement_applied = (
            book_valid
            and same_side_best is not None
            and Decimal(str(same_side_best)) >= improvement_threshold
        )
        pricing_started = self._execution_timing.point()
        raw_price = pricer.compute(price_context) if book_valid else None
        computed_price = raw_price
        price_clamp_reason = None
        if raw_price is not None and raw_price > 0:
            up_limit, down_limit = self._price_limits(instrument_id_text)
            if side == OrderSide.BUY and up_limit is not None:
                if raw_price > up_limit:
                    price_clamp_reason = "exchange_up_limit"
                raw_price = min(raw_price, up_limit)
            elif side == OrderSide.SELL and down_limit is not None:
                if raw_price < down_limit:
                    price_clamp_reason = "exchange_down_limit"
                raw_price = max(raw_price, down_limit)
        price = None if raw_price is None or raw_price <= 0 else instrument.make_price(raw_price)
        pricing_finished = self._execution_timing.point()
        execution_timing.update(
            pricing_started_ns=pricing_started.timestamp_ns,
            pricing_finished_ns=pricing_finished.timestamp_ns,
            pricing_duration_ns=pricing_finished.monotonic_ns - pricing_started.monotonic_ns,
        )
        context = IntentContext(
            instrument_id=instrument_id_text,
            target_qty=target_qty,
            current_qty=current_qty,
            delta_qty=delta_qty,
            price_context=price_context,
            pricer_class=pricer.__class__.__name__,
            intent_id=(
                replacement.intent_id
                if replacement is not None
                else self._execution_intent_id(instrument_id_text)
            ),
        )
        context.record(
            side=side.name,
            execution_phase="continuous",
            execution_timing=execution_timing,
            intent_quantity=quantity,
            limit_price=price,
            computed_price=computed_price,
            price_clamp_reason=price_clamp_reason,
            target_version=self._target_version,
            book_validation=book_reason,
            book_age_ms=book_age_ms,
            submission_book_max_age_secs=self.config.submission_book_max_age_secs,
            same_side_best=same_side_best,
            same_side_price_improvement_threshold=improvement_threshold,
            price_improvement_applied=price_improvement_applied,
        )
        intent_finished = self._execution_timing.point()
        execution_timing.update(
            intent_finished_ns=intent_finished.timestamp_ns,
            intent_duration_ns=intent_finished.monotonic_ns - intent_started.monotonic_ns,
        )
        if price is None:
            price_skip_reason = (
                book_reason
                if not book_valid
                else (
                    "missing_same_side_best"
                    if same_side_best is None
                    else "invalid_computed_price"
                )
            )
            self._emit_order_decision(
                trading_date=self._clock_date(),
                intent_context=context,
                decision_type="PRICE_SKIPPED",
                decision_status="skipped",
                reason_code=price_skip_reason,
                lineage=replacement,
                trigger_client_order_id=(
                    replacement.client_order_id if replacement is not None else None
                ),
                order_qty=quantity,
                policy_name=pricer.__class__.__name__,
            )
            self.log.warning(
                f"Cannot create target order intent for {instrument_id_text}: no executable price "
                f"side={side.name} quantity={quantity} target_qty={target_qty} current_qty={current_qty} "
                f"intent_context={context.log_text()}",
            )
            return None
        return TargetOrderIntent(
            instrument_id,
            instrument,
            side,
            quantity,
            price,
            context,
            replacement,
        )

    def _order_slices(self, intent: TargetOrderIntent) -> list[Decimal]:
        rules = LimitOrderQuantityRules.from_instrument(intent.instrument)
        quantity = Decimal(str(intent.quantity))
        slices = self._order_splitter.split(
            instrument=intent.instrument,
            quantity=quantity,
            price=Decimal(str(intent.price)),
            allow_odd_lot=intent.side == OrderSide.SELL and quantity == intent.context.current_qty,
        )
        if intent.side == OrderSide.BUY and self.config.continuous_buy_min_notional > 0:
            price = Decimal(str(intent.price))
            minimum = self.config.continuous_buy_min_notional
            small_slices = tuple(q for q in slices if q * price <= minimum)
            slices = [q for q in slices if q * price > minimum]
            intent.context.record(minimum_buy_notional=minimum, skipped_buy_slices=small_slices)
            if small_slices and not slices:
                intent.context.record(skip_reason="continuous_buy_below_min_notional",
                                      order_notional=quantity * price)
        intent.context.record(
            min_order_quantity=rules.min_quantity,
            max_order_quantity=rules.max_quantity,
            order_quantity_increment=rules.quantity_increment,
            untradeable_quantity=quantity - sum(slices, Decimal("0")),
        )
        return slices

    def _intent_context_from_order(self, order: Any, target_qty: Decimal) -> IntentContext:
        instrument_id = getattr(order, "instrument_id")
        instrument_id_text = str(instrument_id)
        current_qty = self._current_quantity(instrument_id)
        target_qty = Decimal(str(target_qty))
        side = getattr(order, "side", OrderSide.NO_ORDER_SIDE)
        raw_quantity = getattr(order, "quantity", Decimal("0"))
        quantity = self._decimal_quantity(raw_quantity)
        instrument = self.cache.instrument(instrument_id)
        price_context = None
        pricer_class = None
        if instrument is not None and side in {OrderSide.BUY, OrderSide.SELL}:
            price_context = self._build_price_context(instrument, instrument_id, side, quantity)
            pricer_class = self._pricer_for_side(side).__class__.__name__
        context = IntentContext(
            instrument_id=instrument_id_text,
            target_qty=target_qty,
            current_qty=current_qty,
            delta_qty=target_qty - current_qty,
            price_context=price_context,
            pricer_class=pricer_class,
            intent_id=self._execution_intent_id(instrument_id_text),
        )
        context.record(
            side=getattr(side, "name", str(side)),
            intent_quantity=quantity,
            limit_price=getattr(order, "price", None),
            target_version=self._target_version,
            context_source="order_record",
            order_id=str(getattr(order, "client_order_id", "")),
        )
        return context

    @staticmethod
    def _estimated_order_cost(quantity: Decimal, price: Any) -> Decimal:
        return Decimal(str(quantity)) * Decimal(str(price))

    def _estimated_buy_cost(self, instrument_id_text: str, target_qty: Decimal) -> Decimal | None:
        instrument_id = InstrumentId.from_str(instrument_id_text)
        instrument = self.cache.instrument(instrument_id)
        open_price = self._today_open.get(instrument_id_text)
        if instrument is None or open_price is None or open_price <= 0:
            return None
        current_qty = self._current_quantity(instrument_id)
        delta_qty = Decimal(str(target_qty)) - current_qty
        if delta_qty <= 0:
            return Decimal("0")
        return Decimal(str(delta_qty)) * Decimal(str(open_price))

    def _submit_target_quantity(
        self,
        trading_date: date,
        intent: TargetOrderIntent,
        reason: str,
    ) -> bool:
        instrument_id_text = str(intent.instrument_id)
        target_qty = intent.context.target_qty
        if self.cache.instrument(intent.instrument_id) is None:
            self.log.error(f"Cannot submit target quantity for {instrument_id_text}: missing instrument")
            self._record_order(
                trading_date,
                instrument_id_text,
                "buy",
                0,
                target_qty,
                "rejected",
                "missing_instrument",
                intent_context=intent.context,
            )
            return False
        slices = self._order_slices(intent)
        intent.context.record(
            submit_path="target_quantity",
            trading_date=trading_date,
            slice_count=len(slices),
        )
        if not slices:
            self._record_order(
                trading_date,
                instrument_id_text,
                intent.side.name.lower(),
                0,
                target_qty,
                "skipped",
                intent.context.details.get("skip_reason", "no_legal_order_quantity"),
                intent_context=intent.context,
            )
            return False
        submitted_any = False
        for slice_index, quantity in enumerate(slices):
            submitted = self._submit_order_quantity(
                trading_date=trading_date,
                intent=intent,
                quantity=quantity,
                reason=reason,
                slice_index=slice_index,
                slice_count=len(slices),
            )
            submitted_any = submitted_any or submitted
        return submitted_any

    def _submit_order_quantity(
        self,
        trading_date: date,
        intent: TargetOrderIntent,
        quantity: Decimal,
        reason: str,
        slice_index: int | None = None,
        slice_count: int | None = None,
    ) -> bool:
        if self._replanning_blocked:
            return False
        slice_started = self._execution_timing.point()
        # Each slice owns its timing map, while sharing the immutable price inputs.
        execution_timing = dict(intent.context.details.get("execution_timing", {}))
        execution_timing.update(slice_started_ns=slice_started.timestamp_ns)
        intent.context.record(execution_timing=execution_timing)
        auction_execution = self.config.auction_enabled and self._auction_execution_active
        if auction_execution and not self._within_auction_submit_time():
            return False
        target_qty = intent.context.target_qty
        intent.context.record(
            submit_path="order_quantity",
            trading_date=trading_date,
            requested_quantity=quantity,
            slice_index=slice_index,
            slice_count=slice_count,
        )
        if intent.side == OrderSide.SELL:
            clamped_quantity = self._clamp_sell_quantity(
                trading_date=trading_date,
                instrument_id=intent.instrument_id,
                requested_qty=quantity,
                reason=reason,
                intent_context=intent.context,
            )
            intent.context.record(clamped_quantity=clamped_quantity)
            if clamped_quantity is None or clamped_quantity <= 0:
                return False
            if auction_execution and clamped_quantity != quantity:
                intent.context.record(skip_reason="auction_sellable_changed")
                return False
            quantity = clamped_quantity
        else:
            intent.context.record(clamped_quantity=quantity)
        rules = LimitOrderQuantityRules.from_instrument(intent.instrument)
        allow_odd_lot = (
            intent.side == OrderSide.SELL
            and quantity == intent.context.details["sellable_qty"]
        )
        if not rules.is_valid(quantity, allow_odd_lot=allow_odd_lot):
            intent.context.record(skip_reason="invalid_order_quantity")
            self._record_order(
                trading_date,
                str(intent.instrument_id),
                intent.side.name.lower(),
                0,
                target_qty,
                "skipped",
                "invalid_order_quantity",
                intent_context=intent.context,
            )
            return False
        if intent.price is None:
            self.log.error(
                f"Cannot submit order for {intent.instrument_id}: missing limit price "
                f"side={intent.side.name} quantity={quantity} intent_context={intent.context.log_text()}",
            )
            return False
        minimum = (self.config.auction_min_buy_notional if auction_execution
                   else self.config.continuous_buy_min_notional)
        notional = quantity * Decimal(str(intent.price))
        whole_small_auction_target = auction_execution and (
            intent.context.details.get("auction_whole_small_target", False)
            or (quantity == intent.quantity and notional <= minimum)
        )
        if (intent.side == OrderSide.BUY and minimum > 0 and notional <= minimum
                and not whole_small_auction_target):
            phase = "auction" if auction_execution else "continuous"
            skip_reason = f"{phase}_buy_below_min_notional"
            intent.context.record(skip_reason=skip_reason, order_notional=notional,
                                  minimum_buy_notional=minimum)
            self._record_order(trading_date, str(intent.instrument_id), "buy", 0, target_qty,
                               "skipped", skip_reason, intent_context=intent.context)
            return False
        intent.context.record(submitted_quantity=quantity, limit_price=intent.price)
        if auction_execution:
            self._auction_references[str(intent.instrument_id)] = AuctionReference(
                intent.context.details["reference_price"], intent.context.details["reference_ts_event"],
                intent.context.details["reference_ts_init"], intent.context.details["price_source"],
                intent.context.details.get("reference_virtual_qty"),
            )
        order = self.order_factory.limit(
            instrument_id=intent.instrument_id,
            order_side=intent.side,
            quantity=intent.instrument.make_qty(quantity),
            price=intent.price,
            time_in_force=TimeInForce.DAY,
            **({"tags": ["opening_auction"]}
               if self.config.auction_enabled and self._auction_execution_active else {}),
        )
        order_created = self._execution_timing.point()
        execution_timing.update(
            order_created_ns=order_created.timestamp_ns,
            slice_prepare_duration_ns=order_created.monotonic_ns - slice_started.monotonic_ns,
        )
        client_order_id = str(order.client_order_id)
        intent.context.record(order_id=client_order_id)
        replacement = intent.replacement
        lineage = OrderDecisionLineage(
            intent_id=intent.context.intent_id,
            order_chain_id=(
                replacement.order_chain_id
                if replacement is not None
                else uuid.uuid4().hex
            ),
            client_order_id=client_order_id,
            instrument_id=str(intent.instrument_id),
            side=intent.side,
        )
        self._track_submitted_order(order, intent.context, lineage)
        decision_started = self._execution_timing.point()
        submit_decision = self._emit_order_decision(
            trading_date=trading_date,
            intent_context=intent.context,
            decision_type=(
                "REPLACEMENT_SUBMIT" if replacement is not None else "SUBMIT_REQUESTED"
            ),
            decision_status="requested",
            reason_code=("cancel_reconverge" if replacement is not None else reason),
            lineage=lineage,
            client_order_id=client_order_id,
            trigger_client_order_id=(
                replacement.client_order_id if replacement is not None else None
            ),
            order_qty=quantity,
            order_price=intent.price,
        )
        decision_finished = self._execution_timing.point()
        if self.config.auction_enabled and self._auction_execution_active:
            self._auction_attempted.add(str(intent.instrument_id))
        submission_timing = {
            "client_order_id": client_order_id,
            "decision_id": submit_decision.decision_id,
            "slice_index": slice_index,
            "slice_count": slice_count,
            "decision_emit_duration_ns": decision_finished.monotonic_ns - decision_started.monotonic_ns,
        }
        cycle = self._execution_timing.active
        if cycle is not None:
            cycle.context.setdefault("submissions", []).append(submission_timing)
        submit_started = self._execution_timing.point()
        submission_timing["submit_started_ns"] = submit_started.timestamp_ns
        try:
            self.submit_order(order)
        except Exception as exc:
            submission_timing["status"] = "failed"
            submit_finished = self._execution_timing.point()
            submission_timing.update(
                submit_finished_ns=submit_finished.timestamp_ns,
                submit_duration_ns=submit_finished.monotonic_ns - submit_started.monotonic_ns,
            )
            self._emit_order_decision(
                trading_date=trading_date,
                intent_context=intent.context,
                decision_type="SUBMIT_FAILED",
                decision_status="failed",
                reason_code="submit_order_exception",
                lineage=lineage,
                client_order_id=client_order_id,
                trigger_client_order_id=(
                    replacement.client_order_id if replacement is not None else None
                ),
                parent_decision_id=submit_decision.decision_id,
                order_qty=quantity,
                order_price=intent.price,
                context={"error": str(exc)},
            )
            self._forget_submitted_order(client_order_id)
            self._forget_order_quote_state(client_order_id)
            self._order_decision_lineages.pop(client_order_id, None)
            raise
        finally:
            if "submit_finished_ns" not in submission_timing:
                submit_finished = self._execution_timing.point()
                submission_timing.update(
                    submit_finished_ns=submit_finished.timestamp_ns,
                    submit_duration_ns=submit_finished.monotonic_ns - submit_started.monotonic_ns,
                )
        submission_timing["status"] = "returned"
        if replacement is not None:
            pending = self._pending_replacements.get(str(intent.instrument_id))
            if (
                pending is not None
                and pending.client_order_id == replacement.client_order_id
            ):
                self._pending_replacements.pop(str(intent.instrument_id), None)
        side_text = "buy" if intent.side == OrderSide.BUY else "sell"
        self._record_order(
            trading_date,
            str(intent.instrument_id),
            side_text,
            int(quantity),
            target_qty,
            "submitted",
            reason,
            intent.context,
            str(order.client_order_id),
        )
        return True

    def _clamp_sell_quantity(
        self,
        trading_date: date,
        instrument_id: InstrumentId,
        requested_qty: Decimal,
        reason: str,
        intent_context: IntentContext,
    ) -> Decimal | None:
        instrument_id_text = str(instrument_id)
        target_qty = intent_context.target_qty
        if requested_qty <= 0:
            return Decimal("0")

        fills_before = self._today_fill_snapshot(instrument_id, trading_date)
        current_qty = self._current_quantity(instrument_id)
        open_sell_qty = self._open_sell_quantity(instrument_id)
        fills_after = self._today_fill_snapshot(instrument_id, trading_date)
        if fills_before != fills_after:
            intent_context.record(
                sell_clamp_status="deferred",
                sell_clamp_reason="sellable_snapshot_unstable",
                fills_before=fills_before,
                fills_after=fills_after,
            )
            self._record_order(
                trading_date,
                instrument_id_text,
                "sell",
                0,
                target_qty,
                "deferred",
                "sellable_snapshot_unstable",
                intent_context=intent_context,
            )
            self.log.warning(
                f"Deferring SELL for {instrument_id_text}: Nautilus fill snapshot changed while "
                f"calculating sellable quantity; before={fills_before}, after={fills_after} "
                f"intent_context={intent_context.log_text()}",
            )
            return None

        # Prefer the broker-reported sellable quantity (QMT `can_use_volume`) when available:
        # it already excludes today's buys / frozen / in-transit shares and is immune to the
        # reconciliation quirk where restart-rebuilt holdings get stamped as "today's buys"
        # (which would zero out the fill-based estimate). Fall back to the fill-based estimate
        # in backtest or when no venue report has arrived yet. In both cases still subtract this
        # strategy's own open sells so we do not double-count in-flight sell orders.
        auction_execution = self.config.auction_enabled and self._auction_execution_active
        venue_can_use = None if auction_execution else self.venue_sellable_quantity(instrument_id_text)
        if auction_execution:
            # The auction is the first trading operation of the day: starting
            # holdings are sellable. Still reserve this strategy's own new sells.
            sellable_base = current_qty
            sellable_source = "auction_starting_position"
        elif venue_can_use is not None:
            sellable_base = venue_can_use
            sellable_source = "broker_can_use_volume"
        else:
            sellable_base = current_qty - fills_after.buy_qty
            sellable_source = "fill_estimate"
        # Only latch `_sellable_exhausted` (which blocks retries for the rest of the day) when
        # the broker figure is authoritative. When we fell back to the fill estimate because no
        # venue report has arrived yet, do NOT latch: the estimate is unreliable across restarts
        # (reconstructed holdings look like today's buys), and the broker map is populated
        # asynchronously by the on-start / refresh reconcile. Latching here would permanently
        # skip a genuinely-sellable position for the day if the first attempt races the reconcile.
        broker_authoritative = venue_can_use is not None
        sellable_qty = max(Decimal("0"), sellable_base - open_sell_qty)
        intent_context.record(
            sellable_source=sellable_source,
            broker_authoritative=broker_authoritative,
            sellable_base=sellable_base,
            sellable_qty=sellable_qty,
            venue_can_use=venue_can_use,
            open_sell_qty=open_sell_qty,
            today_buy_qty=fills_after.buy_qty,
        )
        if sellable_qty <= 0:
            if broker_authoritative:
                self._sellable_exhausted[instrument_id_text] = trading_date
            intent_context.record(
                sell_clamp_status="deferred",
                sell_clamp_reason=(
                    "sellable_exhausted"
                    if broker_authoritative
                    else "sellable_pending_broker_data"
                ),
                clamped_quantity=Decimal("0"),
            )
            self._record_order(
                trading_date,
                instrument_id_text,
                "sell",
                0,
                target_qty,
                "deferred",
                "sellable_exhausted" if broker_authoritative else "sellable_pending_broker_data",
                intent_context=intent_context,
            )
            self.log.warning(
                f"Skipping SELL for {instrument_id_text}: sellable exhausted "
                f"(source={sellable_source}, latched={broker_authoritative}, net_qty={current_qty}, "
                f"today_buy_qty={fills_after.buy_qty}, venue_can_use={venue_can_use}, "
                f"open_sell_qty={open_sell_qty}, requested_qty={requested_qty}) "
                f"intent_context={intent_context.log_text()}",
            )
            return Decimal("0")

        clamped_qty = min(Decimal(str(requested_qty)), sellable_qty)
        intent_context.record(
            sell_clamp_status="clamped" if clamped_qty < requested_qty else "unchanged",
            clamped_quantity=clamped_qty,
        )
        if clamped_qty < requested_qty:
            if broker_authoritative:
                self._sellable_exhausted[instrument_id_text] = trading_date
            self.log.warning(
                f"Clamping SELL for {instrument_id_text}: requested_qty={requested_qty}, "
                f"sellable_qty={sellable_qty}, source={sellable_source}, "
                f"today_buy_qty={fills_after.buy_qty}, venue_can_use={venue_can_use}, "
                f"open_sell_qty={open_sell_qty} "
                f"intent_context={intent_context.log_text()}",
            )
        return clamped_qty

    def configure_today_fills_loader(self, loader: Callable[[date], list[dict[str, Any]]]) -> None:
        self._today_fills_loader = loader

    def refresh_today_fills(self, trading_date: date) -> None:
        if self._today_fills_loader is not None:
            self.restore_today_fills(trading_date, self._today_fills_loader(trading_date))

    def restore_today_fills(self, trading_date: date, rows: list[dict[str, Any]]) -> None:
        restored: dict[tuple[date, str], dict[str, tuple[OrderSide, Decimal]]] = {}
        for row in rows:
            side = {"buy": OrderSide.BUY, "sell": OrderSide.SELL}[row["side"]]
            key = (trading_date, str(row["instrument_id"]))
            restored.setdefault(key, {})[str(row["trade_id"])] = side, Decimal(str(row["quantity"]))
        self._restored_today_fills = {
            key: fills for key, fills in self._restored_today_fills.items() if key[0] != trading_date
        } | restored

    def _remember_today_fill(self, event: OrderFilled) -> None:
        if event.strategy_id != self.id:
            return
        order = self.cache.order(event.client_order_id)
        if is_reconciliation_fill(event, order):
            return
        day = self._event_trading_date(event.ts_event)
        if day is None:
            return
        key = (day, str(event.instrument_id))
        self._live_today_fills.setdefault(key, {})[str(event.trade_id)] = (
            event.order_side, event.last_qty.as_decimal(),
        )

    def planning_today_fills(self, instrument_id: str, trading_date: date) -> tuple[Decimal, Decimal]:
        fills = {str(event.trade_id): (event.order_side, event.last_qty.as_decimal())
                 for event in self._today_fill_events(InstrumentId.from_str(instrument_id), trading_date)}
        fills.update(self._restored_today_fills.get((trading_date, instrument_id), {}))
        fills.update(self._live_today_fills.get((trading_date, instrument_id), {}))
        return (sum((qty for side, qty in fills.values() if side == OrderSide.BUY), Decimal(0)),
                sum((qty for side, qty in fills.values() if side == OrderSide.SELL), Decimal(0)))

    def planning_sellable_quantity(self, instrument_id: str, trading_date: date) -> int:
        current = self._current_quantity(InstrumentId.from_str(instrument_id))
        venue = self.venue_sellable_quantity(instrument_id)
        buy, _ = self.planning_today_fills(instrument_id, trading_date)
        base = venue if venue is not None else current - buy
        available = base - self._open_sell_quantity(InstrumentId.from_str(instrument_id))
        return int(max(Decimal(0), min(current, available)))

    def _today_fill_snapshot(self, instrument_id: InstrumentId, trading_date: date) -> TodayFillSnapshot:
        events = {str(event.trade_id): event for event in self._today_fill_events(instrument_id, trading_date)}
        return TodayFillSnapshot(
            buy_qty=sum((event.last_qty.as_decimal() for event in events.values()
                         if event.order_side == OrderSide.BUY), Decimal(0)),
            sell_qty=sum((event.last_qty.as_decimal() for event in events.values()
                          if event.order_side == OrderSide.SELL), Decimal(0)),
            fill_count=len(events),
            latest_ts_event=max((event.ts_event for event in events.values()), default=0),
        )

    def _today_fill_events(self, instrument_id: InstrumentId, trading_date: date) -> list[OrderFilled]:
        events = []
        orders = self.cache.orders(instrument_id=instrument_id, strategy_id=self.id)
        for order in orders:
            if self._is_reconciliation_order(order):
                continue
            for event in order.events:
                if not isinstance(event, OrderFilled) or is_reconciliation_fill(event, order):
                    continue
                if event.instrument_id != instrument_id:
                    continue
                if self._event_trading_date(event.ts_event) != trading_date:
                    continue
                events.append(event)
        return events

    def _event_trading_date(self, ts_event: int) -> date | None:
        if ts_event <= 0:
            return None
        try:
            return pd.Timestamp(ts_event, unit="ns", tz="UTC").tz_convert(self.config.timezone_name).date()
        except Exception:
            return None

    @staticmethod
    def _is_reconciliation_order(order: Any) -> bool:
        return is_reconciliation_order(order)

    def _is_historical_event(self, event: Any) -> bool:
        """
        True when an order event predates this strategy's startup — i.e. it was
        replayed by execution reconciliation rather than produced by a live order.

        Reconciliation republishes today's terminal venue events (rejected /
        canceled) on restart with their original ts_event, so comparing against the
        startup timestamp is the reliable discriminator. Before on_start runs
        (_startup_ts_ns == -1) every event is treated as live.
        """
        if self._startup_ts_ns < 0:
            return False
        ts_event = getattr(event, "ts_event", None)
        if ts_event is None:
            return False
        return int(ts_event) < self._startup_ts_ns

    def _open_sell_quantity(self, instrument_id: InstrumentId) -> Decimal:
        total = Decimal("0")
        for order in self._active_orders(instrument_id=instrument_id, side=OrderSide.SELL):
            try:
                if order.is_pending_cancel:
                    continue
            except Exception:
                pass
            quantity = getattr(order, "leaves_qty", getattr(order, "quantity", Decimal("0")))
            total += self._decimal_quantity(quantity)
        return total

    def _open_buy_order_notional(self) -> Decimal:
        total = Decimal("0")
        for order in self._active_orders(side=OrderSide.BUY):
            try:
                if order.is_pending_cancel:
                    continue
            except Exception:
                pass
            price = getattr(order, "price", None)
            if price is None:
                continue
            quantity = getattr(order, "leaves_qty", getattr(order, "quantity", Decimal("0")))
            total += self._estimated_order_cost(self._decimal_quantity(quantity), price)
        return total

    @staticmethod
    def _decimal_quantity(quantity: Any) -> Decimal:
        if quantity is None:
            return Decimal("0")
        try:
            return Decimal(str(quantity.as_decimal()))
        except Exception:
            return Decimal(str(quantity))

    def _track_submitted_order(
        self,
        order: Any,
        intent_context: IntentContext,
        lineage: OrderDecisionLineage,
    ) -> None:
        client_order_id = str(order.client_order_id)
        self._order_target_versions[client_order_id] = self._target_version
        self._order_signal_dates[client_order_id] = self._target_signal_date
        self._order_intent_contexts[client_order_id] = intent_context
        self._order_decision_lineages[client_order_id] = lineage
        price_context = intent_context.price_context
        same_side_best = None
        if price_context is not None:
            raw_best = (
                price_context.best_bid
                if price_context.side == OrderSide.BUY
                else price_context.best_ask
            )
            if raw_best is not None:
                same_side_best = Decimal(str(raw_best))
        self._order_quote_states[client_order_id] = OrderQuoteState(
            source_ts_event=None if price_context is None else price_context.ts_event,
            source_ts_init=None if price_context is None else price_context.ts_init,
            source_same_side_best=same_side_best,
        )

    def _forget_submitted_order(self, client_order_id: str) -> None:
        self._order_target_versions.pop(client_order_id, None)
        self._order_signal_dates.pop(client_order_id, None)
        self._order_intent_contexts.pop(client_order_id, None)

    def _forget_order_quote_state(self, client_order_id: str) -> None:
        self._order_quote_states.pop(client_order_id, None)

    def _active_orders(
        self,
        instrument_id: InstrumentId | None = None,
        side: OrderSide = OrderSide.NO_ORDER_SIDE,
    ) -> list[Any]:
        orders_by_id: dict[str, Any] = {}
        query_kwargs = {"strategy_id": self.id, "side": side}
        if instrument_id is not None:
            query_kwargs["instrument_id"] = instrument_id
        for method_name in ("orders", "orders_open", "orders_inflight"):
            method = getattr(self.cache, method_name, None)
            if method is None:
                continue
            try:
                orders = method(**query_kwargs)
            except Exception:
                continue
            for order in orders:
                if not self._is_active_order(order):
                    continue
                orders_by_id[str(order.client_order_id)] = order
        return list(orders_by_id.values())

    def replanning_orders(self) -> list[Any]:
        """Fail closed if strategy-owned execution state cannot be inspected."""
        orders = (self.cache.orders(strategy_id=self.id)
                  + self.cache.orders_open(strategy_id=self.id)
                  + self.cache.orders_inflight(strategy_id=self.id))
        return list({str(order.client_order_id): order for order in orders
                     if order.status not in self._TERMINAL_ORDER_STATUSES}.values())

    def _is_active_order(self, order: Any) -> bool:
        status = getattr(order, "status", None)
        if status is not None:
            return status not in self._TERMINAL_ORDER_STATUSES
        try:
            if order.is_closed:
                return False
        except Exception:
            pass
        return True

    def _pricer_for_side(self, side: OrderSide) -> Any:
        return self._buy_pricer if side == OrderSide.BUY else self._sell_pricer

    def _limit_price(
        self,
        instrument: Any,
        instrument_id: InstrumentId,
        side: OrderSide,
        quantity: Decimal | None = None,
    ) -> Any | None:
        ctx = self._build_price_context(instrument, instrument_id, side, quantity)
        valid, _reason, _age_ms = self._execution_book_validation(
            ctx,
            max_age_secs=self.config.submission_book_max_age_secs,
            purpose="order submission",
        )
        if not valid:
            return None
        pricer = self._pricer_for_side(side)
        raw = pricer.compute(ctx)
        if raw is None or raw <= 0:
            return None
        up_limit, down_limit = self._price_limits(str(instrument_id))
        if side == OrderSide.BUY and up_limit is not None:
            raw = min(raw, up_limit)
        elif side == OrderSide.SELL and down_limit is not None:
            raw = max(raw, down_limit)
        return instrument.make_price(raw)

    def execution_book_windows(self) -> str:
        """Submission quote window of the active execution profile."""
        return self.config.exchange_execution_windows

    def _execution_book_validation(
        self,
        ctx: PriceContext,
        *,
        max_age_secs: float,
        purpose: str,
        for_cancel: bool = False,
        timing: dict[str, Any] | None = None,
    ) -> tuple[bool, str, float | None]:
        if timing is not None:
            timing["validation_started_ns"] = self._execution_timing.point().timestamp_ns
        instrument_id_text = str(ctx.instrument_id)
        ts_event = int(ctx.ts_event or 0)
        if ts_event <= 0:
            return (False, "missing_ts_event", None)
        try:
            event_time = pd.Timestamp(ts_event, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name,
            )
        except Exception:
            return (False, "invalid_ts_event", None)
        if event_time.date() != self._clock_date():
            return (False, "wrong_trading_date", None)
        if for_cancel:
            if not self._within_cancel_window(ts_event):
                return (False, "outside_cancel_window", None)
        elif self._time_window_index(
            event_time.time(), self.execution_book_windows(), end_exclusive=True,
        ) is None:
            return (False, "outside_execution_window", None)

        now_ns = int(self.clock.timestamp_ns())
        if timing is not None:
            timing["validation_ns"] = now_ns
        age_ns = now_ns - ts_event
        age_ms = age_ns / 1_000_000.0
        max_age_ns = int(float(max_age_secs) * 1_000_000_000)
        if age_ns < 0:
            return (False, "future_ts_event", age_ms)
        if age_ns > max_age_ns:
            warning_key = f"{purpose}:{instrument_id_text}"
            if self._stale_book_warning_ts.get(warning_key) != ts_event:
                self._stale_book_warning_ts[warning_key] = ts_event
                self.log.warning(
                    f"Skipping {purpose} on stale order book: "
                    f"instrument_id={instrument_id_text}, ts_event={ts_event}, "
                    f"age_ms={age_ms:.3f}, "
                    f"max_age_secs={max_age_secs}",
                )
            return (False, "stale_order_book", age_ms)
        self._stale_book_warning_ts.pop(f"{purpose}:{instrument_id_text}", None)
        if ctx.side == OrderSide.BUY and (ctx.best_bid is None or ctx.best_bid <= 0):
            return (False, "missing_best_bid", age_ms)
        if ctx.side == OrderSide.SELL and (ctx.best_ask is None or ctx.best_ask <= 0):
            return (False, "missing_best_ask", age_ms)
        return (True, "valid", age_ms)

    def _build_price_context(
        self,
        instrument: Any,
        instrument_id: InstrumentId,
        side: OrderSide,
        quantity: Decimal | None,
    ) -> PriceContext:
        instrument_id_text = str(instrument_id)
        tick = float(instrument.price_increment)
        book = self._book_snapshot(instrument_id)
        captured = self._execution_timing.point()
        # QMT/BigQMT stock depth reports level volume in hands (手), while target
        # and order quantities are shares. Keep the captured book raw for market
        # diagnostics, but normalize the pricing context before walk-book compares
        # resting liquidity with the requested order quantity.
        bids = self._book_lots_to_shares(book.bids)
        asks = self._book_lots_to_shares(book.asks)
        trend = self._execution_trend(instrument_id_text, side)
        return PriceContext(
            instrument_id=instrument_id,
            side=side,
            open_price=self._today_open.get(instrument_id_text),
            last_close=self._last_close.get(instrument_id_text),
            tick=tick,
            quantity=Decimal(str(quantity)) if quantity is not None else Decimal("0"),
            cancel_count=0,
            best_bid=book.best_bid,
            best_ask=book.best_ask,
            ts_event=book.ts_event,
            ts_init=book.ts_init,
            observed_ns=book.observed_ns,
            captured_ns=captured.timestamp_ns,
            book_source=book.source,
            observed_to_capture_ns=(
                captured.monotonic_ns - book.observed_monotonic_ns
                if book.observed_monotonic_ns is not None else None
            ),
            bids=bids,
            asks=asks,
            price_return_bps=trend.price_return_bps,
            volume_confirmation=trend.volume_confirmation,
            book_imbalance=trend.book_imbalance,
            confirmation_score=trend.confirmation_score,
            trend_bps=trend.trend_bps,
            trend_severity=trend.severity,
            price_trend_effect_enabled=self.config.price_trend_effect_enabled,
            timeout_multiplier=trend.timeout_multiplier,
            offset_multiplier=trend.offset_multiplier,
        )

    def _quote_snapshot(
        self,
        instrument_id: InstrumentId,
    ) -> DepthBookSnapshot:
        best_bid: float | None = None
        best_ask: float | None = None
        try:
            quote = self.cache.quote_tick(instrument_id)
        except Exception:
            quote = None
        if quote is None:
            return DepthBookSnapshot(bids=(), asks=(), ts_event=0, ts_init=0, source="missing")
        try:
            bid_price = float(quote.bid_price)
            if bid_price > 0:
                best_bid = bid_price
        except Exception:
            pass
        try:
            ask_price = float(quote.ask_price)
            if ask_price > 0:
                best_ask = ask_price
        except Exception:
            pass
        observation = self._quote_observations.get(str(instrument_id))
        if observation is not None and observation[:2] != (int(quote.ts_event), int(quote.ts_init)):
            observation = None
        return DepthBookSnapshot(
            bids=((best_bid, 0.0),) if best_bid is not None else (),
            asks=((best_ask, 0.0),) if best_ask is not None else (),
            ts_event=int(quote.ts_event),
            ts_init=int(quote.ts_init),
            observed_ns=observation[2] if observation is not None else None,
            observed_monotonic_ns=observation[3] if observation is not None else None,
            source="quote",
        )

    def _book_snapshot(
        self,
        instrument_id: InstrumentId,
    ) -> DepthBookSnapshot:
        """
        Read the latest depth event captured by on_order_book_depth. This avoids
        reaching through adapter internals while still letting the price strategy
        use live depth when the strategy subscribed to it.
        """
        snapshot = self._depth_books.get(str(instrument_id))
        if snapshot is not None:
            return snapshot
        return self._quote_snapshot(instrument_id)

    @staticmethod
    def _book_lots_to_shares(
        levels: Sequence[tuple[float, float]],
    ) -> list[tuple[float, float]]:
        return [
            (price, size * _A_SHARE_SHARES_PER_LOT)
            for price, size in levels
        ]

    @staticmethod
    def _ladder_levels(levels: Any) -> list[tuple[float, float]]:
        result: list[tuple[float, float]] = []
        for level in levels or []:
            try:
                price = float(level.price)
                size_attr = getattr(level, "size")
                size = float(size_attr() if callable(size_attr) else size_attr)
            except Exception:
                continue
            if price > 0 and size > 0:
                result.append((price, size))
        return result

    def _target_quantity(self, instrument_id_text: str) -> Decimal:
        """The committed target share count for an instrument (0 when none set)."""
        return self._target_quantities.get(instrument_id_text, Decimal("0"))

    def investable_total_asset(self) -> Decimal:
        """
        Pre-market investable total: current total asset net of the trading cash
        buffer. This is the sizing basis handed to the target planner (so the
        server-side share counts leave room for the buffer) and the value persisted as
        ``investable_asset`` alongside the raw ``total_asset``.
        """
        total = self._portfolio_value()
        buffer_pct = Decimal(str(self.config.target_cash_buffer_percent))
        investable = total * (Decimal("1") - buffer_pct)
        return investable if investable > 0 else Decimal("0")

    def _portfolio_value(self) -> Decimal:
        # QMT's reported ``total_asset`` does not reliably equal
        # 总市值 + 可用金额 + 冻结金额 (market_value + cash + frozen_cash) and can be
        # larger than the true investable asset — sizing off it over-states buying
        # power and leaves the last buy target under-funded. Recompute total asset
        # from the settled components instead, matching the QMT UI invariant
        # 总资产 = 总市值 + 可用金额 + 冻结金额.
        broker_total_asset = self._broker_total_asset_from_components()
        if broker_total_asset is not None and broker_total_asset > 0:
            return broker_total_asset
        nautilus_equity = self._nautilus_portfolio_equity()
        if nautilus_equity is not None:
            self.log.warning("Using nautilus portfolio equity as fallback for portfolio value.")
            return nautilus_equity
        return Decimal(str(self.config.initial_cash))

    def _broker_total_asset_from_components(self) -> Decimal | None:
        """
        Total asset computed as 总市值 + 可用金额 + 冻结金额
        (market_value + available_cash + frozen_cash) from a single broker account
        info dict, rather than trusting the broker's own ``total_asset`` field.

        All three components must come from the *same* account snapshot so they
        reconcile; ``market_value`` and ``cash`` are required (a snapshot missing
        either is skipped), while ``frozen_cash`` defaults to 0 when absent.
        Returns None when no account exposes the required components.
        """
        for account in self._broker_accounts():
            info = self._account_info(account)
            market_value = self._info_decimal(info, "market_value")
            cash = self._info_decimal(info, "available_cash", "cash")
            if market_value is None or cash is None:
                continue
            frozen = self._info_decimal(info, "frozen_cash") or Decimal("0")
            return market_value + cash + frozen
        return None

    @staticmethod
    def _info_decimal(info: Mapping[str, Any], *keys: str) -> Decimal | None:
        for key in keys:
            value = info.get(key)
            if value is None:
                continue
            try:
                result = Decimal(str(value))
            except Exception:
                continue
            if result >= 0:
                return result
        return None

    def _nautilus_portfolio_equity(self) -> Decimal | None:
        venue = self._instrument_ids[0].venue if self._instrument_ids else None
        try:
            equity = self.portfolio.equity(venue=Venue(str(venue))) if venue is not None else self.portfolio.equity()
        except Exception:
            equity = {}
        if not equity:
            return None
        first = next(iter(equity.values()))
        try:
            return Decimal(str(first.as_decimal()))
        except Exception:
            return Decimal(str(float(first)))

    def _free_cash(self) -> Decimal | None:
        broker_free_cash = self._broker_account_decimal("available_cash", "cash")
        if broker_free_cash is not None:
            return broker_free_cash
        return self._nautilus_free_cash()

    def _nautilus_free_cash(self) -> Decimal | None:
        venue = self._instrument_ids[0].venue if self._instrument_ids else None
        try:
            account = (
                self.portfolio.account(venue=Venue(str(venue)))
                if venue is not None
                else self.portfolio.account()
            )
        except Exception:
            account = None
        if account is not None:
            try:
                free = account.balance_free()
            except Exception:
                free = None
            if free is not None:
                try:
                    return Decimal(str(free.as_decimal()))
                except Exception:
                    return Decimal(str(float(free)))
        if bool(self.config.require_account_cash):
            return None
        return self._portfolio_value()

    def _log_account_sizing_snapshot(self, trigger: str) -> None:
        broker_total_asset = self._broker_account_decimal("total_asset")
        broker_cash = self._broker_account_decimal("available_cash", "cash")
        broker_market_value = self._broker_account_decimal("market_value")
        broker_fetch_balance = self._broker_account_decimal("fetch_balance")
        broker_frozen_cash = self._broker_account_decimal("frozen_cash")
        broker_total_asset_computed = self._broker_total_asset_from_components()
        nautilus_equity = self._nautilus_portfolio_equity()
        nautilus_free_cash = self._nautilus_free_cash()
        selected_portfolio_value = self._portfolio_value()
        selected_free_cash = self._free_cash()
        if broker_total_asset_computed is not None and broker_total_asset_computed > 0:
            value_source = "market_value+cash+frozen_cash"
        elif nautilus_equity is not None:
            value_source = "portfolio.equity"
        else:
            value_source = "config.initial_cash"
        cash_source = (
            "account_state_info.cash"
            if broker_cash is not None
            else "portfolio.account.balance_free"
        )
        snapshot = (
            f"value_source={value_source} selected_portfolio_value={selected_portfolio_value} "
            f"nautilus_portfolio_equity={nautilus_equity} "
            f"broker_total_asset_reported={broker_total_asset} "
            f"broker_total_asset_computed={broker_total_asset_computed} "
            f"broker_market_value={broker_market_value} broker_frozen_cash={broker_frozen_cash} "
            f"cash_source={cash_source} selected_free_cash={selected_free_cash} "
            f"nautilus_free_cash={nautilus_free_cash} broker_cash={broker_cash} "
            f"broker_fetch_balance={broker_fetch_balance}"
        )
        if snapshot == getattr(self, "_last_account_sizing_snapshot", None):
            return
        self._last_account_sizing_snapshot = snapshot
        self.log.info(
            f"Account sizing snapshot trigger={trigger}: {snapshot}",
            color=LogColor.BLUE,
        )

    def _broker_account_decimal(self, *keys: str) -> Decimal | None:
        for account in self._broker_accounts():
            info = self._account_info(account)
            for key in keys:
                value = info.get(key)
                if value is None:
                    continue
                try:
                    result = Decimal(str(value))
                except Exception:
                    continue
                if result >= 0:
                    return result
        return None

    def _broker_accounts(self) -> list[Any]:
        accounts: list[Any] = []
        cache_accounts = getattr(getattr(self, "cache", None), "accounts", None)
        if cache_accounts is not None:
            try:
                accounts.extend(cache_accounts() or [])
            except Exception:
                pass
        venue = self._instrument_ids[0].venue if self._instrument_ids else None
        try:
            account = (
                self.portfolio.account(venue=Venue(str(venue)))
                if venue is not None
                else self.portfolio.account()
            )
        except Exception:
            account = None
        if account is not None:
            accounts.append(account)

        unique: list[Any] = []
        seen: set[int] = set()
        for account in accounts:
            marker = id(account)
            if marker in seen:
                continue
            seen.add(marker)
            unique.append(account)
        return unique

    @staticmethod
    def _account_info(account: Any) -> dict[str, Any]:
        try:
            event = account.last_event
        except Exception:
            return {}
        info = getattr(event, "info", None) if event is not None else None
        return info if isinstance(info, dict) else {}

    def _current_quantity(self, instrument_id: InstrumentId) -> Decimal:
        try:
            qty = self.portfolio.net_position(instrument_id)
        except Exception:
            return Decimal("0")
        if qty is None:
            return Decimal("0")
        return Decimal(str(qty))

    def _current_weight(self, instrument_id_text: str) -> float | None:
        open_price = self._today_open.get(instrument_id_text)
        if open_price is None or open_price <= 0:
            return None
        portfolio_value = self._portfolio_value()
        if portfolio_value <= 0:
            return None
        qty = self._current_quantity(InstrumentId.from_str(instrument_id_text))
        return float(qty * Decimal(str(open_price)) / portfolio_value)

    def _open_order_instruments(self) -> set[str]:
        return {str(order.instrument_id) for order in self._active_orders()}

    def _price_limits(self, instrument_id_text: str) -> tuple[float | None, float | None]:
        try:
            instrument = self.cache.instrument(InstrumentId.from_str(instrument_id_text))
        except Exception:
            return (None, None)
        info = getattr(instrument, "info", None)
        if not isinstance(info, dict):
            return (None, None)
        fields = info.get("fields")
        if not isinstance(fields, dict):
            fields = info

        def _read(keys: tuple[str, ...]) -> float | None:
            for key in keys:
                if key not in fields:
                    continue
                try:
                    value = float(fields[key])
                except (TypeError, ValueError):
                    continue
                if value > 0:
                    return value
            return None

        return (_read(self._UP_LIMIT_KEYS), _read(self._DOWN_LIMIT_KEYS))

    def _at_price_limit(self, order: Any) -> bool:
        return self._price_limit_reason(str(order.instrument_id), order.side) is not None

    def _note_quote_tick(self, tick: QuoteTick) -> None:
        """Record the latest live quote exchange timestamp for the trading gate."""
        ts_event = int(tick.ts_event)
        if ts_event <= 0:
            raise ValueError(f"Quote tick ts_event must be positive, got {ts_event}")
        self._last_quote_tick_ts_event = ts_event
        self._last_market_data_ts_event = max(self._last_market_data_ts_event, ts_event)

    def _capture_preopen_latency_sample(
        self,
        *,
        source: str,
        instrument_id: str,
        ts_event_ns: int,
        ts_init_ns: int,
    ) -> None:
        """Capture the first qualifying quote/depth sample for the local trade date."""
        if instrument_id not in self._quote_tick_window_probe_ids:
            return
        current_date = self._clock_date()
        existing = self._preopen_latency_sample
        if existing is not None:
            if existing.trade_date == current_date:
                return
            self._preopen_latency_sample = None
        if ts_event_ns <= 0 or ts_init_ns < ts_event_ns:
            return
        try:
            event_time = pd.Timestamp(ts_event_ns, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name,
            )
        except Exception:
            return
        if event_time.date() != current_date:
            return
        if not (_PREOPEN_LATENCY_EVENT_START <= event_time.time() < _PREOPEN_LATENCY_EVENT_END):
            return

        observed_ns = int(self.clock.timestamp_ns())
        event_to_init_ms = (ts_init_ns - ts_event_ns) // 1_000_000
        init_to_observed_ms = (observed_ns - ts_init_ns) // 1_000_000
        sample = self._build_preopen_latency_sample(
            trade_date=current_date,
            source=source,
            instrument_id=instrument_id,
            ts_event_ns=ts_event_ns,
            ts_init_ns=ts_init_ns,
            observed_ns=observed_ns,
            event_to_init_ms=event_to_init_ms,
            init_to_observed_ms=init_to_observed_ms,
        )
        # Publish the in-memory winner before scheduling or persistence. Nautilus
        # dispatches callbacks serially, and this also makes re-entrant test calls
        # first-wins.
        self._preopen_latency_sample = sample
        scheduled = pd.Timestamp(sample.scheduled_ts_ns, unit="ns", tz="UTC").tz_convert(
            self.config.timezone_name,
        )
        self.log.info(
            "Captured pre-open latency sample, "
            f"source={sample.source}, instrument_id={sample.instrument_id}, "
            f"ts_event={sample.ts_event_ns}, ts_init={sample.ts_init_ns}, "
            f"observed_ns={sample.observed_ns}, "
            f"event_to_init_ms={sample.event_to_init_ms}, "
            f"init_to_observed_ms={sample.init_to_observed_ms}, "
            f"applied_advance_ms={sample.applied_advance_ms}, "
            f"fixed_advance_ms={sample.fixed_advance_ms}, "
            f"total_advance_ms={sample.total_advance_ms}, "
            f"scheduled_for={scheduled.isoformat()}",
            color=LogColor.CYAN,
        )
        self._schedule_preopen_latency_alert()
        persist = self._preopen_latency_persister
        if persist is not None:
            try:
                persist(sample)
            except Exception as exc:
                self.log.warning(f"Pre-open latency persistence enqueue failed: {exc}")

    def _build_preopen_latency_sample(
        self,
        *,
        trade_date: date,
        source: str,
        instrument_id: str,
        ts_event_ns: int,
        ts_init_ns: int,
        observed_ns: int,
        event_to_init_ms: int,
        init_to_observed_ms: int,
    ) -> PreopenLatencySample:
        applied_advance_ms = min(
            max(0, int(event_to_init_ms)),
            int(self.config.preopen_latency_max_advance_ms),
        )
        fixed_advance_ms = int(self.config.preopen_latency_fixed_advance_ms)
        session_open = pd.Timestamp(trade_date).tz_localize(
            self.config.timezone_name,
        ) + pd.Timedelta(hours=9, minutes=30)
        scheduled = session_open - pd.Timedelta(
            milliseconds=applied_advance_ms + fixed_advance_ms,
        )
        return PreopenLatencySample(
            trade_date=trade_date,
            source=str(source),
            instrument_id=str(instrument_id),
            ts_event_ns=int(ts_event_ns),
            ts_init_ns=int(ts_init_ns),
            observed_ns=int(observed_ns),
            event_to_init_ms=int(event_to_init_ms),
            init_to_observed_ms=int(init_to_observed_ms),
            applied_advance_ms=applied_advance_ms,
            fixed_advance_ms=fixed_advance_ms,
            scheduled_ts_ns=int(scheduled.tz_convert("UTC").value),
        )

    def _schedule_preopen_latency_alert(self) -> None:
        sample = self._preopen_latency_sample
        if not bool(self.config.preopen_latency_execution_enabled) or sample is None:
            return
        now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name)
        if sample.trade_date != now.date():
            return
        session_open = now.normalize() + pd.Timedelta(hours=9, minutes=30)
        if now >= session_open:
            return
        alert_time = pd.Timestamp(sample.scheduled_ts_ns, unit="ns", tz="UTC").tz_convert(
            self.config.timezone_name,
        )
        if alert_time <= now:
            self._on_preopen_latency_timer(None)
            return
        self.clock.set_time_alert(
            name=self._PREOPEN_LATENCY_ALERT,
            alert_time=alert_time,
            callback=self._on_preopen_latency_timer,
            override=True,
        )
        self.log.info(
            f"Pre-open latency convergence scheduled for {alert_time.isoformat()} "
            f"(raw_ms={sample.event_to_init_ms}, "
            f"applied_ms={sample.applied_advance_ms}, "
            f"fixed_ms={sample.fixed_advance_ms}, "
            f"total_ms={sample.total_advance_ms}, source={sample.source})",
            color=LogColor.BLUE,
        )

    def _on_preopen_latency_timer(self, _event: Any) -> None:
        sample = self._preopen_latency_sample
        if sample is None or sample.trade_date != self._clock_date():
            return
        self.log.info(
            "Running pre-open latency convergence, "
            f"raw_ms={sample.event_to_init_ms}, "
            f"applied_ms={sample.applied_advance_ms}, "
            f"fixed_ms={sample.fixed_advance_ms}, "
            f"total_ms={sample.total_advance_ms}, "
            f"source={sample.source}, instrument_id={sample.instrument_id}",
            color=LogColor.YELLOW,
        )
        self._converge_to_target(
            current_date=sample.trade_date,
            trigger=ConvergenceTrigger.PREOPEN_LATENCY,
        )

    def _within_pre_open_quote_log_window(self) -> bool:
        try:
            now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
            start = pd.Timestamp("09:20").time()
            end = pd.Timestamp("09:30").time()
        except Exception:
            return False
        return start <= now < end

    @staticmethod
    def _time_window_index(
        current: Any, windows: str, *, end_exclusive: bool = False,
    ) -> int | None:
        for index, open_t, close_t in _parsed_time_windows(str(windows)):
            before_end = current < close_t if end_exclusive else current <= close_t
            if open_t <= current and before_end:
                return index
        return None

    @staticmethod
    def _time_in_windows(current: Any, windows: str) -> bool:
        return TargetQuantityStrategy._time_window_index(current, windows) is not None

    def _local_trading_window_index(self) -> int | None:
        try:
            now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
        except Exception:
            return 0
        return self._time_window_index(now, self.config.trading_windows)

    def _local_execution_window_index(self) -> int | None:
        try:
            now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
        except Exception:
            return None
        return self._time_window_index(now, self.config.execution_windows, end_exclusive=True)

    def _within_trading_time(self) -> bool:
        """True when the clock is inside a scheduled trading session (time only).

        This is the necessary-but-not-sufficient half of ``_within_trading_window``:
        it ignores exchange event time.
        """
        return self._local_trading_window_index() is not None

    def _within_exchange_trading_time(
        self,
        ts_event: int | None = None,
        session_index: int | None = None,
    ) -> bool:
        event_ts = int(ts_event or 0) or self._last_quote_tick_ts_event
        if event_ts <= 0:
            return False
        try:
            event_time = pd.Timestamp(event_ts, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name,
            )
        except Exception:
            return False
        if event_time.date() != self._clock_date():
            return False
        event_window_index = self._time_window_index(
            event_time.time(),
            self.config.exchange_trading_windows,
        )
        if event_window_index is None:
            return False
        return session_index is None or event_window_index == session_index

    def _within_trading_window(self, ts_event: int | None = None) -> bool:
        # Both local clock time and exchange event time must be inside their
        # configured windows. Live timer/cancel paths use the latest quote tick
        # ts_event; data-driven paths can pass the current event timestamp.
        local_window_index = self._local_trading_window_index()
        if local_window_index is None:
            return False
        return self._within_exchange_trading_time(ts_event, session_index=local_window_index)

    def _within_execution_window(self, ts_event: int | None = None) -> bool:
        """Require local and current market event time in the same [start, end) order window."""
        local_window_index = self._local_execution_window_index()
        if local_window_index is None:
            return False
        event_ts = int(ts_event or 0) or self._last_market_data_ts_event
        if event_ts <= 0:
            return False
        try:
            event_time = pd.Timestamp(event_ts, unit="ns", tz="UTC").tz_convert(
                self.config.timezone_name,
            )
        except Exception:
            return False
        if event_time.date() != self._clock_date():
            return False
        event_window_index = self._time_window_index(
            event_time.time(),
            self.config.exchange_execution_windows,
            end_exclusive=True,
        )
        return event_window_index == local_window_index

    def _within_cancel_window(self, ts_event: int | None = None) -> bool:
        """Require local and same-session exchange time in [start, end) cancel windows."""
        now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name)
        local_session = cancel_window_index(now.time(), A_SHARE_CANCEL_WINDOWS)
        if local_session is None or cancel_window_index(now.time(), self.config.cancel_windows) is None:
            return False
        event_ts = int(ts_event or 0) or self._last_market_data_ts_event
        if event_ts <= 0 or event_ts > int(self.clock.timestamp_ns()):
            return False
        event = pd.Timestamp(event_ts, unit="ns", tz="UTC").tz_convert(self.config.timezone_name)
        return (event.date() == now.date()
                and cancel_window_index(event.time(), A_SHARE_CANCEL_WINDOWS) == local_session
                and cancel_window_index(event.time(), self.config.exchange_cancel_windows) is not None)

    def _stop_time_reached(self) -> bool:
        stop_time = self.config.stop_time
        if not stop_time:
            return False
        try:
            now = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).time()
            stop = pd.Timestamp(str(stop_time).strip()).time()
        except Exception:
            return False
        return now >= stop

    def _clock_date(self) -> date:
        try:
            return pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).date()
        except Exception:
            return date.today()

    def _emit_convergence(self, event: ConvergenceEvent | None) -> None:
        if event is None:
            return
        # self.log.info(
        #     "live_convergence " + json.dumps(
        #         event.log_payload(str(self.id)), ensure_ascii=False, separators=(",", ":"),
        #     ),
        # )

    def add_order_decision_listener(
        self,
        listener: Callable[[OrderDecisionEvent], None],
    ) -> None:
        if listener not in self._order_decision_listeners:
            self._order_decision_listeners.append(listener)

    def remove_order_decision_listener(
        self,
        listener: Callable[[OrderDecisionEvent], None],
    ) -> None:
        if listener in self._order_decision_listeners:
            self._order_decision_listeners.remove(listener)

    def _execution_intent_id(self, instrument_id_text: str) -> str:
        key = (self._target_version, instrument_id_text)
        intent_id = self._execution_intent_ids.get(key)
        if intent_id is None:
            intent_id = uuid.uuid4().hex
            self._execution_intent_ids[key] = intent_id
        return intent_id

    def _emit_order_decision(
        self,
        *,
        trading_date: date,
        intent_context: IntentContext,
        decision_type: str,
        decision_status: str,
        reason_code: str,
        decision_ns: int | None = None,
        lineage: OrderDecisionLineage | None = None,
        client_order_id: str | None = None,
        trigger_client_order_id: str | None = None,
        parent_decision_id: str | None = None,
        order_qty: Decimal | None = None,
        order_price: Any | None = None,
        policy_name: str | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> OrderDecisionEvent:
        resolved_client_order_id = client_order_id
        resolved_trigger_order_id = trigger_client_order_id
        order_chain_id = None
        if lineage is not None:
            order_chain_id = lineage.order_chain_id
        side = intent_context.details.get("side")
        if side is None and lineage is not None:
            side = lineage.side.name
        payload = dict(intent_context.snapshot())
        if context:
            payload.update(context)
        # Copy the mutable per-intent timing map so later order slices cannot
        # rewrite a decision that has already been emitted/enqueued.
        payload["execution_timing"] = {
            **payload.get("execution_timing", {}),
            **self._execution_timing.decision_context(),
        }
        timestamp_ns = int(decision_ns or self.clock.timestamp_ns())
        event = OrderDecisionEvent(
            decision_id=uuid.uuid4().hex,
            trading_date=trading_date,
            decision_ns=timestamp_ns,
            intent_id=intent_context.intent_id,
            decision_type=decision_type,
            decision_status=decision_status,
            reason_code=reason_code,
            instrument_id=intent_context.instrument_id,
            parent_decision_id=parent_decision_id,
            order_chain_id=order_chain_id,
            client_order_id=resolved_client_order_id,
            trigger_client_order_id=resolved_trigger_order_id,
            side=None if side is None else str(side).lower(),
            signal_date=self._target_signal_date,
            target_version=self._target_version or None,
            target_qty=intent_context.target_qty,
            current_qty=intent_context.current_qty,
            delta_qty=intent_context.delta_qty,
            order_qty=order_qty,
            order_price=(None if order_price is None else Decimal(str(order_price))),
            policy_name=policy_name or intent_context.pricer_class,
            context=payload,
        )
        self.order_decision_events.append(event)
        for listener in tuple(self._order_decision_listeners):
            try:
                listener(event)
            except Exception as exc:
                self.log.warning(
                    f"order decision listener failed for {event.decision_id}: {exc}",
                )
        return event

    def _record_target(
        self,
        trading_date: date,
        instrument_id: str,
        target_qty: Decimal,
        reason: str,
        intent_context: IntentContext,
    ) -> None:
        target_qty = Decimal(str(target_qty))
        current_qty = self._current_quantity(InstrumentId.from_str(instrument_id))
        extra: dict[str, Any] = {"target_version": self._target_version}
        intent_context.record(
            record_type="target",
            record_reason=reason,
            record_trading_date=trading_date,
        )
        extra["intent_context"] = intent_context.snapshot()
        self.target_events.append(
            TargetQuantityTargetEvent(
                target_id=f"{self._target_version}-{instrument_id}-{len(self.target_events)}",
                target_date=self._target_date or trading_date,
                execute_date=trading_date,
                instrument_id=instrument_id,
                target_qty=target_qty,
                current_qty=current_qty,
                delta_qty=target_qty - current_qty,
                reason=reason,
                extra=extra,
            ),
        )
        self.log.info(
            f"Recorded target instrument_id={instrument_id} target_qty={target_qty} "
            f"current_qty={current_qty} reason={reason} "
            f"intent_context={intent_context.log_text()}",
            color=LogColor.BLUE,
        )

    def _record_order(
        self,
        trading_date: date,
        instrument_id: str,
        side: str,
        quantity: int,
        target_qty: Decimal,
        status: str,
        reason: str | None,
        intent_context: IntentContext,
        order_id: str | None = None,
    ) -> None:
        extra: dict[str, Any] = {"target_version": self._target_version}
        intent_context.record(
            record_type="order",
            record_status=status,
            record_reason=reason,
            record_order_id=order_id,
            record_trading_date=trading_date,
            record_quantity=quantity,
        )
        extra["intent_context"] = intent_context.snapshot()
        self.order_events.append(
            TargetQuantityOrderEvent(
                order_id=order_id or f"internal-{trading_date.isoformat()}-{instrument_id}-{len(self.order_events)}",
                trading_date=trading_date,
                instrument_id=instrument_id,
                side=side,
                quantity=int(quantity),
                target_qty=Decimal(str(target_qty)),
                status=status,
                reason=reason,
                extra=extra,
            ),
        )
        if self._execution_audit_sink is not None and (
            (status == "submitted" and (side == "buy" or self._auction_execution_active))
            or (status == "skipped" and self._auction_execution_active and order_id is None)
            or (status == "deferred" and reason in {"missing_free_cash", "insufficient_cash"})
        ):
            self._observe_execution_audit(trading_date, side, status, reason, extra["intent_context"])
        self.log.info(
            f"Recorded order instrument_id={instrument_id} side={side} quantity={quantity} "
            f"target_qty={target_qty} status={status} reason={reason} order_id={order_id} "
            f"intent_context={intent_context.log_text()}",
            color=LogColor.BLUE,
        )

    def set_execution_audit_sink(self, sink: Callable[[list[OrderAuditObservation]], None] | None) -> None:
        self._execution_audit_sink = sink

    def _audit_cash_gate(self, trading_date, intent, reason, available=None, estimated_cost=None):
        if self._execution_audit_sink is not None:
            context = intent.snapshot()
            context.update(available_cash_at_defer=available, slice_estimated_cost=estimated_cost)
            self._observe_execution_audit(trading_date, "buy", "deferred", reason, context)

    def _observe_execution_audit(self, trading_date, side, status, reason, context) -> None:
        timing = self._execution_timing.active
        observation = OrderAuditObservation(
            trading_date, int(self.clock.timestamp_ns()), self._target_version,
            self._target_signal_date, "auction" if self._auction_execution_active else "continuous",
            side, status, reason, context, timing.convergence_id if timing is not None else None,
        )
        if timing is None:
            self._publish_execution_audit([observation])
        elif timing.order_audit is None:
            timing.order_audit = [observation]
        else:
            timing.order_audit.append(observation)

    def _publish_execution_audit(self, observations: list[OrderAuditObservation]) -> None:
        sink = self._execution_audit_sink
        if sink is not None:
            try:
                sink(observations)
            except Exception:
                # Audit must never interrupt an execution decision.
                return


_INSUFFICIENT_FUNDS_MARKERS = (
    "260200",
    "\u53ef\u7528\u8d44\u91d1\u4e0d\u8db3",
    "\u8d44\u91d1\u4e0d\u8db3",
    "insufficient",
    "free_balance",
    "free balance",
    "cum_notional_exceeds_free_balance",
)
_SELLABLE_POSITION_MARKERS = (
    "251005",
    "sellable volume",
    "sellable position",
    "can_use_volume",
    "\u8bc1\u5238\u53ef\u7528\u6570\u91cf\u4e0d\u8db3",
    "\u53ef\u7528\u6301\u4ed3\u4e0d\u8db3",
    "\u53ef\u5356\u6570\u91cf\u4e0d\u8db3",
)


def _is_insufficient_funds(reason: str) -> bool:
    text = (reason or "").lower()
    return any(marker.lower() in text for marker in _INSUFFICIENT_FUNDS_MARKERS)


def _is_sellable_position_denial(reason: str) -> bool:
    text = (reason or "").lower()
    return any(marker.lower() in text for marker in _SELLABLE_POSITION_MARKERS)


def normalize_initial_last_closes(raw: dict[str, float] | None) -> dict[str, float]:
    result: dict[str, float] = {}
    for instrument_id, close in (raw or {}).items():
        try:
            close_value = float(close)
        except (TypeError, ValueError):
            continue
        if close_value > 0:
            result[str(instrument_id)] = close_value
    return result


def bar_date(bar: Bar, timezone_name: str) -> date:
    return pd.Timestamp(bar.ts_event, unit="ns", tz="UTC").tz_convert(timezone_name).date()


def target_version(target_date: date, quantities: dict[str, Decimal], reason: str) -> str:
    total = sum((Decimal(str(qty)) for qty in quantities.values()), Decimal("0"))
    return f"{target_date.isoformat()}-{reason}-{len(quantities)}-{int(total)}"
