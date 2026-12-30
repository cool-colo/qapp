from __future__ import annotations

import dataclasses
import math
from collections.abc import Iterable
from datetime import date
from datetime import timedelta
from decimal import Decimal
from typing import Any
from typing import Callable

import pandas as pd

from nautilus_trader.common.enums import LogColor
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.events import PositionClosed
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.enums import MarketStatusAction
from nautilus_trader.model.enums import OrderSide

from market_data import DailyStockData
from market_data import index_daily_stock_data
from strategies.model_common import ModelPredictionSignalEvent
from strategies.model_common import normalize_initial_active_positions
from strategies.model_common import normalize_signals
from strategies.model_common import previous_trading_date
from strategies.model_target_planners import CurrentHolding
from strategies.model_target_planners import ModelTargetCandidate
from strategies.model_target_planners import ModelTargetPlan
from strategies.model_target_planners import ModelTargetPlanningRequest
from strategies.model_target_planners import ModelTargetPlanningContext
from strategies.model_target_planners import ModelTargetInstrumentContext
from strategies.model_target_planners import TargetContext
from strategies.model_target_planners import TargetInfo
from strategies.model_target_planners import build_model_target_planner
from strategies.model_target_planners import normalize_stock_code
from strategies.model_target_planners.base import ForcedExit
from strategies.execution_reconciliation import is_reconciliation_fill
from strategies.position_cost import CostFill
from strategies.position_cost import PositionCheckpoint
from strategies.position_cost import PositionCost
from strategies.position_cost import adjust_position_cost
from strategies.position_cost import prepare_position_cost
from strategies.replan_triggers import ReplanTriggerTracker, price_limit_state
from strategies.replan_triggers import PRICE_COMPARISON_TOLERANCE
from strategies.replan_triggers import (
    PriceLimitReplanTriggerPolicy,
)
from strategies.replanning import PlanningAttempt, planning_json
from strategies.opening_auction import auction_time
from strategies.trading_control import SELL_REASON, SELL_ALL_REASON
from strategies.target_quantities import TargetQuantityStrategy
from strategies.target_quantities import TargetQuantityStrategyConfig
from strategies.target_quantities import TickSnapshot
from strategies.target_quantities import bar_date
from trading_orchestration.adapters.orchestrated_strategy_mixin import OrchestratedStrategyMixin
from trading_orchestration.contexts.auction_session import AuctionQuantitySnapshot, CLIENT_QUANTITY_MODEL


class TargetModelPredictionsStrategyConfig(TargetQuantityStrategyConfig, kw_only=True, frozen=True):
    instrument_stock_codes: dict[str, str]
    signals_by_date: dict[str, list[dict[str, Any]]]
    prediction_ranks_by_date: dict[str, dict[str, int]]
    trading_dates: list[str]
    listed_dates: dict[str, str]
    st_by_date: dict[str, list[str]]
    suspended_by_date: dict[str, list[str]]
    daily_stock_data: tuple[DailyStockData, ...] = ()
    consecutive_up_limit_days: int = 3
    max_open_gap_up: float = 0.05
    max_positions: int = 50
    max_position_percent: float = 0.03
    holding_days: int = 10
    stop_loss: float = 0.05
    trailing_take_profit: float = 0.0
    trailing_take_profit_start: float = 0.0
    min_listed_days: int = 120
    initial_active_positions: dict[str, dict[str, Any]] | None = None
    excluded_name_prefixes: tuple[str, ...] = ("*ST", "ST", "\u9000\u5e02")
    target_weight_planner: str = "equal_weight"
    target_weight_planner_error_policy: str = "raise"
    local_exit_authoritative: bool = True
    predictions_database: str = ""
    predictions_table: str = ""
    risk_manager_base_url: str = ""
    risk_manager_risk_model_id: str = ""
    alpha_model_id: str = ""
    risk_manager_mode: str = "simulation"
    risk_manager_timeout_secs: float = 10.0
    process_targets_on_timer: bool = False
    process_targets_interval_secs: float = 2.0
    auto_replan_enabled: bool = True
    price_limit_replan_windows: str | None = None
    scheduled_replan_times: tuple[str, ...] = ()
    task_orchestration_config: str = "configs/task_orchestration.yaml"


class TargetModelPredictionsStrategy(OrchestratedStrategyMixin, TargetQuantityStrategy):
    """
    Model-prediction target provider using the reusable target-quantity executor.

    This class decides the target share counts (via the risk-manager planner). The
    inherited executor decides how to reach them through Nautilus account, cache, and
    order APIs.
    """

    _PROCESS_TARGETS_TIMER = "TARGET-MODEL-PROCESS-TARGETS"
    _PRICE_COMPARISON_TOLERANCE = PRICE_COMPARISON_TOLERANCE

    def __init__(self, config: TargetModelPredictionsStrategyConfig) -> None:
        super().__init__(config)
        self._auction_replay_model = None
        from trading_orchestration.components.planners.planning_context_builder import PlanningContextBuilder
        self.planning_context_builder = PlanningContextBuilder(self)
        if not isinstance(config.auto_replan_enabled, bool):
            raise ValueError("auto_replan_enabled must be a boolean")
        if int(config.consecutive_up_limit_days) < 0:
            raise ValueError("consecutive_up_limit_days must be non-negative")
        if not 0.0 <= float(config.max_open_gap_up) <= 1.0:
            raise ValueError("max_open_gap_up must be between 0 and 1")
        self._stock_by_instrument: dict[str, str] = {}
        self._instrument_by_stock: dict[str, InstrumentId] = {}
        self._update_instrument_stock_codes(config.instrument_stock_codes)
        self._signals_by_date = normalize_signals(config.signals_by_date)
        self._prediction_ranks_by_date = normalize_prediction_ranks(
            config.prediction_ranks_by_date,
        )
        self._latest_signal_by_stock_date = latest_signal_index(self._signals_by_date)
        self._trading_dates = [pd.Timestamp(value).date() for value in config.trading_dates]
        self._listed_dates = {
            stock_code: pd.Timestamp(value).date()
            for stock_code, value in config.listed_dates.items()
            if value
        }
        self._st_by_date = {pd.Timestamp(key).date(): set(values) for key, values in config.st_by_date.items()}
        self._suspended_by_date = {
            pd.Timestamp(key).date(): set(values)
            for key, values in config.suspended_by_date.items()
        }
        self._daily_stock_data = index_daily_stock_data(config.daily_stock_data)
        self._limit_history_warnings: set[tuple[date, str, str]] = set()
        self._open_gap_warnings: set[tuple[date, str]] = set()
        self._active_positions = normalize_initial_active_positions(config.initial_active_positions)
        self._position_costs: dict[str, PositionCost] = {}
        self._position_cost_decisions: dict[str, dict[str, Any]] = {}
        self._position_cost_warnings: set[tuple[date, str, str]] = set()
        self._backtest_position_checkpoints: dict[str, dict[date, PositionCheckpoint]] = {}
        self._processed_dates: set[date] = set()
        self._target_planner = build_model_target_planner(config, self.log)
        self._recent_target_loader: Callable[[date, date, list[str]], dict[str, date]] | None = None
        self._position_cost_loader: Callable[
            [date, list[str]], tuple[dict[str, list[PositionCheckpoint]], dict[str, list[CostFill]]],
        ] | None = None
        self._divid_events_loader: Callable[[list[str]], dict[str, list[tuple[date, float]]]] | None = None
        self._target_alert_reporter: Callable[[str, str, dict[str, Any]], bool | None] | None = None
        self.signal_events: list[ModelPredictionSignalEvent] = []
        self._auto_replan_enabled = config.auto_replan_enabled
        self._replan_triggers = ReplanTriggerTracker()
        self._price_limit_replan_triggers = PriceLimitReplanTriggerPolicy(
            self._replan_triggers, config.price_limit_replan_windows,
        )
        self._planning_attempt_persister = None
        self._committed_plan_loader = None
        self._auction_quantity_loader: Callable[[date, str], dict[str, Any] | None] | None = None
        self._latest_planning_inputs: dict[str, Any] = {}
        self.planning_attempts: dict[str, dict[str, Any]] = {}
        from trading_orchestration.configuration.orchestration_config import OrchestrationConfig
        from trading_orchestration.adapters.strategy_bridge import StrategyBridge
        self.orchestration = StrategyBridge(self, OrchestrationConfig.load(config.task_orchestration_config))

    def configure_planning_archive(self, persister, loader=None, *, auction_quantity_loader=None) -> None:
        self._planning_attempt_persister = persister
        self._committed_plan_loader = loader
        self._auction_quantity_loader = auction_quantity_loader

    def restore_auction_quantities(self, day: date) -> None:
        if (self.config.risk_manager_risk_model_id.strip() != CLIENT_QUANTITY_MODEL
                or self._auction_quantity_loader is None):
            return
        current = self.auction_session.quantity_snapshot
        if current is not None and current.trading_date == day:
            return
        archived = self._auction_quantity_loader(day, CLIENT_QUANTITY_MODEL)
        if archived is not None:
            snapshot = AuctionQuantitySnapshot.from_inputs(day, archived["request_id"], archived["inputs"])
            self.auction_session.quantity_snapshot = snapshot
            self.log.info(f"auction quantities restored date={day} request_id={snapshot.request_id} "
                          f"snapshot_ts_ns={snapshot.snapshot_ts_ns} stocks={len(snapshot.quantities)}")

    def begin_planning_attempt(self, attempt: PlanningAttempt, *, optimizer_pending: bool) -> None:
        inputs = attempt.inputs
        current = self.auction_session.quantity_snapshot
        if (not optimizer_pending or self.config.risk_manager_risk_model_id.strip() != CLIENT_QUANTITY_MODEL
                or inputs["context"]["stage"] != "opening_auction"
                or not inputs["request"]["auction_virtual_match_quantities"]
                or (current is not None and current.trading_date == attempt.trading_date)):
            self.archive_planning_attempt(attempt)
            return
        inputs["auction_quantity_snapshot_model"] = CLIENT_QUANTITY_MODEL
        try:
            snapshot = AuctionQuantitySnapshot.from_inputs(attempt.trading_date, attempt.request_id, inputs)
            self.archive_planning_attempt(attempt)
        except Exception:
            del inputs["auction_quantity_snapshot_model"]
            raise
        self.auction_session.quantity_snapshot = snapshot
        self.log.info(f"auction quantities frozen date={snapshot.trading_date} request_id={snapshot.request_id} "
                      f"snapshot_ts_ns={snapshot.snapshot_ts_ns} stocks={len(snapshot.quantities)}")

    def archive_planning_attempt(self, attempt: PlanningAttempt, plan=None) -> None:
        if self._planning_attempt_persister is not None:
            self._planning_attempt_persister(attempt, plan)
        self.planning_attempts[attempt.request_id] = attempt.payload(plan)

    def accept_model_target_plan(self, plan: ModelTargetPlan, *, bypass_pause: bool = False) -> None:
        self.trading_state.planned_models[self._plan_version(plan)] = plan
        self.update_target_quantities(self._target_quantities_from_plan(plan),
                                      target_date=plan.trading_date, reason=plan.reason,
                                      version=self._plan_version(plan), signal_date=plan.signal_date,
                                      bypass_pause=bypass_pause, bypass_replanning=True)

    def request_replanning(self) -> str:
        from strategies.replan_triggers import CancellationWindowReplanValidity
        validity = CancellationWindowReplanValidity()
        deadline = validity.deadline(self)
        if deadline is None or not validity.allows(self, self._clock_date(), starting=True):
            raise ValueError("manual replanning requires an open cancellation window")
        return self.orchestration.request("manual_replan", validity, expires_ns=deadline)

    def set_auto_replan_enabled(self, enabled: bool) -> None:
        if not isinstance(enabled, bool):
            raise ValueError("auto_replan_enabled must be a boolean")
        with self._trading_action_lock:
            if enabled and not self._auto_replan_enabled:
                self._replan_triggers.reset()
            self._auto_replan_enabled = enabled

    def automatic_replanning_allowed(self) -> bool:
        return (self._auto_replan_enabled and not self._trading_paused
                and not self._target_updates_paused
                and self._target_reason not in (SELL_REASON, SELL_ALL_REASON))

    def on_stop(self) -> None:
        self.orchestration.stop()
        super().on_stop()

    def configure_recent_target_loader(
        self,
        loader: Callable[[date, date, list[str]], dict[str, date]] | None,
    ) -> None:
        """
        Inject a loader for the most-recent positive-target date per held stock.

        Signature: ``loader(trading_date, cutoff_trade_date, stock_codes) ->
        {stock_code: recent_target_date}``. Live wiring queries ``live_target_portfolio``
        for the last ``target_qty > 0`` date (before_trading preferred) within the
        window ``[cutoff_trade_date, trading_date)``. Backtests leave this unset and
        fall back to each position's entry date when no loader is configured.
        """
        self._recent_target_loader = loader

    def configure_position_cost_loader(
        self,
        loader: Callable[
            [date, list[str]], tuple[dict[str, list[PositionCheckpoint]], dict[str, list[CostFill]]],
        ],
    ) -> None:
        """Supply confirmed live position checkpoints and persisted executions."""
        self._position_cost_loader = loader

    def configure_divid_events_loader(
        self,
        loader: Callable[[list[str]], dict[str, list[tuple[date, float]]]] | None,
    ) -> None:
        """Supply Big QMT back-adjustment coefficients. Missing keys mean unknown."""
        self._divid_events_loader = loader

    def configure_target_alert_reporter(
        self,
        reporter: Callable[[str, str, dict[str, Any]], bool | None] | None,
    ) -> None:
        """Inject live monitoring for target-input and planning failures."""
        self._target_alert_reporter = reporter

    def _update_instrument_stock_codes(
        self,
        instrument_stock_codes: dict[str, str],
    ) -> None:
        for instrument_id, stock_code in instrument_stock_codes.items():
            normalized = normalize_stock_code(stock_code)
            if normalized:
                self._stock_by_instrument[str(instrument_id)] = normalized
        self._instrument_by_stock = {
            stock_code: InstrumentId.from_str(instrument_id)
            for instrument_id, stock_code in self._stock_by_instrument.items()
        }

    def _stock_code_for_instrument(self, instrument_id_text: str) -> str:
        stock_code = normalize_stock_code(
            self._stock_by_instrument.get(instrument_id_text),
        )
        if stock_code:
            return stock_code
        instrument_id = InstrumentId.from_str(instrument_id_text)
        stock_code = normalize_stock_code(instrument_id.symbol)
        if stock_code:
            self._stock_by_instrument[instrument_id_text] = stock_code
            self._instrument_by_stock[stock_code] = instrument_id
        return stock_code

    def instrument_id_for_stock_code(self, stock_code: str) -> InstrumentId | None:
        """Resolve a normalized stock code through the configured Nautilus universe."""
        normalized = normalize_stock_code(stock_code)
        return self._instrument_by_stock.get(normalized)

    def refresh_reference_data(
        self,
        instrument_ids: list[InstrumentId],
        bar_types: dict[str, BarType],
        instrument_stock_codes: dict[str, str],
        signals_by_date: dict[str, list[dict[str, Any]]],
        prediction_ranks_by_date: dict[str, dict[str, int]],
        trading_dates: list[str],
        listed_dates: dict[str, str],
        st_by_date: dict[str, list[str]],
        suspended_by_date: dict[str, list[str]],
        daily_stock_data: tuple[DailyStockData, ...],
        last_closes: dict[str, float] | None = None,
        subscribe_new_bars: bool = True,
        unsubscribe_removed_bars: bool = False,
    ) -> None:
        self.refresh_target_instruments(
            instrument_ids=instrument_ids,
            bar_types=bar_types,
            last_closes=last_closes,
            subscribe_new_bars=subscribe_new_bars,
            unsubscribe_removed_bars=unsubscribe_removed_bars,
        )
        self._update_instrument_stock_codes(instrument_stock_codes)
        self._signals_by_date = normalize_signals(signals_by_date)
        self._prediction_ranks_by_date = normalize_prediction_ranks(
            prediction_ranks_by_date,
        )
        self._latest_signal_by_stock_date = latest_signal_index(self._signals_by_date)
        refreshed_trading_dates = [pd.Timestamp(value).date() for value in trading_dates]
        self._trading_dates = sorted(set(self._trading_dates).union(refreshed_trading_dates))
        self._listed_dates = {
            stock_code: pd.Timestamp(value).date()
            for stock_code, value in listed_dates.items()
            if value
        }
        self._st_by_date = {pd.Timestamp(key).date(): set(values) for key, values in st_by_date.items()}
        self._suspended_by_date = {
            pd.Timestamp(key).date(): set(values)
            for key, values in suspended_by_date.items()
        }
        self._daily_stock_data = index_daily_stock_data(daily_stock_data)
        try:
            today = pd.Timestamp(self.clock.utc_now()).tz_convert(self.config.timezone_name).date()
        except Exception:
            return
        if not (self.config.auction_enabled and today in self.auction_session.frozen_dates):
            self._processed_dates.discard(today)
        if self._within_trading_window():
            self._process_trading_day_once(today, "refresh")

    def on_target_bar(self, bar: Bar) -> None:
        trading_date = bar_date(bar, self.config.timezone_name)
        self._process_trading_day_once(trading_date, "bar")

    def on_start(self) -> None:
        super().on_start()
        self._start_process_targets_timer()
        self.orchestration.start()

    def _start_process_targets_timer(self) -> None:
        interval_secs = float(self.config.process_targets_interval_secs)
        if bool(self.config.process_targets_on_timer) and interval_secs > 0:
            self.clock.set_timer(
                name=self._PROCESS_TARGETS_TIMER,
                interval=timedelta(seconds=interval_secs),
                callback=self._on_process_targets_timer,
                fire_immediately=False,
            )

    def _on_process_targets_timer(self, _event: Any) -> None:
        if self._within_trading_window():
            trading_date = self._clock_date()
            self._process_trading_day_once(trading_date, "timer")

    def _process_trading_day_once(self, trading_date: date, trigger: str) -> bool:
        if self._replanning_blocked or self._target_updates_paused:
            return False
        if trading_date in self._processed_dates:
            return False
        self.orchestration.request("daily_planning", expires_ns=self.orchestration.deadline())
        return False

    def restore_committed_plan(self, trading_date: date, archived: dict[str, Any]) -> None:
        from trading_orchestration.adapters.plan_archive_adapter import plan_from_archive
        model = plan_from_archive(archived)
        self.trading_state.planned_models[archived["version"]] = model
        self._roll_trading_day(trading_date)
        for iid, extra in archived.get("target_extra", {}).items():
            if extra.get("execution_phase") == "opening_auction":
                self.auction_session.frozen_dates.add(trading_date)
                if extra.get("prediction_rank") is not None:
                    self.auction_session.ranks[iid] = int(extra["prediction_rank"])
        self.update_target_quantities(archived["quantities"], target_date=trading_date,
                                      reason=archived["reason"], version=archived["version"],
                                      signal_date=archived["signal_date"])

    def _has_expected_signal_date(self, trading_date: date) -> bool:
        expected_signal_date = previous_trading_date(self._trading_dates, trading_date)
        if expected_signal_date is None:
            raise RuntimeError(f"no previous trading date available for {trading_date}")
        if expected_signal_date in self._signals_by_date:
            return True
        message = (
            "Previous-trading-date signal data is missing; "
            f"{'keeping current targets' if self._target_version else 'using local safety plan'}: "
            f"trading_date={trading_date} expected_signal_date={expected_signal_date}"
        )
        self.log.error(message)
        reporter = self._target_alert_reporter
        if reporter is None:
            return False
        try:
            reporter(
                "TARGET-MODEL-SIGNAL-DATA-MISSING",
                "failed",
                {
                    "trading_date": trading_date,
                    "expected_signal_date": expected_signal_date,
                },
            )
        except Exception as exc:
            self.log.warning(f"Could not queue DingTalk missing-signal-data alert: {exc}")
        return False

    def plan_version(self, plan: ModelTargetPlan) -> str:
        """Public alias of the version string used by update_target_quantities."""
        return self._plan_version(plan)

    def _resolve_signal_date(self, trading_date: date) -> date | None:
        return previous_trading_date(self._trading_dates, trading_date)

    def _refresh_position_costs(self, trading_date: date) -> None:
        held = self._held_quantities()
        loader = self._position_cost_loader
        self._position_costs = {}
        self._position_cost_decisions = {}
        if not held:
            self._active_positions.clear()
            return

        history_error = False
        checkpoints = {}
        fills = {}
        if loader is None:
            fills = self._backtest_cost_fills(trading_date, held.keys())
            checkpoints = {
                iid: [point for day, point in self._backtest_position_checkpoints.get(iid, {}).items()
                      if day < trading_date]
                for iid in held
            }
        else:
            try:
                checkpoints, fills = loader(trading_date, list(held))
            except Exception as exc:
                self.log.warning(f"Could not load persisted position cost history: {exc}")
                history_error = True

        weighted_buys = {}
        codes = {iid: self._stock_code_for_instrument(iid) for iid in held}
        for iid, quantity in held.items():
            if history_error:
                cost = PositionCost(unavailable="trade_history_unavailable")
                buys = []
            else:
                cost, buys = prepare_position_cost(
                    fills.get(iid, []), checkpoints.get(iid, []), quantity, trading_date,
                    initially_flat=loader is None,
                )
            self._position_costs[iid] = cost
            weighted_buys[iid] = buys

        events_by_stock = {}
        event_loader = self._divid_events_loader
        if loader is not None and event_loader is not None:
            stocks = sorted({
                codes[iid] for iid, cost in self._position_costs.items()
                if cost.unavailable is None and cost.entry_date is not None
                and cost.entry_date < trading_date
            })
            if stocks:
                try:
                    events_by_stock = event_loader(stocks)
                except Exception as exc:
                    self.log.warning(f"Could not load current dividend events: {exc}")

        active_positions = {}
        for iid, cost in self._position_costs.items():
            stock_code = codes[iid]
            adjust_position_cost(
                cost, weighted_buys[iid], stock_code, trading_date, self._trading_dates, self._daily_stock_data,
                live=loader is not None, today_events=events_by_stock.get(stock_code),
            )
            signal_state = self._latest_signal_state(stock_code, trading_date)
            active_positions[iid] = {
                "entry_date": cost.entry_date,
                "last_signal_date": signal_state.get("last_signal_date", trading_date),
                "score": signal_state.get("score", 0.0),
            }
            factor_today = cost.factors.get(trading_date)
            average_today = (cost.adjusted_average / factor_today
                             if cost.adjusted_average is not None and factor_today is not None else None)
            self._position_cost_decisions[iid] = {
                "entry_date": cost.entry_date,
                "replayed_quantity": cost.replayed_quantity,
                "held_quantity": held[iid],
                "position_quantity_mismatch": cost.position_quantity_mismatch,
                "snapshot_quantity_mismatches": cost.snapshot_quantity_mismatches,
                "entry_price": cost.average if cost.unavailable is None else None,
                "adjusted_average": cost.adjusted_average,
                "average_on_current_basis": average_today,
                "unavailable": cost.unavailable,
                "adjustment_unavailable": cost.adjustment_unavailable,
            }
            reason = cost.unavailable or cost.adjustment_unavailable
            if reason is not None:
                self._warn_position_cost(trading_date, iid, reason)
        self._active_positions = active_positions

    def _backtest_cost_fills(
        self, trading_date: date, held_instruments: Iterable[str],
    ) -> dict[str, list[CostFill]]:
        fills: dict[str, list[CostFill]] = {}
        for iid in held_instruments:
            unique = {}
            for order in self.cache.orders(instrument_id=InstrumentId.from_str(iid), strategy_id=self.id):
                for event in order.events:
                    if not isinstance(event, OrderFilled) or is_reconciliation_fill(event, order):
                        continue
                    day = self._event_trading_date(event.ts_event)
                    if day is None or day > trading_date:
                        continue
                    trade_id = str(event.trade_id)
                    fill = CostFill(day, trade_id, event.ts_event,
                                    "buy" if event.order_side == OrderSide.BUY else "sell",
                                    event.last_qty.as_decimal(), event.last_px.as_decimal())
                    unique[day, trade_id] = fill
            fills[iid] = list(unique.values())
        return fills

    def _warn_position_cost(self, trading_date: date, instrument_id: str, reason: str) -> None:
        key = trading_date, instrument_id, reason
        if key not in self._position_cost_warnings:
            self._position_cost_warnings.add(key)
            self.log.warning(f"Position cost unavailable: date={trading_date} "
                             f"instrument_id={instrument_id} reason={reason}")

    def on_order_filled(self, event: OrderFilled) -> None:
        if self._position_cost_loader is None and isinstance(event, OrderFilled):
            day = self._event_trading_date(event.ts_event)
            if day is not None:
                quantity = sum(
                    position.signed_qty
                    for position in self.cache.positions_open(instrument_id=event.instrument_id)
                )
                self._backtest_position_checkpoints.setdefault(str(event.instrument_id), {})[day] = (
                    PositionCheckpoint(day, True, int(quantity))
                )
        super().on_order_filled(event)

    def on_position_closed(self, event: PositionClosed) -> None:
        super().on_position_closed(event)
        if self._current_quantity(event.instrument_id) <= 0:
            self._active_positions.pop(str(event.instrument_id), None)

    def _latest_signal_state(self, stock_code: str, trading_date: date) -> dict[str, Any]:
        latest_date = None
        latest_signal = None
        for signal_date, signal in self._latest_signal_by_stock_date.get(stock_code, []):
            if signal_date > trading_date:
                break
            latest_date = signal_date
            latest_signal = signal
        if latest_signal is None:
            return {}
        return {
            "last_signal_date": latest_date,
            "score": float(latest_signal.get("score", 0.0)),
        }

    def _holding_exclusion(
        self,
        trading_date: date,
        signal_date: date | None,
        instrument_id: str,
        exit_rank: int,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> str | None:
        """Evaluate local exit rules against verified fill costs and planning prices."""
        state = self._active_positions.get(instrument_id, {})
        cost = self._position_costs.get(instrument_id)
        stock_code = self._stock_code_for_instrument(instrument_id)
        exit_price, price_source = self._exit_price_with_source(instrument_id, planning_context=planning_context)
        previous = previous_trading_date(self._trading_dates, trading_date)
        price_day = trading_date
        if price_source == "prev_close":
            self._log_missing_exit_open_price(
                trading_date=trading_date, instrument_id=instrument_id,
                stock_code=stock_code, fallback_price=exit_price,
            )
            # The tick's last_close can be today's ex-rights reference. Use the
            # historical raw close when comparing on the previous session's basis.
            row = self._daily_stock_data.get((stock_code, previous))
            exit_price = None if row is None else row.close
            price_day = previous

        comparable_price = (Decimal(str(exit_price))
                            if exit_price is not None and math.isfinite(exit_price) and exit_price > 0 else None)
        raw_cost = cost.average if cost is not None and cost.unavailable is None else None
        adjusted_average = None if cost is None else cost.adjusted_average
        factor = None if cost is None else cost.factors.get(price_day)
        threshold = Decimal(1) - Decimal(str(self.config.stop_loss))
        stop_price = adjusted_average * threshold / factor if adjusted_average is not None and factor else None
        stop_triggered = (comparable_price is not None and stop_price is not None
                          and comparable_price <= stop_price)
        raw_triggered = (comparable_price is not None and raw_cost is not None
                         and comparable_price <= raw_cost * threshold)

        trailing_price = None
        if cost is not None and cost.entry_date != trading_date:
            if planning_context is not None:
                if comparable_price is not None and factor is not None:
                    trailing_price = comparable_price * factor
            elif previous in cost.factors:
                row = self._daily_stock_data.get((stock_code, previous))
                if row is not None and row.close is not None and row.close > 0:
                    trailing_price = Decimal(str(row.close)) * cost.factors[previous]
        peak = None if cost is None else cost.peak
        trailing_stop = None
        activation = Decimal(1) + Decimal(str(max(0.0, self.config.trailing_take_profit_start)))
        if (peak is not None and adjusted_average is not None and self.config.trailing_take_profit > 0
                and peak >= adjusted_average * activation):
            trailing_stop = peak * (Decimal(1) - Decimal(str(self.config.trailing_take_profit)))
        trailing_triggered = (trailing_price is not None and trailing_stop is not None
                              and trailing_price <= trailing_stop)

        decision = {
            "open_price": exit_price,
            "price_source": price_source,
            "price_date": price_day,
            "entry_price": raw_cost,
            "adjusted_average": adjusted_average,
            "stop_loss_price": stop_price,
            "comparison_unavailable": (
                "comparison_price_unavailable" if comparable_price is None else
                "comparison_basis_unavailable" if adjusted_average is not None and factor is None else None
            ),
            "stop_triggered_adjusted": (
                stop_triggered if stop_price is not None and comparable_price is not None else None
            ),
            "stop_triggered_raw": raw_triggered if raw_cost is not None and comparable_price is not None else None,
            "trailing_price": trailing_price,
            "high_price": peak,
            "trailing_stop_price": trailing_stop,
            "trailing_basis": "adjusted",
        }
        if cost is not None:
            self._position_cost_decisions[instrument_id].update(decision)
        if stop_price is not None and raw_cost is not None and comparable_price is not None:
            raw_stop = raw_cost * threshold
            if raw_stop != stop_price:
                message = (
                    f"[stop-loss comparison] date={trading_date} stock_code={stock_code} "
                    f"price={comparable_price} source={price_source} raw_stop={raw_stop:.6f} "
                    f"adjusted_stop={stop_price:.6f} applied(adjusted)={stop_triggered} "
                    f"shadow(raw)={raw_triggered}"
                )
                if stop_triggered != raw_triggered:
                    self.log.warning(message)
                else:
                    self.log.info(message)

        untradable = self._untradable_reason(stock_code, trading_date)
        if untradable:
            signal_name = untradable
        elif stop_triggered:
            signal_name = "stop_triggered"
        elif trailing_triggered:
            signal_name = "trailing_take_profit_triggered"
        else:
            return None
        self._record_signal(
            signal_date=signal_date or trading_date, instrument_id=instrument_id,
            stock_code=stock_code, signal_name=signal_name, score=state.get("score"),
            rank=exit_rank, side="sell",
            extra={key: float(value) if isinstance(value, Decimal) else planning_json(value)
                   for key, value in decision.items()},
        )
        return signal_name

    def _untradable_reason(self, stock_code: str, trading_date: date) -> str | None:
        if stock_code in self._suspended_by_date.get(trading_date, set()):
            return "suspended"
        if stock_code in self._st_by_date.get(trading_date, set()):
            return "st"
        return None

    def _exit_price_with_source(
        self, instrument_id_text: str, *, planning_context: ModelTargetPlanningContext | None = None,
    ) -> tuple[float | None, str | None]:
        if planning_context is not None:
            return self._open_price_with_source(instrument_id_text, planning_context=planning_context)
        price = self._today_open_price(instrument_id_text)
        if price is not None:
            return price, "open"
        close = self._last_close.get(instrument_id_text)
        return (float(close), "prev_close") if close is not None and close > 0 else (None, None)

    def _log_missing_exit_open_price(
        self,
        trading_date: date,
        instrument_id: str,
        stock_code: str,
        fallback_price: float | None,
    ) -> None:
        if self.log is None:
            return
        self.log.warning(
            f"model target exit using previous close: missing open price "
            f"date={trading_date} instrument_id={instrument_id} "
            f"stock_code={stock_code} fallback_price={fallback_price}",
            color=LogColor.YELLOW,
        )

    def _today_open_price(self, instrument_id_text: str) -> float | None:
        open_price = self._today_open.get(instrument_id_text)
        if open_price is None or open_price <= 0:
            return None
        return float(open_price)

    def _log_missing_new_entry_open_price(
        self,
        trading_date: date,
        signal_date: date,
        instrument_id: str,
        stock_code: str,
    ) -> None:
        if self.log is None:
            return
        self.log.warning(
            f"skipping model prediction candidate: missing open price "
            f"date={trading_date} signal_date={signal_date} "
            f"instrument_id={instrument_id} stock_code={stock_code}",
            color=LogColor.YELLOW,
        )

    def _log_missing_holding_open_price(
        self,
        trading_date: date,
        instrument_id: str,
        stock_code: str,
        quantity: int,
    ) -> None:
        if self.log is None:
            return
        self.log.warning(
            f"dropping held position from current_holdings: no sizing price "
            f"(open and last_close both unavailable) date={trading_date} "
            f"instrument_id={instrument_id} stock_code={stock_code} quantity={quantity}; "
            f"holding will not be sent to the planner and may be liquidated as a non-target",
            color=LogColor.YELLOW,
        )

    def prepare_target_planning(self, trading_date: date, context: ModelTargetPlanningContext):
        self._refresh_position_costs(trading_date)
        signal_date = self._resolve_signal_date(trading_date)
        degraded = None if self._has_expected_signal_date(trading_date) else "missing_signal_data"
        request, forced_exits = self._target_planning_request(trading_date, signal_date,
                                                             planning_context=context)
        return request, forced_exits, degraded

    def capture_planning_inputs(self, request, forced_exits, context) -> dict[str, Any]:
        quantities = self._held_quantities()
        fills = {}
        for iid in sorted(set(request.active_instrument_ids) | quantities.keys()):
            buy, sell = self.planning_today_fills(iid, request.trading_date)
            fills[iid] = {"buy_qty": str(buy), "sell_qty": str(sell)}
        return {"context": planning_json(context), "request": planning_json(request),
                "forced_exits": planning_json(forced_exits), "actual_holdings": quantities,
                "today_fills": fills, "position_costs": planning_json(self._position_cost_decisions)}

    def finish_target_planning(self, request, forced_exits, planning_context, plan,
                               *, error=None, degraded_reason=None) -> ModelTargetPlan | None:
        self._last_planning_error = str(error) if error is not None else degraded_reason
        if error is not None:
            self._report_risk_manager_failure(request.trading_date, request.signal_date, error)
        if error is not None or degraded_reason is not None:
            if self._target_version:
                return None
            return self._local_safety_plan(
                request,
                forced_exits,
                degraded_reason or "risk_manager_failure",
                planning_context=planning_context,
            )
        annotated = self._annotate_plan(plan, request, planning_context=planning_context)
        if bool(self.config.local_exit_authoritative):
            annotated = self._apply_forced_exit_overrides(annotated, forced_exits,
                                                         planning_context=planning_context)
        try:
            self._validate_planning_permissions(annotated, request)
        except ValueError as exc:
            return self.finish_target_planning(request, forced_exits, planning_context, None, error=exc)
        return annotated

    @staticmethod
    def _validate_planning_permissions(plan: ModelTargetPlan, request: ModelTargetPlanningRequest) -> None:
        holdings = {holding.instrument_id: holding for holding in request.current_holdings}
        candidates = {candidate.instrument_id: candidate for candidate in request.candidates}
        targets = {target.instrument_id: target.quantity for target in plan.targets}
        if len(targets) != len(plan.targets):
            raise ValueError("planner returned duplicate target instruments")
        for iid in holdings.keys() | candidates.keys():
            holding, candidate = holdings.get(iid), candidates.get(iid)
            quantity = 0 if holding is None else holding.quantity
            target = targets.get(iid, 0)
            if target is None or target < 0:
                raise ValueError(f"planner returned invalid target quantity for {iid}")
            can_buy = (holding is None or holding.can_buy) and (candidate is None or candidate.can_buy)
            can_sell = (holding is None or holding.can_sell) and (candidate is None or candidate.can_sell)
            if (not can_buy and target > quantity) or (not can_sell and target < quantity):
                raise ValueError(f"planner violated trading permissions for {iid}")

    def _report_risk_manager_failure(
        self,
        trading_date: date,
        signal_date: date | None,
        exc: Exception,
    ) -> None:
        message = (
            f"risk-manager planning failed; "
            f"{'keeping current targets' if self._target_version else 'using local safety plan'}: "
            f"trading_date={trading_date} signal_date={signal_date} error={exc}"
        )
        self.log.error(message)
        reporter = self._target_alert_reporter
        if reporter is None:
            return
        try:
            reporter(
                "TARGET-MODEL-RISK-MANAGER-FAILURE",
                "failed",
                {
                    "trading_date": trading_date,
                    "signal_date": signal_date,
                    "error": str(exc),
                },
            )
        except Exception as report_exc:
            self.log.warning(f"Could not queue DingTalk risk-manager failure alert: {report_exc}")

    def _local_safety_plan(
        self,
        request: ModelTargetPlanningRequest,
        forced_exits: dict[str, ForcedExit],
        degraded_reason: str,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> ModelTargetPlan:
        targets = [
            self._local_target_info(
                instrument_id,
                forced_exits[instrument_id].target_quantity if instrument_id in forced_exits else quantity,
                planning_context=planning_context,
            )
            for instrument_id, quantity in self._held_quantities().items()
        ]
        return ModelTargetPlan(
            trading_date=request.trading_date,
            signal_date=request.signal_date,
            targets=targets,
            reason=f"local_exit_{degraded_reason}",
            total_asset=request.total_asset,
            investable_asset=request.investable_asset,
            persistable=False,
            degraded_reason=degraded_reason,
        )

    def _apply_forced_exit_overrides(
        self,
        plan: ModelTargetPlan,
        forced_exits: dict[str, ForcedExit],
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> ModelTargetPlan:
        if not forced_exits:
            return plan
        targets_by_instrument = {target.instrument_id: target for target in plan.targets}
        for instrument_id in forced_exits:
            targets_by_instrument[instrument_id] = self._local_target_info(
                instrument_id, forced_exits[instrument_id].target_quantity, planning_context=planning_context)
        return dataclasses.replace(
            plan,
            targets=[targets_by_instrument[key] for key in sorted(targets_by_instrument)],
        )

    def _held_quantities(self) -> dict[str, int]:
        quantities: dict[str, int] = {}
        for instrument_id in sorted(self._held_instrument_ids()):
            quantity = int(self._current_quantity(InstrumentId.from_str(instrument_id)))
            if quantity > 0:
                quantities[instrument_id] = quantity
        return quantities

    def _local_target_info(
        self, instrument_id: str, quantity: int, *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> TargetInfo:
        price, price_source = self._open_price_with_source(instrument_id, planning_context=planning_context)
        stock_code = self._stock_code_for_instrument(instrument_id)
        inputs = None if planning_context is None else planning_context.instruments.get(instrument_id)
        return TargetInfo(
            stock_code=stock_code,
            weight=None,
            quantity=int(quantity),
            target_context=TargetContext(
                price=price,
                price_source=price_source,
                planning_stage=None if planning_context is None else planning_context.stage,
                price_ts_init=None if planning_context is None else planning_context.ts_init,
                current_qty=int(self._current_quantity(InstrumentId.from_str(instrument_id))),
                market_status=(self._market_status_for(instrument_id) if planning_context is None
                               else None if inputs is None else inputs.market_status),
            ),
            target_version=None,
            instrument_id=instrument_id,
            is_locked=self._is_suspended_status(instrument_id),
        )

    def _annotate_plan(
        self,
        plan: ModelTargetPlan,
        request: ModelTargetPlanningRequest,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> ModelTargetPlan:
        """
        Stamp the sizing-input audit fields onto the plan so the bar path and the
        snapshot recorder persist consistent request metadata and asset figures
        without recomputing them. Planners stay unaware of price provenance.
        """
        candidates = {candidate.instrument_id: candidate for candidate in request.candidates}
        holdings = {holding.instrument_id: holding for holding in request.current_holdings}
        targets: list[TargetInfo] = []
        for target in plan.targets:
            candidate = candidates.get(target.instrument_id)
            holding = holdings.get(target.instrument_id)
            inputs = None if planning_context is None else planning_context.instruments.get(target.instrument_id)
            price_source = self._open_price_with_source(target.instrument_id, planning_context=planning_context)[1]
            targets.append(
                dataclasses.replace(
                    target,
                    target_context=TargetContext(
                        price=request.open_prices.get(target.instrument_id),
                        price_source=price_source,
                        price_ts_event=None if inputs is None else inputs.price_ts_event,
                        price_ts_init=None if planning_context is None else planning_context.ts_init,
                        planning_stage=None if planning_context is None else planning_context.stage,
                        prediction_rank=(candidate.rank if candidate is not None else
                                         self._prediction_ranks_by_date.get(request.signal_date, {}).get(
                                             target.stock_code)),
                        score=None if candidate is None else float(candidate.score),
                        expected_return=(
                            None
                            if candidate is None or candidate.expected_return is None
                            else float(candidate.expected_return)
                        ),
                        current_qty=None if holding is None else int(holding.quantity),
                        recent_target_date=(
                            None if holding is None else holding.recent_target_date
                        ),
                        recent_holding_days=None
                        if holding is None
                        else int(holding.recent_holding_days),
                        market_status=(self._market_status_for(target.instrument_id) if planning_context is None
                                       else None if inputs is None else inputs.market_status),
                    ),
                ),
            )
        return dataclasses.replace(
            plan,
            targets=targets,
            total_asset=request.total_asset,
            investable_asset=request.investable_asset,
        )

    def _target_planning_request(
        self,
        trading_date: date,
        signal_date: date | None,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> tuple[ModelTargetPlanningRequest, dict[str, ForcedExit]]:
        self.refresh_today_fills(trading_date)
        open_prices: dict[str, float] = {}
        forced_exits: dict[str, ForcedExit] = {}
        if bool(self.config.local_exit_authoritative):
            current_holdings = self._build_current_holdings(
                trading_date,
                signal_date,
                open_prices,
                forced_exits=forced_exits,
                planning_context=planning_context,
            )
            candidates = self._build_candidates(
                trading_date,
                signal_date,
                open_prices,
                excluded_instrument_ids=set(forced_exits),
                planning_context=planning_context,
            )
        else:
            # Preserve the pre-switch request path exactly: candidates are built
            # normally, while triggered holdings are only removed from current state.
            candidates = self._build_candidates(trading_date, signal_date, open_prices, planning_context=planning_context)
            current_holdings = self._build_current_holdings(
                trading_date,
                signal_date,
                open_prices,
                forced_exits=forced_exits,
                planning_context=planning_context,
            )
        # TEMP: for account 86008933, force recent_holding_days=3 so these holdings are
        # easy to drop/liquidate via the risk manager.
        #if self._account_id_equals(86008933):
        #    current_holdings = [
        #        dataclasses.replace(holding, recent_holding_days=3)
        #        for holding in current_holdings
        #    ]
        active_ids = sorted(
            {candidate.instrument_id for candidate in candidates}
            | {holding.instrument_id for holding in current_holdings},
        )
        venue = self._instrument_ids[0].venue if self._instrument_ids else None
        account = self.portfolio.account(venue=venue)
        if account is None:
            raise ValueError(f"Planning requires a Nautilus account for venue={venue}")
        account_id = account.id.get_id()
        total_asset = float(self._portfolio_value())
        # The sizing basis includes every actual holding, before local exclusions
        # or sellable-quantity reductions applied to current_holdings.
        holdings_value = 0.0
        for instrument_id, quantity in self._held_quantities().items():
            price = open_prices.get(instrument_id)
            if price is None:
                price, _ = self._open_price_with_source(
                    instrument_id, planning_context=planning_context,
                )
            if price is None or not math.isfinite(price) or price <= 0:
                raise ValueError(
                    f"Planning requires a valid price to value holding {instrument_id}",
                )
            holdings_value += quantity * price
        if self._account_id_equals(86904088000):
            investable_asset = float(holdings_value * 1.01)
        else:
            investable_asset = total_asset * (
                1.0 - float(self.config.target_cash_buffer_percent)
            )
        if investable_asset <= 0:
            investable_asset = float(self.config.initial_cash)
        if investable_asset <= holdings_value:
            self.log.warning(
                f"investable_asset <= holdings_value: investable_asset={investable_asset} "
                f"holdings_value={holdings_value} total_asset={total_asset} ")
            investable_asset = float(holdings_value) * 1.005
        auction_quantities = self._planning_auction_quantities(
            trading_date, planning_context, candidates, current_holdings,
        )
        request = ModelTargetPlanningRequest(
            trading_date=trading_date,
            signal_date=signal_date,
            active_instrument_ids=active_ids,
            candidates=candidates,
            current_holdings=current_holdings,
            target_cash_buffer_percent=float(self.config.target_cash_buffer_percent),
            max_position_percent=float(self.config.max_position_percent),
            total_asset=total_asset,
            investable_asset=investable_asset,
            open_prices=open_prices,
            account_id=account_id,
            auction_virtual_match_quantities=auction_quantities,
        )
        return request, forced_exits

    def _planning_auction_quantities(
        self, day: date, context: ModelTargetPlanningContext | None,
        candidates: list[ModelTargetCandidate], holdings: list[CurrentHolding],
    ) -> dict[str, int] | None:
        if self.config.risk_manager_risk_model_id.strip() != CLIENT_QUANTITY_MODEL:
            return None
        instruments = {item.stock_code: item.instrument_id for item in (*candidates, *holdings)}
        snapshot = self.auction_session.quantity_snapshot
        if snapshot is not None and snapshot.trading_date == day:
            quantities = {code: snapshot.quantities.get(code, 0) for code in instruments}
            missing = len(instruments.keys() - snapshot.quantities.keys())
            source = f"frozen request_id={snapshot.request_id} snapshot_ts_ns={snapshot.snapshot_ts_ns}"
        elif context is not None and context.stage == "opening_auction":
            quantities = {}
            missing = 0
            for code, instrument_id in instruments.items():
                inputs = context.instruments.get(instrument_id)
                quantity = None if inputs is None else inputs.auction_virtual_match_quantity
                missing += quantity is None
                quantities[code] = quantity or 0
            source = "opening_auction"
        else:
            self.log.warning(f"no auction quantity snapshot date={day}; using risk manager profile")
            return None
        self.log.info(f"auction quantities date={day} source={source} requested={len(quantities)} "
                      f"zero={sum(value == 0 for value in quantities.values())} missing={missing}")
        return quantities

    def _account_id_equals(self, account_number: int) -> bool:
        for account in self._broker_accounts():
            account_id = account.id
            if str(account_id.get_id()) == str(account_number):
                return True
        return False

    def _build_candidates(
        self,
        trading_date: date,
        signal_date: date | None,
        open_prices: dict[str, float],
        excluded_instrument_ids: set[str] | None = None,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> list[ModelTargetCandidate]:
        """
        Build the candidate list from the resolved signal date's signals only (not
        current holdings). Entry-ineligible signals (name prefixes, ST, suspension,
        minimum listed days, missing sizing price) are filtered out and recorded as
        ``entry_filtered`` signal events; the survivors carry their score, sizing open
        price, and their score as ``expected_return``.
        """
        signals = self._signals_by_date.get(signal_date, []) if signal_date else []
        candidates: list[ModelTargetCandidate] = []
        seen: set[str] = set()
        entry_rank = 0
        for signal in signals:
            stock_code = signal["stock_code"]
            instrument = self._instrument_by_stock.get(stock_code)
            if instrument is None:
                continue
            instrument_id = str(instrument)
            if instrument_id in seen:
                continue
            seen.add(instrument_id)
            skip_reason = (
                "local_exit"
                if instrument_id in (excluded_instrument_ids or set())
                else self._entry_skip_reason(stock_code, trading_date, planning_context=planning_context)
            )
            inputs = None if planning_context is None else planning_context.instruments.get(instrument_id)
            price = (self._today_open_price(instrument_id) if planning_context is None
                     else None if inputs is None else inputs.price)
            if skip_reason is None and price is None:
                self._log_missing_new_entry_open_price(
                    trading_date=trading_date,
                    signal_date=signal["date"],
                    instrument_id=instrument_id,
                    stock_code=stock_code,
                )
                skip_reason = "missing_open_price"
            if skip_reason:
                self._record_signal(
                    signal_date=signal["date"],
                    instrument_id=instrument_id,
                    stock_code=stock_code,
                    signal_name="entry_filtered",
                    score=signal["score"],
                    rank=signal.get("rank"),
                    side="buy",
                    selected=False,
                    extra={"reason": skip_reason},
                )
                continue
            can_buy, can_sell = self._planning_permissions(instrument_id, trading_date,
                                                          planning_context=planning_context)
            open_prices[instrument_id] = price
            entry_rank += 1
            score = float(signal["score"])
            candidates.append(
                ModelTargetCandidate(
                    instrument_id=instrument_id,
                    stock_code=normalize_stock_code(stock_code),
                    score=score,
                    open_price=price,
                    expected_return=score,
                    rank=int(signal["rank"]),
                    can_buy=can_buy,
                    can_sell=can_sell,
                ),
            )
            self._record_signal(
                signal_date=signal["date"],
                instrument_id=instrument_id,
                stock_code=stock_code,
                signal_name="model_prediction_score",
                score=score,
                rank=entry_rank,
                side="buy",
                selected=True,
            )
        return candidates

    def _build_current_holdings(
        self,
        trading_date: date,
        signal_date: date | None,
        open_prices: dict[str, float],
        forced_exits: dict[str, ForcedExit] | None = None,
        *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> list[CurrentHolding]:
        """
        Build the current-holdings list (the planner's ``current_weights``) from the
        currently-held positions only — no merge with signals.

        Untradable holdings (ST / suspended) and holdings a local hard-exit rule
        (stop-loss / trailing-take-profit) fires on are excluded via
        ``_holding_exclusion`` so the optimizer unwinds them. Each surviving holding
        carries its share count, sizing price, and recency (``recent_target_date`` /
        holding days).
        """
        held_ids = sorted(self._held_instrument_ids())
        recent_target_dates = self._recent_target_dates(trading_date, held_ids)
        # Candidate signals are truncated by top_frac/max_positions. Holding ranks
        # come from the separately retained, untruncated prediction universe.
        rank_by_stock = (
            self._prediction_ranks_by_date.get(signal_date, {})
            if signal_date
            else {}
        )
        holdings: list[CurrentHolding] = []
        exit_rank = 0
        for instrument_id in held_ids:
            stock_code = self._stock_code_for_instrument(instrument_id)
            if not stock_code:
                self.log.warning(f"Skipping holding with invalid stock code: {instrument_id}")
                continue
            quantity = int(self._current_quantity(InstrumentId.from_str(instrument_id)))
            if quantity <= 0:
                self.log.warning(f"Skipping holding with zero or negative quantity: {instrument_id}")
                continue
            exit_rank += 1
            # Suspended holdings stay in current_weights so the risk manager can
            # preserve them. They cannot be bought or sold, whether suspension is
            # reported by live market status or the daily suspension calendar.
            inputs = None if planning_context is None else planning_context.instruments.get(instrument_id)
            is_suspended = (
                (self._is_suspended_status(instrument_id) if planning_context is None else
                 inputs is not None and inputs.market_status == MarketStatusAction.SUSPEND)
                or stock_code in self._suspended_by_date.get(trading_date, set())
            )
            if is_suspended:
                recent_target_date = recent_target_dates.get(instrument_id)
                last_close = (self._last_close.get(instrument_id) if planning_context is None
                              else None if inputs is None else inputs.previous_close)
                if last_close is None or last_close <= 0:
                    self.log.warning(
                        f"Skipping suspended holding with no last_close price: "
                        f"{instrument_id} stock_code={stock_code}",
                        color=LogColor.YELLOW,
                    )
                    continue
                price = float(last_close)
                self.log.warning(
                    f"Suspended holding frozen: instrument_id={instrument_id} "
                    f"stock_code={stock_code} price=last_close({price}) recent_holding_days=0 "
                    f"quantity={quantity} can_buy=False can_sell=False",
                    color=LogColor.YELLOW,
                )
                open_prices.setdefault(instrument_id, price)
                holdings.append(
                    CurrentHolding(
                        instrument_id=instrument_id,
                        stock_code=stock_code,
                        quantity=quantity,
                        price=price,
                        recent_target_date=recent_target_date,
                        recent_holding_days=0,
                        can_buy=False,
                        can_sell=False,
                        rank=rank_by_stock.get(stock_code),
                    ),
                )
                continue
            exclusion = self._holding_exclusion(
                trading_date,
                signal_date,
                instrument_id,
                exit_rank,
                planning_context=planning_context,
            )
            if exclusion is not None:
                remainder = quantity - self.planning_sellable_quantity(instrument_id, trading_date)
                # Stops override today's buy-direction lock, but never a limit
                # or suspension restriction.
                price = None if inputs is None else inputs.price
                limit = price_limit_state(price, *self._price_limits(instrument_id))
                if limit is not None:
                    remainder = quantity
                if forced_exits is not None:
                    forced_exits[instrument_id] = ForcedExit(exclusion, remainder)
                self.log.warning(f"Excluding holding from current_holdings: {instrument_id} reason={exclusion}")
                if remainder <= 0:
                    continue
                quantity = remainder
            price, _ = self._open_price_with_source(instrument_id, planning_context=planning_context)
            if price is None:
                self._log_missing_holding_open_price(
                    trading_date=trading_date,
                    instrument_id=instrument_id,
                    stock_code=stock_code,
                    quantity=quantity,
                )
                continue
            open_prices.setdefault(instrument_id, price)
            recent_target_date = recent_target_dates.get(instrument_id)
            recent_holding_days = self._recent_holding_days(trading_date, recent_target_date)
            can_buy, can_sell = self._planning_permissions(instrument_id, trading_date,
                                                          planning_context=planning_context)
            if exclusion is not None:
                can_buy = can_sell = False
            holdings.append(
                CurrentHolding(
                    instrument_id=instrument_id,
                    stock_code=stock_code,
                    quantity=quantity,
                    price=price,
                    recent_target_date=recent_target_date,
                    recent_holding_days=recent_holding_days,
                    rank=rank_by_stock.get(stock_code),
                    can_buy=can_buy,
                    can_sell=can_sell,
                ),
            )
        self.log.info(
            f"Built current_holdings list with {len(holdings)} items., "
            f"original held={len(held_ids)}",
            color=LogColor.BLUE,
        )
        return holdings

    def _planning_permissions(self, instrument_id: str, trading_date: date, *,
                              planning_context: ModelTargetPlanningContext | None = None) -> tuple[bool, bool]:
        buy_qty, sell_qty = self.planning_today_fills(instrument_id, trading_date)
        can_buy, can_sell = sell_qty == 0, buy_qty == 0
        if planning_context is not None:
            inputs = planning_context.instruments.get(instrument_id)
            price = None if inputs is None else inputs.price
            suspended = inputs is not None and inputs.market_status == MarketStatusAction.SUSPEND
        else:
            tick = self._market_status.get(instrument_id)
            price = self._today_open_price(instrument_id) if tick is None else tick.last_price
            suspended = tick is not None and tick.market_status == MarketStatusAction.SUSPEND
        if suspended or price_limit_state(price, *self._price_limits(instrument_id)) is not None:
            return False, False
        cost = self._position_costs.get(instrument_id)
        if cost is not None and cost.unavailable is None and cost.average is not None and price is not None:
            if price > float(cost.average) * (1 + float(self.config.trailing_take_profit_start)):
                can_buy = False
        return can_buy, can_sell

    def _recent_target_dates(
        self,
        trading_date: date,
        held_ids: list[str],
    ) -> dict[str, date]:
        """
        Resolve each held instrument's most-recent positive-target date (internal name
        ``recent_target_date``), keyed by instrument id.

        Query the configured target-portfolio store (the last ``target_qty > 0`` date
        within the trailing window, excluding today) via the injected loader. Without
        a loader, fall back to the position's entry date from ``_active_positions``.
        """
        result: dict[str, date] = {}
        loader = self._recent_target_loader
        if loader is not None:
            cutoff = self._recent_target_cutoff_date(trading_date)
            stock_codes = [
                self._stock_code_for_instrument(instrument_id)
                for instrument_id in held_ids
            ]
            stock_codes = [code for code in stock_codes if code]
            try:
                raw = loader(trading_date, cutoff, stock_codes)
            except Exception as exc:
                if self.log is not None:
                    self.log.warning(f"recent target loader failed: {exc}", color=LogColor.YELLOW)
                raw = {}
            by_stock = {normalize_stock_code(code): value for code, value in (raw or {}).items()}
            for instrument_id in held_ids:
                stock_code = self._stock_code_for_instrument(instrument_id)
                value = by_stock.get(stock_code)
                if value is not None:
                    result[instrument_id] = pd.Timestamp(value).date()
            return result
        # Backtest fallback: the position's entry date.
        for instrument_id in held_ids:
            state = self._active_positions.get(instrument_id)
            if not isinstance(state, dict):
                continue
            entry_date = state.get("entry_date")
            if entry_date is not None:
                result[instrument_id] = pd.Timestamp(entry_date).date()
        return result

    def _recent_target_cutoff_date(self, trading_date: date, window: int = 90) -> date:
        """The 90th-prior trading day (inclusive lower bound of the recency window)."""
        prior_dates = [value for value in self._trading_dates if value < trading_date]
        if not prior_dates:
            return trading_date
        prior_dates.sort()
        if len(prior_dates) <= window:
            return prior_dates[0]
        return prior_dates[-window]

    def _recent_holding_days(self, trading_date: date, recent_target_date: date | None) -> int:
        """
        Count the number of trading days elapsed since ``recent_target_date``, with a
        floor of 1: today == recent_target_date → 1; 1 trading day back → 1; 3 trading
        days back → 3 (i.e. the trading-day index distance, min 1). Returns 0 when the
        recent target date is unknown.
        """
        if recent_target_date is None:
            return 0
        trading_dates = sorted(self._trading_dates)
        try:
            today_index = trading_dates.index(trading_date)
        except ValueError:
            # Today may not be in the loaded calendar (e.g. edge dates): fall back to a
            # calendar-day span so we never report a negative / zero span.
            return max(1, (trading_date - recent_target_date).days)
        recent_index = None
        for index, value in enumerate(trading_dates):
            if value >= recent_target_date:
                recent_index = index
                break
        if recent_index is None:
            return 1
        return max(1, today_index - recent_index)

    def _open_price_with_source(
        self, instrument_id_text: str, *, planning_context: ModelTargetPlanningContext | None = None,
    ) -> tuple[float | None, str | None]:
        if planning_context is not None:
            inputs = planning_context.instruments.get(instrument_id_text)
            if inputs is not None and inputs.price is not None:
                return inputs.price, inputs.price_source
            close = None if inputs is None else inputs.previous_close
        else:
            price = self._today_open_price(instrument_id_text)
            if price is not None:
                return price, "open"
            close = self._last_close.get(instrument_id_text)
        return (float(close), "prev_close") if close is not None and close > 0 else (None, None)

    def _plan_version(self, plan: ModelTargetPlan) -> str:
        signal_text = "none" if plan.signal_date is None else plan.signal_date.isoformat()
        quantities = self._target_quantities_from_plan(plan)
        total = sum(int(qty) for qty in quantities.values())
        version = f"model-{plan.trading_date.isoformat()}-{signal_text}-{len(quantities)}-{total}"
        return f"{version}-{plan.request_id}" if plan.request_id else version

    @staticmethod
    def _target_quantities_from_plan(plan: ModelTargetPlan) -> dict[str, int]:
        return {
            target.instrument_id: int(target.quantity)
            for target in plan.targets
            if target.quantity is not None
        }

    def _entry_skip_reason(
        self, stock_code: str, trading_date: date, *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> str | None:
        name_reason = self._name_skip_reason(stock_code)
        if name_reason:
            return name_reason
        instrument = self._instrument_by_stock.get(stock_code)
        inputs = (None if planning_context is None or instrument is None
                  else planning_context.instruments.get(str(instrument)))
        if instrument is not None and (
                self._is_suspended_status(str(instrument)) if planning_context is None else
                inputs is not None and inputs.market_status == MarketStatusAction.SUSPEND):
            return "suspended"
        if stock_code in self._suspended_by_date.get(trading_date, set()):
            return "suspended"
        if stock_code in self._st_by_date.get(trading_date, set()):
            return "st"
        if self.config.min_listed_days > 0:
            listed_date = self._listed_dates.get(stock_code)
            if listed_date is not None:
                listed_days = (pd.Timestamp(trading_date) - pd.Timestamp(listed_date)).days
                if listed_days < int(self.config.min_listed_days):
                    return "new_stock"
        if self._has_excessive_open_gap(stock_code, trading_date, planning_context=planning_context):
            return "open_gap_up"
        if self._has_consecutive_up_limits(stock_code, trading_date):
            return "consecutive_up_limit"
        return None

    def _has_excessive_open_gap(
        self, stock_code: str, trading_date: date, *,
        planning_context: ModelTargetPlanningContext | None = None,
    ) -> bool:
        threshold = float(self.config.max_open_gap_up)
        if threshold <= 0:
            return False
        instrument_id = self._instrument_by_stock.get(stock_code)
        if instrument_id is None:
            return False
        instrument_id_text = str(instrument_id)
        inputs = None if planning_context is None else planning_context.instruments.get(instrument_id_text)
        if planning_context is None:
            today_open = self._today_open_price(instrument_id_text)
        elif inputs is None:
            today_open = None
        else:
            today_open = inputs.price if planning_context.stage == "opening_auction" else inputs.open_price
        if today_open is None:
            return False
        last_close = (self._last_close.get(instrument_id_text) if planning_context is None
                      else None if inputs is None else inputs.previous_close)
        if last_close is None or last_close <= 0:
            warning_key = (trading_date, stock_code)
            if warning_key not in self._open_gap_warnings:
                self._open_gap_warnings.add(warning_key)
                self.log.warning(
                    "open-gap filter admitted candidate because previous close is missing: "
                    f"date={trading_date} stock_code={stock_code} open={today_open}",
                    color=LogColor.YELLOW,
                )
            return False
        threshold_price = float(last_close) * (1.0 + threshold)
        return today_open >= threshold_price - self._PRICE_COMPARISON_TOLERANCE

    def _has_consecutive_up_limits(self, stock_code: str, trading_date: date) -> bool:
        consecutive_days = int(self.config.consecutive_up_limit_days)
        if consecutive_days <= 0:
            return False

        history_days = consecutive_days
        prior_trading_dates = sorted(
            value for value in set(self._trading_dates) if value < trading_date
        )
        required_dates = prior_trading_dates[-history_days:]
        if len(required_dates) != history_days:
            self._warn_incomplete_limit_history(
                stock_code,
                trading_date,
                f"need {history_days} prior trading dates, found {len(required_dates)}",
            )
            return False

        incomplete: list[str] = []
        rows: list[DailyStockData] = []
        for required_date in required_dates:
            row = self._daily_stock_data.get((stock_code, required_date))
            if row is None:
                incomplete.append(f"{required_date}:missing_row")
                continue
            missing_fields = []
            if row.close is None or row.close <= 0:
                missing_fields.append("close")
            if row.up_limit is None or row.up_limit <= 0:
                missing_fields.append("up_limit")
            if missing_fields:
                incomplete.append(f"{required_date}:missing_{'+'.join(missing_fields)}")
                continue
            rows.append(row)
        if incomplete:
            self._warn_incomplete_limit_history(
                stock_code,
                trading_date,
                ",".join(incomplete),
            )
            return False

        return all(
            row.close >= row.up_limit - self._PRICE_COMPARISON_TOLERANCE
            for row in rows
            if row.close is not None and row.up_limit is not None
        )

    def _warn_incomplete_limit_history(
        self,
        stock_code: str,
        trading_date: date,
        detail: str,
    ) -> None:
        warning_key = (trading_date, stock_code, detail)
        if warning_key in self._limit_history_warnings:
            return
        self._limit_history_warnings.add(warning_key)
        self.log.warning(
            "consecutive up-limit filter admitted candidate because reference data "
            f"is incomplete: date={trading_date} stock_code={stock_code} detail={detail}",
            color=LogColor.YELLOW,
        )

    def _name_skip_reason(self, stock_code: str) -> str | None:
        instrument_id = self._instrument_by_stock.get(stock_code)
        if instrument_id is None:
            return None
        name = self._instrument_name(str(instrument_id)).strip()
        if not name:
            return None
        for prefix in sorted(self.config.excluded_name_prefixes, key=len, reverse=True):
            if prefix and name.startswith(prefix):
                if prefix.endswith("ST"):
                    return "st_name"
                return "delisting"
        return None

    def _instrument_name(self, instrument_id_text: str) -> str:
        try:
            instrument = self.cache.instrument(InstrumentId.from_str(instrument_id_text))
        except Exception:
            return ""
        if instrument is None:
            return ""
        info = getattr(instrument, "info", None)
        if not isinstance(info, dict):
            return ""
        return str(info.get("name", "") or "")

    def _record_signal(
        self,
        signal_date: date,
        instrument_id: str,
        stock_code: str,
        signal_name: str,
        score: Any,
        rank: Any,
        side: str,
        selected: bool = True,
        extra: dict[str, Any] | None = None,
    ) -> None:
        self.signal_events.append(
            ModelPredictionSignalEvent(
                signal_date=pd.Timestamp(signal_date).date(),
                instrument_id=instrument_id,
                stock_code=stock_code,
                signal_name=signal_name,
                score=None if score is None else float(score),
                rank=None if rank is None else int(rank),
                side=side,
                selected=selected,
                extra=extra or {},
            ),
        )
        self.log.info(
            f"recorded signal event: date={signal_date} instrument_id={instrument_id} "
            f"stock_code={stock_code} signal_name={signal_name} score={score} "
            f"rank={rank} side={side} selected={selected} extra={extra}",
            color=LogColor.BLUE,
        )


def latest_signal_index(
    signals_by_date: dict[date, list[dict[str, Any]]],
) -> dict[str, list[tuple[date, dict[str, Any]]]]:
    result: dict[str, list[tuple[date, dict[str, Any]]]] = {}
    for signal_date, signals in signals_by_date.items():
        for signal in signals:
            stock_code = signal["stock_code"]
            result.setdefault(stock_code, []).append((signal_date, signal))
    for rows in result.values():
        rows.sort(key=lambda item: item[0])
    return result


def normalize_prediction_ranks(
    ranks_by_date: dict[str, dict[str, int]],
) -> dict[date, dict[str, int]]:
    result: dict[date, dict[str, int]] = {}
    for date_value, ranks in ranks_by_date.items():
        signal_date = pd.Timestamp(date_value).date()
        normalized_ranks: dict[str, int] = {}
        for stock_code, rank in ranks.items():
            normalized = normalize_stock_code(stock_code)
            if not normalized:
                raise ValueError(f"invalid stock code in prediction ranks: {stock_code!r}")
            rank_value = int(rank)
            if rank_value <= 0:
                raise ValueError(
                    f"prediction rank must be positive: {stock_code}={rank_value}",
                )
            normalized_ranks[normalized] = rank_value
        result[signal_date] = normalized_ranks
    return result
