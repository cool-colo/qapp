from __future__ import annotations

import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock

from nautilus_trader.model.enums import MarketStatusAction
from nautilus_trader.model.identifiers import InstrumentId

from market_data import DailyStockData
from market_data import index_daily_stock_data
from strategies.model_prediction_targets import TargetModelPredictionsStrategy
from strategies.model_target_planners import CurrentHolding
from strategies.model_target_planners.base import ForcedExit
from strategies.model_target_planners import ModelTargetCandidate
from strategies.model_target_planners import ModelTargetPlan
from strategies.model_target_planners import ModelTargetPlanningRequest
from strategies.model_target_planners import ModelTargetPlanningContext
from strategies.model_target_planners import TargetContext
from strategies.model_target_planners import TargetInfo
from strategies.target_quantities import TickSnapshot


class HoldingExclusionTest(unittest.TestCase):
    """
    The stop-loss / trailing-take-profit business logic is unchanged; it now runs as an
    *exclusion* filter (``_holding_exclusion``) that keeps a held position out of the
    risk-manager ``current_holdings`` so the optimizer unwinds it, rather than mutating
    ``_active_positions`` in place.
    """

    def _make_stub(
        self,
        *,
        active_positions: dict[str, dict],
        today_open: dict[str, float],
        last_close: dict[str, float],
        st_by_date: dict[date, set[str]] | None = None,
        suspended_by_date: dict[date, set[str]] | None = None,
    ):
        class HoldingStub:
            _holding_exclusion = TargetModelPredictionsStrategy._holding_exclusion
            _untradable_reason = TargetModelPredictionsStrategy._untradable_reason
            _exit_price_with_source = TargetModelPredictionsStrategy._exit_price_with_source
            _stock_code_for_instrument = TargetModelPredictionsStrategy._stock_code_for_instrument
            _today_open_price = TargetModelPredictionsStrategy._today_open_price
            _log_missing_exit_open_price = TargetModelPredictionsStrategy._log_missing_exit_open_price
            _update_trailing_state = TargetModelPredictionsStrategy._update_trailing_state
            _record_signal = TargetModelPredictionsStrategy._record_signal
            _prev_trading_close = TargetModelPredictionsStrategy._prev_trading_close
            _adjusted_close = TargetModelPredictionsStrategy._adjusted_close
            _adjusted_entry_cost = TargetModelPredictionsStrategy._adjusted_entry_cost
            _adj_factor = TargetModelPredictionsStrategy._adj_factor
            _stop_cost_ratio = TargetModelPredictionsStrategy._stop_cost_ratio
            _log_stop_loss_shadow = TargetModelPredictionsStrategy._log_stop_loss_shadow

        strategy = HoldingStub()
        strategy.config = SimpleNamespace(
            stop_loss=0.05,
            trailing_take_profit=0.0,
            trailing_take_profit_start=0.0,
        )
        strategy.log = MagicMock()
        strategy._active_positions = active_positions
        strategy._today_open = today_open
        strategy._last_close = last_close
        strategy._stock_by_instrument = {"000001.SZ.QMT": "000001.SZ"}
        strategy._instrument_by_stock = {"000001.SZ": InstrumentId.from_str("000001.SZ.QMT")}
        strategy._st_by_date = st_by_date or {}
        strategy._suspended_by_date = suspended_by_date or {}
        strategy._trading_dates = [date(2026, 7, 1), date(2026, 7, 7), date(2026, 7, 8)]
        strategy._daily_stock_data = index_daily_stock_data([
            DailyStockData("000001.SZ", day, close=last_close.get("000001.SZ.QMT"), adj_factor=1.0)
            for day in strategy._trading_dates
        ])
        strategy._divid_events_loader = None
        strategy._entry_cost_adjust_warnings = set()
        strategy.signal_events = []
        return strategy

    def test_stop_loss_excludes_and_records_using_open_price(self) -> None:
        instrument_id = "000001.SZ.QMT"
        strategy = self._make_stub(
            active_positions={
                instrument_id: {
                    "entry_date": date(2026, 7, 1),
                    "entry_price": 10.0,
                    "high_price": 10.0,
                    "score": 0.2,
                },
            },
            today_open={instrument_id: 9.4},
            last_close={instrument_id: 10.0},
        )

        reason = strategy._holding_exclusion(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            instrument_id=instrument_id,
            exit_rank=1,
            span_start_date=date(2026, 7, 1),
        )

        self.assertEqual(reason, "stop_triggered")
        self.assertEqual(strategy.signal_events[0].signal_name, "stop_triggered")
        self.assertEqual(strategy.signal_events[0].extra["open_price"], 9.4)
        self.assertEqual(strategy.signal_events[0].extra["price_source"], "open")
        strategy.log.warning.assert_not_called()

    def test_stop_loss_falls_back_to_last_close_with_warning(self) -> None:
        instrument_id = "000001.SZ.QMT"
        strategy = self._make_stub(
            active_positions={
                instrument_id: {
                    "entry_date": date(2026, 7, 1),
                    "entry_price": 10.0,
                    "high_price": 10.0,
                    "score": 0.2,
                },
            },
            today_open={},
            last_close={instrument_id: 9.4},
        )

        reason = strategy._holding_exclusion(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            instrument_id=instrument_id,
            exit_rank=1,
            span_start_date=date(2026, 7, 1),
        )

        self.assertEqual(reason, "stop_triggered")
        self.assertEqual(strategy.signal_events[0].signal_name, "stop_triggered")
        self.assertEqual(strategy.signal_events[0].extra["open_price"], 9.4)
        self.assertEqual(strategy.signal_events[0].extra["price_source"], "prev_close")
        strategy.log.warning.assert_called_once()
        warning = strategy.log.warning.call_args.args[0]
        self.assertIn("missing open price", warning)
        self.assertIn(instrument_id, warning)

    def test_healthy_holding_is_kept(self) -> None:
        instrument_id = "000001.SZ.QMT"
        strategy = self._make_stub(
            active_positions={
                instrument_id: {
                    "entry_date": date(2026, 7, 1),
                    "entry_price": 10.0,
                    "high_price": 10.0,
                    "score": 0.2,
                },
            },
            today_open={instrument_id: 10.2},
            last_close={instrument_id: 10.0},
        )

        reason = strategy._holding_exclusion(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            instrument_id=instrument_id,
            exit_rank=1,
            span_start_date=date(2026, 7, 1),
        )

        self.assertIsNone(reason)
        self.assertEqual(strategy.signal_events, [])

    def test_same_day_entry_does_not_trigger_trailing_against_an_old_peak(self) -> None:
        instrument_id = "000001.SZ.QMT"
        trading_date = date(2026, 7, 8)
        strategy = self._make_stub(
            active_positions={instrument_id: {"entry_price": 13.36, "high_price": 83.100846}},
            today_open={instrument_id: 12.32},
            last_close={instrument_id: 13.27},
        )
        strategy.config.stop_loss = 0.20
        strategy.config.trailing_take_profit = 0.06
        strategy.config.trailing_take_profit_start = 0.15

        reason = strategy._holding_exclusion(
            trading_date, date(2026, 7, 7), instrument_id, 1, span_start_date=trading_date,
        )

        self.assertIsNone(reason)
        self.assertEqual(strategy.signal_events, [])

    def test_suspended_holding_is_excluded(self) -> None:
        instrument_id = "000001.SZ.QMT"
        strategy = self._make_stub(
            active_positions={
                instrument_id: {
                    "entry_date": date(2026, 7, 1),
                    "entry_price": 10.0,
                    "high_price": 10.0,
                    "score": 0.2,
                },
            },
            today_open={instrument_id: 10.2},
            last_close={instrument_id: 10.0},
            suspended_by_date={date(2026, 7, 8): {"000001.SZ"}},
        )

        reason = strategy._holding_exclusion(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            instrument_id=instrument_id,
            exit_rank=1,
            span_start_date=date(2026, 7, 1),
        )

        self.assertEqual(reason, "suspended")
        self.assertEqual(strategy.signal_events[0].signal_name, "suspended")


class BuildCurrentHoldingsTest(unittest.TestCase):
    def _make_stub(self):
        class HoldingStub:
            _build_current_holdings = TargetModelPredictionsStrategy._build_current_holdings
            _recent_target_dates = TargetModelPredictionsStrategy._recent_target_dates
            _recent_target_cutoff_date = TargetModelPredictionsStrategy._recent_target_cutoff_date
            _recent_holding_days = TargetModelPredictionsStrategy._recent_holding_days
            _stock_code_for_instrument = TargetModelPredictionsStrategy._stock_code_for_instrument
            _today_open_price = TargetModelPredictionsStrategy._today_open_price
            _open_price_with_source = TargetModelPredictionsStrategy._open_price_with_source
            _is_suspended_status = TargetModelPredictionsStrategy._is_suspended_status
            _position_span_start_dates = TargetModelPredictionsStrategy._position_span_start_dates
            _raise_high_price_to_span_peak = TargetModelPredictionsStrategy._raise_high_price_to_span_peak
            _highest_close_over_span = TargetModelPredictionsStrategy._highest_close_over_span
            _planning_permissions = TargetModelPredictionsStrategy._planning_permissions

        strategy = HoldingStub()
        strategy.log = MagicMock()
        strategy._stock_by_instrument = {}
        strategy._instrument_by_stock = {}
        strategy._signals_by_date = {}
        strategy._prediction_ranks_by_date = {}
        strategy._recent_target_loader = None
        strategy._position_span_start_loader = None
        strategy.config = SimpleNamespace(trailing_take_profit_start=0.15)
        strategy._market_status = {}
        strategy._last_close = {}
        strategy._suspended_by_date = {}
        strategy._trading_dates = [date(2026, 7, 22), date(2026, 7, 23)]
        strategy._active_positions = {
            "000157.SZ.QMT": {"entry_date": date(2026, 7, 22)},
        }
        strategy._today_open = {"000157.SZ.QMT": 10.1}
        strategy._held_instrument_ids = MagicMock(return_value={"000157.SZ.QMT"})
        strategy._current_quantity = MagicMock(return_value=100)
        strategy._holding_exclusion = MagicMock(return_value=None)
        strategy.planning_today_fills = MagicMock(return_value=(0, 0))
        strategy.planning_sellable_quantity = MagicMock(return_value=100)
        strategy._price_limits = MagicMock(return_value=(None, None))
        strategy._log_missing_new_entry_open_price = MagicMock()
        return strategy

    def test_holding_stock_code_comes_from_nautilus_instrument_symbol(self) -> None:
        strategy = self._make_stub()
        open_prices: dict[str, float] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            open_prices,
        )

        self.assertEqual(len(holdings), 1)
        self.assertEqual(holdings[0].instrument_id, "000157.SZ.QMT")
        self.assertEqual(holdings[0].stock_code, "000157.SZ")
        self.assertEqual(strategy._stock_by_instrument["000157.SZ.QMT"], "000157.SZ")
        self.assertEqual(str(strategy._instrument_by_stock["000157.SZ"]), "000157.SZ.QMT")
        self.assertEqual(open_prices["000157.SZ.QMT"], 10.1)
        strategy.log.warning.assert_not_called()

    def test_holding_rank_comes_from_untruncated_prediction_ranks(self) -> None:
        strategy = self._make_stub()
        signal_date = date(2026, 7, 22)
        strategy._signals_by_date = {
            signal_date: [
                {
                    "date": signal_date,
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.02,
                },
            ],
        }
        strategy._prediction_ranks_by_date = {
            signal_date: {"000001.SZ": 1, "000157.SZ": 427},
        }

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            signal_date,
            {},
        )

        self.assertEqual(holdings[0].rank, 427)

    def test_holding_without_open_price_falls_back_to_last_close(self) -> None:
        strategy = self._make_stub()
        strategy._today_open = {}
        strategy._last_close = {"000157.SZ.QMT": 9.5}
        open_prices: dict[str, float] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            open_prices,
        )

        self.assertEqual(len(holdings), 1)
        self.assertEqual(holdings[0].price, 9.5)
        self.assertEqual(open_prices["000157.SZ.QMT"], 9.5)
        strategy._log_missing_new_entry_open_price.assert_not_called()

    def test_suspended_holding_is_frozen_priced_at_last_close(self) -> None:
        strategy = self._make_stub()
        # No open price today (suspended stock has none); status is SUSPEND and a
        # previous close is available.
        strategy._today_open = {}
        strategy._market_status = {
            "000157.SZ.QMT": TickSnapshot(market_status=MarketStatusAction.SUSPEND),
        }
        strategy._last_close = {"000157.SZ.QMT": 9.5}
        strategy._holding_exclusion = MagicMock()
        open_prices: dict[str, float] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            open_prices,
        )

        self.assertEqual(len(holdings), 1)
        holding = holdings[0]
        self.assertEqual(holding.instrument_id, "000157.SZ.QMT")
        # Priced at last_close, held quantity kept, recency zeroed to freeze it.
        self.assertEqual(holding.price, 9.5)
        self.assertEqual(holding.quantity, 100)
        self.assertEqual(holding.recent_holding_days, 0)
        self.assertFalse(holding.can_buy)
        self.assertFalse(holding.can_sell)
        self.assertEqual(open_prices["000157.SZ.QMT"], 9.5)
        # Frozen: the exit/exclusion logic is bypassed entirely.
        strategy._holding_exclusion.assert_not_called()
        # A warning documents the suspended special-handling.
        strategy.log.warning.assert_called()

    def test_suspended_holding_without_last_close_is_skipped(self) -> None:
        strategy = self._make_stub()
        strategy._today_open = {}
        strategy._market_status = {
            "000157.SZ.QMT": TickSnapshot(market_status=MarketStatusAction.SUSPEND),
        }
        strategy._last_close = {}
        strategy._holding_exclusion = MagicMock()
        open_prices: dict[str, float] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            open_prices,
        )

        self.assertEqual(holdings, [])
        strategy.log.warning.assert_called()

    def test_calendar_suspended_holding_is_frozen_and_non_tradable(self) -> None:
        strategy = self._make_stub()
        strategy._today_open = {}
        strategy._last_close = {"000157.SZ.QMT": 9.5}
        strategy._suspended_by_date = {date(2026, 7, 23): {"000157.SZ"}}
        open_prices: dict[str, float] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            open_prices,
        )

        self.assertEqual(len(holdings), 1)
        self.assertFalse(holdings[0].can_buy)
        self.assertFalse(holdings[0].can_sell)
        strategy._holding_exclusion.assert_not_called()

    def test_triggered_holding_is_removed_and_collected_for_authority_decision(self) -> None:
        strategy = self._make_stub()
        strategy._holding_exclusion = MagicMock(return_value="stop_triggered")
        forced_exits: dict[str, ForcedExit] = {}

        holdings = strategy._build_current_holdings(
            date(2026, 7, 23),
            date(2026, 7, 22),
            {},
            forced_exits=forced_exits,
        )

        self.assertEqual(holdings, [])
        self.assertEqual(forced_exits, {"000157.SZ.QMT": ForcedExit("stop_triggered", 0)})

    def test_recent_target_cutoff_window_defaults_to_90(self) -> None:
        strategy = self._make_stub()
        # 120 prior trading days: the default window (90) selects the 90th-prior day.
        strategy._trading_dates = [date(2020, 1, 1)] + [
            date(2026, 1, 1) + __import__("datetime").timedelta(days=i) for i in range(120)
        ]
        trading_date = date(2027, 1, 1)
        prior = sorted(d for d in strategy._trading_dates if d < trading_date)
        cutoff = strategy._recent_target_cutoff_date(trading_date)
        self.assertEqual(cutoff, prior[-90])


class ComputeDailyTargetPlanTest(unittest.TestCase):
    def _make_stub(self, *, signals: list[dict]):
        class PlanStub:
            prepare_target_planning = TargetModelPredictionsStrategy.prepare_target_planning
            _has_expected_signal_date = TargetModelPredictionsStrategy._has_expected_signal_date
            _resolve_signal_date = TargetModelPredictionsStrategy._resolve_signal_date

        strategy = PlanStub()
        strategy._target_version = ""
        signal_date = date(2026, 7, 7)
        strategy.log = MagicMock()
        strategy._seed_active_positions_from_portfolio = MagicMock()
        strategy._target_planning_request = MagicMock(return_value=("request", {}))
        strategy._signals_by_date = {signal_date: signals}
        strategy._trading_dates = [signal_date, date(2026, 7, 8)]
        strategy._active_positions = {}
        return strategy

    def test_computes_plan_for_resolved_signal_date(self) -> None:
        signal_date = date(2026, 7, 7)
        strategy = self._make_stub(
            signals=[
                {
                    "date": signal_date,
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.03,
                },
            ],
        )

        _, _, degraded = strategy.prepare_target_planning(date(2026, 7, 8), "snapshot")

        strategy._seed_active_positions_from_portfolio.assert_called_once_with(date(2026, 7, 8))
        strategy._target_planning_request.assert_called_once_with(
            date(2026, 7, 8),
            signal_date,
            planning_context="snapshot",
        )

    def test_builds_transient_plan_and_reports_when_previous_signal_data_is_missing(self) -> None:
        strategy = self._make_stub(signals=[])
        strategy._signals_by_date = {date(2026, 7, 6): []}
        strategy._target_alert_reporter = MagicMock(return_value=True)

        _, _, degraded = strategy.prepare_target_planning(date(2026, 7, 8), "snapshot")

        strategy._seed_active_positions_from_portfolio.assert_called_once_with(date(2026, 7, 8))
        strategy._target_planning_request.assert_called_once_with(
            date(2026, 7, 8),
            date(2026, 7, 7),
            planning_context="snapshot",
        )
        self.assertEqual(degraded, "missing_signal_data")
        strategy.log.error.assert_called_once()
        strategy._target_alert_reporter.assert_called_once_with(
            "TARGET-MODEL-SIGNAL-DATA-MISSING",
            "failed",
            {
                "trading_date": date(2026, 7, 8),
                "expected_signal_date": date(2026, 7, 7),
            },
        )

    def test_present_signal_date_with_no_candidates_is_not_degraded(self) -> None:
        strategy = self._make_stub(signals=[])

        _, _, degraded = strategy.prepare_target_planning(date(2026, 7, 8), "snapshot")

        strategy._target_planning_request.assert_called_once_with(
            date(2026, 7, 8),
            date(2026, 7, 7),
            planning_context="snapshot",
        )


class AnnotatePlanTest(unittest.TestCase):
    def test_current_holding_quantity_is_stamped_on_target_context(self) -> None:
        class AnnotateStub:
            _annotate_plan = TargetModelPredictionsStrategy._annotate_plan
            _open_price_with_source = TargetModelPredictionsStrategy._open_price_with_source
            _market_status_for = TargetModelPredictionsStrategy._market_status_for
            _today_open_price = TargetModelPredictionsStrategy._today_open_price

        strategy = AnnotateStub()
        strategy._today_open = {"000001.SZ.QMT": 10.1}
        strategy._last_close = {"000001.SZ.QMT": 10.0}
        strategy._market_status = {}
        plan = ModelTargetPlan(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            targets=[
                TargetInfo(
                    stock_code="000001.SZ",
                    weight=0.2,
                    quantity=2000,
                    target_context=TargetContext(),
                    target_version=None,
                    instrument_id="000001.SZ.QMT",
                    is_locked=True,
                ),
            ],
            reason="risk_manager_optimize",
        )
        request = ModelTargetPlanningRequest(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            active_instrument_ids=["000001.SZ.QMT"],
            candidates=[
                ModelTargetCandidate(
                    "000001.SZ.QMT",
                    "000001.SZ",
                    0.8,
                    open_price=10.1,
                    expected_return=0.03,
                ),
            ],
            current_holdings=[
                CurrentHolding(
                    "000001.SZ.QMT",
                    "000001.SZ",
                    quantity=1200,
                    price=10.1,
                    recent_target_date=date(2026, 7, 1),
                    recent_holding_days=5,
                ),
            ],
            target_cash_buffer_percent=0.05,
            max_position_percent=0.03,
            total_asset=1_000_000,
            investable_asset=950_000,
            open_prices={"000001.SZ.QMT": 10.1},
        )

        annotated = strategy._annotate_plan(plan, request)

        target_context = annotated.targets[0].target_context
        self.assertEqual(target_context.current_qty, 1200)
        self.assertEqual(target_context.price_source, "open")
        self.assertEqual(target_context.recent_target_date, date(2026, 7, 1))


class BuildCandidatesTest(unittest.TestCase):
    def _make_stub(
        self,
        *,
        signals: list[dict],
        today_open: dict[str, float],
        consecutive_up_limit_days: int = 0,
        daily_stock_data: tuple[DailyStockData, ...] = (),
        trading_dates: list[date] | None = None,
        current_up_limit: float | None = None,
        max_open_gap_up: float = 0.0,
        last_close: float | None = 10.0,
    ):
        class CandidateStub:
            _PRICE_COMPARISON_TOLERANCE = (
                TargetModelPredictionsStrategy._PRICE_COMPARISON_TOLERANCE
            )
            _build_candidates = TargetModelPredictionsStrategy._build_candidates
            _planning_permissions = TargetModelPredictionsStrategy._planning_permissions
            planning_today_fills = MagicMock(return_value=(0, 0))
            _entry_skip_reason = TargetModelPredictionsStrategy._entry_skip_reason
            _has_consecutive_up_limits = TargetModelPredictionsStrategy._has_consecutive_up_limits
            _has_excessive_open_gap = TargetModelPredictionsStrategy._has_excessive_open_gap
            _warn_incomplete_limit_history = (
                TargetModelPredictionsStrategy._warn_incomplete_limit_history
            )
            _name_skip_reason = MagicMock(return_value=None)
            _today_open_price = TargetModelPredictionsStrategy._today_open_price
            _open_price_with_source = TargetModelPredictionsStrategy._open_price_with_source
            _log_missing_new_entry_open_price = (
                TargetModelPredictionsStrategy._log_missing_new_entry_open_price
            )
            _record_signal = TargetModelPredictionsStrategy._record_signal
            _is_suspended_status = TargetModelPredictionsStrategy._is_suspended_status

        strategy = CandidateStub()
        strategy._active_positions = {}
        signal_date = date(2026, 7, 7)
        instrument_id = InstrumentId.from_str("000001.SZ.QMT")
        strategy.log = MagicMock()
        strategy._market_status = {}
        strategy._suspended_by_date = {}
        strategy._st_by_date = {}
        strategy._listed_dates = {}
        strategy.config = SimpleNamespace(
            min_listed_days=0,
            consecutive_up_limit_days=consecutive_up_limit_days,
            max_open_gap_up=max_open_gap_up,
        )
        strategy._signals_by_date = {signal_date: signals}
        strategy._instrument_by_stock = {"000001.SZ": instrument_id}
        strategy._stock_by_instrument = {str(instrument_id): "000001.SZ"}
        strategy._today_open = today_open
        strategy._last_close = (
            {str(instrument_id): last_close}
            if last_close is not None
            else {}
        )
        strategy._daily_stock_data = index_daily_stock_data(daily_stock_data)
        strategy._trading_dates = trading_dates or []
        strategy._limit_history_warnings = set()
        strategy._open_gap_warnings = set()
        strategy._price_limits = MagicMock(return_value=(current_up_limit, None))
        strategy.signal_events = []
        return strategy, str(instrument_id), signal_date

    def test_candidate_carries_expected_return(self) -> None:
        strategy, instrument_id, signal_date = self._make_stub(
            signals=[
                {
                    "date": date(2026, 7, 7),
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.042,
                },
            ],
            today_open={"000001.SZ.QMT": 10.1},
        )
        open_prices: dict[str, float] = {}

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, open_prices)

        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].instrument_id, instrument_id)
        self.assertEqual(candidates[0].expected_return, 0.042)
        self.assertEqual(candidates[0].score, 0.9)
        self.assertEqual(open_prices[instrument_id], 10.1)
        self.assertEqual(strategy.signal_events[0].signal_name, "model_prediction_score")

    def test_signal_without_open_price_is_filtered(self) -> None:
        strategy, instrument_id, signal_date = self._make_stub(
            signals=[
                {
                    "date": date(2026, 7, 7),
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.02,
                },
            ],
            today_open={},
        )
        open_prices: dict[str, float] = {}

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, open_prices)

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].signal_name, "entry_filtered")
        self.assertEqual(strategy.signal_events[0].extra["reason"], "missing_open_price")

    def test_consecutive_limit_up_from_prior_closes(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        history = (
            DailyStockData("000001.SZ", date(2026, 7, 6), close=10.0, up_limit=10.0),
            DailyStockData("000001.SZ", date(2026, 7, 7), close=11.0, up_limit=11.0),
        )
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 12.1},
            consecutive_up_limit_days=2,
            daily_stock_data=history,
            trading_dates=[date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)],
            current_up_limit=12.1,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].signal_name, "entry_filtered")
        self.assertEqual(strategy.signal_events[0].extra["reason"], "consecutive_up_limit")

    def test_open_gap_at_threshold_is_filtered(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 10.5},
            max_open_gap_up=0.05,
            last_close=10.0,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].extra["reason"], "open_gap_up")

    def test_open_gap_below_threshold_is_admitted(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 10.49},
            max_open_gap_up=0.05,
            last_close=10.0,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(len(candidates), 1)

    def test_missing_last_close_warns_and_admits_open_gap_candidate(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 11.0},
            max_open_gap_up=0.05,
            last_close=None,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(len(candidates), 1)
        strategy.log.warning.assert_called_once()
        self.assertIn("previous close is missing", strategy.log.warning.call_args.args[0])

    def test_prior_close_below_limit_does_not_complete_streak(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        history = (
            DailyStockData("000001.SZ", date(2026, 7, 6), close=10.0, up_limit=10.0),
            DailyStockData("000001.SZ", date(2026, 7, 7), close=10.5, up_limit=11.0),
        )
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 12.0},
            consecutive_up_limit_days=2,
            daily_stock_data=history,
            trading_dates=[date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)],
            current_up_limit=12.1,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(len(candidates), 1)

    def test_current_historical_limit_supports_backtest_instrument(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 12.1},
            consecutive_up_limit_days=1,
            daily_stock_data=(
                DailyStockData("000001.SZ", date(2026, 7, 7), close=11.0, up_limit=11.0),
            ),
            trading_dates=[date(2026, 7, 7), date(2026, 7, 8)],
            current_up_limit=None,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].extra["reason"], "consecutive_up_limit")

    def test_missing_limit_history_warns_and_admits_candidate(self) -> None:
        signal = {
            "date": date(2026, 7, 7),
            "stock_code": "000001.SZ",
            "score": 0.9,
            "rank": 1,
            "pred_return_live": 0.02,
        }
        strategy, _, signal_date = self._make_stub(
            signals=[signal],
            today_open={"000001.SZ.QMT": 12.1},
            consecutive_up_limit_days=2,
            daily_stock_data=(
                DailyStockData("000001.SZ", date(2026, 7, 7), close=11.0, up_limit=11.0),
            ),
            trading_dates=[
                date(2026, 7, 5),
                date(2026, 7, 6),
                date(2026, 7, 7),
                date(2026, 7, 8),
            ],
            current_up_limit=12.1,
        )

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, {})

        self.assertEqual(len(candidates), 1)
        strategy.log.warning.assert_called_once()
        self.assertIn("2026-07-06:missing_row", strategy.log.warning.call_args.args[0])

    def test_suspended_signal_is_filtered_out_of_candidates(self) -> None:
        strategy, instrument_id, signal_date = self._make_stub(
            signals=[
                {
                    "date": date(2026, 7, 7),
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.02,
                },
            ],
            today_open={"000001.SZ.QMT": 10.1},
        )
        strategy._market_status = {
            instrument_id: TickSnapshot(market_status=MarketStatusAction.SUSPEND),
        }
        open_prices: dict[str, float] = {}

        candidates = strategy._build_candidates(date(2026, 7, 8), signal_date, open_prices)

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].signal_name, "entry_filtered")
        self.assertEqual(strategy.signal_events[0].extra["reason"], "suspended")

    def test_authoritative_local_exit_is_filtered_out_of_candidates(self) -> None:
        strategy, instrument_id, signal_date = self._make_stub(
            signals=[
                {
                    "date": date(2026, 7, 7),
                    "stock_code": "000001.SZ",
                    "score": 0.9,
                    "rank": 1,
                    "pred_return_live": 0.02,
                },
            ],
            today_open={"000001.SZ.QMT": 10.1},
        )
        open_prices: dict[str, float] = {}

        candidates = strategy._build_candidates(
            date(2026, 7, 8),
            signal_date,
            open_prices,
            excluded_instrument_ids={instrument_id},
        )

        self.assertEqual(candidates, [])
        self.assertEqual(strategy.signal_events[0].signal_name, "entry_filtered")
        self.assertEqual(strategy.signal_events[0].extra["reason"], "local_exit")


class TargetPlanAuthorityTest(unittest.TestCase):
    def _make_stub(self, *, authoritative: bool):
        class PlanStub:
            capture_planning_inputs = MagicMock(return_value={})
            finish_target_planning = TargetModelPredictionsStrategy.finish_target_planning
            _validate_planning_permissions = staticmethod(TargetModelPredictionsStrategy._validate_planning_permissions)

        request = ModelTargetPlanningRequest(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            active_instrument_ids=[],
            candidates=[],
            current_holdings=[],
            target_cash_buffer_percent=0.05,
            max_position_percent=0.03,
        )
        plan = ModelTargetPlan(
            trading_date=request.trading_date,
            signal_date=request.signal_date,
            targets=[],
            reason="risk_manager_optimize",
        )
        strategy = PlanStub()
        strategy._target_version = ""
        strategy.config = SimpleNamespace(local_exit_authoritative=authoritative)
        strategy.planning_context_builder = SimpleNamespace(build=MagicMock(return_value=ModelTargetPlanningContext(
            request.trading_date, "continuous", {},
        )))
        strategy._target_planning_request = MagicMock(
            return_value=(request, {"000001.SZ.QMT": ForcedExit("stop_triggered", 0)}),
        )
        strategy._target_planner = SimpleNamespace(plan=MagicMock(return_value=plan))
        strategy._annotate_plan = MagicMock(return_value=plan)
        strategy._apply_forced_exit_overrides = MagicMock(return_value=plan)
        strategy._local_safety_plan = MagicMock(return_value=plan)
        strategy._report_risk_manager_failure = MagicMock()
        return strategy

    def test_enabled_authority_applies_explicit_overrides(self) -> None:
        strategy = self._make_stub(authoritative=True)

        request, exits = strategy._target_planning_request()
        strategy.finish_target_planning(request, exits, strategy.planning_context_builder.build(),
                                       strategy._target_planner.plan.return_value)

        strategy._apply_forced_exit_overrides.assert_called_once()

    def test_authoritative_override_replaces_optimizer_quantity_with_zero(self) -> None:
        class OverrideStub:
            _apply_forced_exit_overrides = (
                TargetModelPredictionsStrategy._apply_forced_exit_overrides
            )

        strategy = OverrideStub()
        strategy._local_target_info = MagicMock(
            return_value=TargetInfo(
                stock_code="000001.SZ",
                weight=None,
                quantity=0,
                target_context=TargetContext(current_qty=100),
                target_version=None,
                instrument_id="000001.SZ.QMT",
                is_locked=False,
            ),
        )
        optimizer_plan = ModelTargetPlan(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            targets=[
                TargetInfo(
                    stock_code="000001.SZ",
                    weight=None,
                    quantity=100,
                    target_context=TargetContext(),
                    target_version=None,
                    instrument_id="000001.SZ.QMT",
                    is_locked=False,
                ),
            ],
            reason="risk_manager_optimize",
        )

        plan = strategy._apply_forced_exit_overrides(
            optimizer_plan,
            {"000001.SZ.QMT": ForcedExit("stop_triggered", 0)},
        )

        self.assertEqual(plan.targets[0].quantity, 0)

    def test_disabled_authority_keeps_optimizer_plan_unchanged(self) -> None:
        strategy = self._make_stub(authoritative=False)

        request, exits = strategy._target_planning_request()
        strategy.finish_target_planning(request, exits, strategy.planning_context_builder.build(),
                                       strategy._target_planner.plan.return_value)

        strategy._apply_forced_exit_overrides.assert_not_called()

    def test_risk_manager_failure_uses_transient_safety_plan(self) -> None:
        strategy = self._make_stub(authoritative=False)
        error = RuntimeError("unavailable")
        request, exits = strategy._target_planning_request()
        strategy.finish_target_planning(request, exits, strategy.planning_context_builder.build(), None, error=error)

        strategy._report_risk_manager_failure.assert_called_once_with(
            date(2026, 7, 8),
            date(2026, 7, 7),
            error,
        )
        strategy._local_safety_plan.assert_called_once()

    def test_local_safety_plan_preserves_holdings_and_zeros_only_forced_exits(self) -> None:
        class SafetyStub:
            _local_safety_plan = TargetModelPredictionsStrategy._local_safety_plan

        strategy = SafetyStub()
        strategy._held_quantities = MagicMock(
            return_value={"000001.SZ.QMT": 100, "000002.SZ.QMT": 200},
        )
        strategy._local_target_info = MagicMock(
            side_effect=lambda instrument_id, quantity, *, planning_context=None: TargetInfo(
                stock_code=instrument_id.split(".")[0],
                weight=None,
                quantity=quantity,
                target_context=TargetContext(current_qty=100),
                target_version=None,
                instrument_id=instrument_id,
                is_locked=False,
            ),
        )
        request = ModelTargetPlanningRequest(
            trading_date=date(2026, 7, 8),
            signal_date=date(2026, 7, 7),
            active_instrument_ids=[],
            candidates=[],
            current_holdings=[],
            target_cash_buffer_percent=0.05,
            max_position_percent=0.03,
            total_asset=1_000_000,
            investable_asset=950_000,
        )

        plan = strategy._local_safety_plan(
            request,
            {"000001.SZ.QMT": ForcedExit("stop_triggered", 0)},
            "missing_signal_data",
        )

        quantities = {target.instrument_id: target.quantity for target in plan.targets}
        self.assertEqual(quantities, {"000001.SZ.QMT": 0, "000002.SZ.QMT": 200})
        self.assertFalse(plan.persistable)
        self.assertEqual(plan.degraded_reason, "missing_signal_data")


if __name__ == "__main__":
    unittest.main()
