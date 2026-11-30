from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal as D

import pytest
import pandas as pd
from msgspec.structs import replace as replace_config

from backtests.data_providers.historical_ticks import HistoricalTick
from strategies.model_target_planners.base import ModelTargetPlan, TargetContext, TargetInfo
from strategies.order_splitter.notional_order_splitter import LimitOrderQuantityRules
from tests.test_opening_auction import replay_fixture, timestamp
from trading_orchestration.adapters.formal_target_adapter import formal_target_from_plan
from trading_orchestration.components.allocations.normal_sell_admission import NormalSellAdmission
from trading_orchestration.configuration.orchestration_config import OrchestrationConfig
from trading_orchestration.contexts.exposure_context import (
    ExposurePositionContext, FormalTarget, HoldingSnapshot, PendingExposureOrder,
)


A, B, C = (f"00000{index}.SZ.QMT" for index in (1, 2, 3))
RULES = LimitOrderQuantityRules(D(100), D(1_000_000), D(100), True)


def test_pending_sales_consume_room_but_only_actual_buys_restore_it():
    target = FormalTarget("current", "2026-07-09", {C: D(9500)}, {C: D(".95")}, D(0), D(100_000))
    admission = NormalSellAdmission(D(".10"))
    snapshot = ExposurePositionContext(1, target.trading_date, 0, D(100_000),
                                       {A: HoldingSnapshot(D(9500), D(10))}, target)

    def quantity(context, version="current"):
        return admission.quantity(context, version, A, D(2000), RULES)[0]

    assert quantity(snapshot) == 1000
    pending_buy = PendingExposureOrder(C, "buy", D(9500))
    pending_sell = PendingExposureOrder(A, "sell", D(600))
    working = replace(snapshot, pending=(pending_buy, pending_sell), pending_orders=2)
    assert quantity(working) == 400
    # A 200-share fill reduces both holdings and leaves. Awaiting cancellation
    # still reserves the remaining 400 shares.
    positions = {A: HoldingSnapshot(D(9300), D(10))}
    partially_filled = replace(working, positions=positions,
                               pending=(pending_buy, replace(pending_sell, quantity=D(400))))
    assert quantity(partially_filled) == 400
    assert quantity(replace(partially_filled, pending=(pending_buy,), pending_orders=1)) == 800
    assert quantity(replace(partially_filled, positions={**positions, C: HoldingSnapshot(D(800), D(10))})) == 1200
    assert quantity(working, version="different") == 0
    assert quantity(replace(working, quality_error=f"missing_fresh_price:{B}")) == 0
    reduced = replace(target, weights={C: D(".70")})
    assert quantity(replace(working, target=reduced)) == 2000


@pytest.mark.parametrize("value", ["true", '"NaN"', "-0.01", "1", "null", '"invalid"'])
def test_invalid_normal_sell_tolerance(tmp_path, value):
    config = tmp_path / "orchestration.yaml"
    config.write_text(f"schema_version: 2\ntasks:\n  normal_execution:\n    sell_exposure_tolerance: {value}\n")
    with pytest.raises(ValueError, match=r"normal_execution\.sell_exposure_tolerance"):
        OrchestrationConfig.load(str(config))


def test_confirmed_suspension_uses_previous_close_with_real_strategy():
    engine, strategy, _, _ = replay_fixture()
    now = timestamp("2026-07-08 14:30:00")
    try:
        strategy.clock.set_time(now)
        strategy.apply_full_tick_snapshot({
            A: {"open_int": 1, "last_close": 9.8, "last_price": 9.9, "ts_event": now - 60_000_000_000},
            B: {"open_int": 13, "last_close": 19.8, "last_price": 19.9, "ts_event": now - 60_000_000_000},
        }, "test")
        provider = strategy.orchestration.snapshot_provider
        assert provider._normal_sell_mark(A, strategy._clock_date(), now, {}) == D("9.8")
        assert provider._normal_sell_mark(B, strategy._clock_date(), now, {}) == 0
    finally:
        engine.dispose()


def test_formal_equity_values_priced_positive_residual_from_local_exit():
    plan = ModelTargetPlan(
        date(2026, 7, 9), date(2026, 7, 8),
        [TargetInfo("000001.SZ", None, 100, TargetContext(price=10), None, A, False)],
        "local_exit", total_asset=11_000, investable_asset=10_000,
    )
    formal = formal_target_from_plan(plan, "current", value_unweighted_targets=True)
    assert formal.buffer_amount == 1000
    assert formal.ratio == D(".10")


def test_tick_replay_reserves_submitted_sell_slices_until_new_stock_fills():
    def rotation_quotes(rows):
        for clock in ("09:30:03", "09:30:04"):
            ts = timestamp(f"2026-07-08 {clock}")
            for code, price in [("000001.SZ", 10), ("000002.SZ", 20)]:
                rows.append(HistoricalTick(code, "quote", ts, ts, price, price, 5000, 5000, price, price))
        for clock, new_stock_ask, new_stock_size in [("09:30:00", 10.02, 5000),
                                                     ("09:30:02", 10.02, 5000),
                                                     ("09:30:03", 10, 500),
                                                     ("09:30:05", 10.02, 5000)]:
            ts = timestamp(f"2026-07-09 {clock}")
            for code, price in [("000001.SZ", 10), ("000002.SZ", 20), ("000003.SZ", 10)]:
                ask = new_stock_ask if code == "000003.SZ" else price + .01
                ask_size = new_stock_size if code == "000003.SZ" else 5000
                rows.append(HistoricalTick(code, "quote", ts, ts, price, ask, 5000, ask_size, price, price))
        return rows

    engine, strategy, planner, _ = replay_fixture(
        continuous=True, second_day_rotate=True, auction_enabled=False, starting_cash=24_000,
        transform_rows=rotation_quotes,
        transform_config=lambda cfg: replace_config(
            cfg, order_slice_notional=D(2100), target_cash_buffer_percent=0,
            execution_windows="09:30-09:31", exchange_execution_windows="09:30-09:31",
        ),
    )
    original_plan = planner.plan

    def weighted_plan(request):
        plan = original_plan(request)
        if request.trading_date == date(2026, 7, 9):
            return replace(plan, targets=[replace(plan.targets[0], weight=.80, quantity=2000)])
        return replace(plan, targets=[replace(row, weight=.475) for row in plan.targets])

    planner.plan = weighted_plan
    try:
        engine.run(end=timestamp("2026-07-08 09:30:05"), streaming=True)
        next_session = pd.Timestamp("2026-07-09 09:29:59", tz="Asia/Shanghai")
        bridge = strategy.orchestration
        # Re-arm the poll across the data gap instead of processing idle overnight polls.
        strategy.clock.cancel_timer(bridge.TIMER)
        strategy.clock.set_timer(bridge.TIMER, timedelta(seconds=bridge.config.poll_interval_secs),
                                 start_time=next_session.to_pydatetime(),
                                 callback=lambda _: bridge._on_timer(), fire_immediately=False)
        engine.run(start=next_session.value, end=timestamp("2026-07-09 09:30:05"))
        sells = [order for order in engine.cache.orders() if order.side.name == "SELL"]
        fill_time = timestamp("2026-07-09 09:30:03")
        before_fill = [order for order in sells if order.ts_init < fill_time]
        after_fill = [order for order in sells if order.ts_init >= fill_time]
        assert len(before_fill) >= 2
        assert sum(order.quantity.as_decimal() * order.price.as_decimal()
                   for order in before_fill) <= D(3100)
        assert after_fill
        fills = engine.trader.generate_fills_report()
        buys = fills[(fills["instrument_id"].astype(str) == C) & (fills["order_side"] == "BUY")]
        assert list(buys["ts_event"].astype("int64").unique()) == [fill_time]
        events = [event for event in strategy.order_events if event.side == "sell"]
        assert any(event.reason == "sell_exposure_limit" for event in events)
        admitted = [event.extra["intent_context"]["sell_exposure"] for event in events if event.status == "submitted"]
        assert any(event["pending_sell_value"] > 0 for event in admitted)
    finally:
        engine.dispose()
