from datetime import date
from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from msgspec.structs import replace

from backtests.result_writers.live_writer import LiveSnapshotWriter
from market_data import DailyStockData
from strategies.position_cost import CostFill
from strategies.position_cost import PositionCheckpoint
from strategies.position_cost import SnapshotQuantityMismatch
from strategies.position_cost import adjust_position_cost
from strategies.position_cost import prepare_position_cost
from tests.orchestration_helpers import evaluate_plan
from tests.test_opening_auction import replay_fixture, timestamp


START = date(2026, 12, 2)
BEFORE_EX = date(2026, 12, 7)
EX_DATE = date(2026, 12, 8)
STOCK = "001219.SZ"


def fill(day, number, side, quantity, price):
    return CostFill(day, str(number), number, side, Decimal(quantity), Decimal(price))


def test_weighted_cost_survives_reduction_and_resets_after_flat():
    buys_and_sales = [
        fill(START, 1, "buy", 100, "10"),
        fill(START, 2, "buy", 300, "14"),
        fill(BEFORE_EX, 3, "sell", 300, "18"),
        fill(BEFORE_EX, 4, "buy", 100, "15"),
    ]
    anchor = [PositionCheckpoint(START, False, 0)]
    cost, _ = prepare_position_cost(buys_and_sales[:3], anchor, 100, BEFORE_EX, initially_flat=False)
    assert cost.average == Decimal(13)
    cost, _ = prepare_position_cost(buys_and_sales, anchor, 200, BEFORE_EX, initially_flat=False)
    assert cost.average == Decimal(14)
    restored, _ = prepare_position_cost(list(reversed(buys_and_sales)), anchor, 200, BEFORE_EX, initially_flat=False)
    assert restored == cost

    flat = date(2026, 12, 9)
    reopen = date(2026, 12, 10)
    buys_and_sales += [fill(flat, 5, "sell", 200, "9"), fill(reopen, 6, "buy", 50, "8")]
    checkpoints = anchor + [PositionCheckpoint(flat, True, 0)]
    cost, weighted_buys = prepare_position_cost(buys_and_sales, checkpoints, 50, reopen, initially_flat=False)
    assert (cost.entry_date, cost.average, weighted_buys) == (
        reopen, Decimal(8), [(buys_and_sales[-1], Decimal(0))],
    )


def test_replay_records_snapshot_mismatches_and_continues_with_later_fills():
    fills = [fill(START, 1, "buy", 100, "10"), fill(BEFORE_EX, 2, "buy", 100, "14")]
    points = [
        PositionCheckpoint(START, False, 0),
        PositionCheckpoint(START, True, 120),
        PositionCheckpoint(BEFORE_EX, True, 220),
        PositionCheckpoint(EX_DATE, False, 200),
    ]
    cost, span = prepare_position_cost(fills, points, 200, EX_DATE, initially_flat=False)
    assert cost.unavailable is None
    assert cost.average == Decimal(2600) / 220
    assert span == [(fills[0], Decimal(0)), (fills[1], Decimal(120))]
    assert cost.position_quantity_mismatch is False
    assert cost.snapshot_quantity_mismatches == [
        SnapshotQuantityMismatch(START, True, 120, Decimal(100)),
        SnapshotQuantityMismatch(BEFORE_EX, True, 220, Decimal(200)),
    ]


def test_replay_requires_flat_anchor_and_unambiguous_buy_sell_order():
    buys = [fill(START, 1, "buy", 100, "10")]
    cost, _ = prepare_position_cost(buys, [], 100, START, initially_flat=False)
    assert cost.unavailable == "flat_position_unconfirmed"
    buys.append(fill(START, 1, "sell", 100, "10"))
    cost, _ = prepare_position_cost(buys, [PositionCheckpoint(START, False, 0)], 100, START, initially_flat=False)
    assert cost.unavailable == "ambiguous_fill_order"


def test_historical_adjustment_ignores_factor_jumps_and_weights_new_fills_on_ex_date():
    fills = [fill(START, 1, "buy", 100, "16.35"), fill(EX_DATE, 2, "buy", 100, "15.03")]
    data = {
        (STOCK, START): DailyStockData(STOCK, START, close=15.14, adj_factor=2.4026),
        (STOCK, BEFORE_EX): DailyStockData(STOCK, BEFORE_EX, close=15.14, pre_close=15.14, adj_factor=2.4952),
        (STOCK, EX_DATE): DailyStockData(STOCK, EX_DATE, pre_close=15.03, adj_factor=2.4202),
    }
    cost, span = prepare_position_cost(fills, [], 200, EX_DATE, initially_flat=True)
    adjust_position_cost(cost, span, STOCK, EX_DATE, [START, BEFORE_EX, EX_DATE], data,
                         live=False, today_events=None)
    assert cost.average == Decimal("15.69")
    assert cost.factors[BEFORE_EX] == 1
    assert cost.peak == Decimal("15.14")
    adjusted_today = cost.adjusted_average / cost.factors[EX_DATE]
    assert adjusted_today.quantize(Decimal("0.01")) == Decimal("15.63")


@pytest.mark.parametrize(("sold", "held", "comparison_price", "expected_exit"), [
    (100, 100, 4.20, "stop_triggered"),
    (150, 50, 5.50, "trailing_take_profit_triggered"),
])
def test_split_reduction_preserves_entry_and_cost_when_replay_is_zero_or_negative(
    sold, held, comparison_price, expected_exit,
):
    day = date(2026, 7, 8)
    split = date(2026, 7, 7)
    start = date(2026, 7, 6)
    iid = "000001.SZ.QMT"
    code = "000001.SZ"
    engine, strategy, _, _ = replay_fixture(
        auction_enabled=False, transform_config=lambda config: replace(
            config, stop_loss=0.15, trailing_take_profit=0.06, trailing_take_profit_start=0.15,
        ),
    )
    strategy._trading_dates.insert(0, start)
    strategy._daily_stock_data[code, start] = DailyStockData(code, start, close=12)
    strategy._daily_stock_data[code, split] = DailyStockData(code, split, pre_close=6, close=6)
    strategy.configure_position_cost_loader(lambda day, ids: (
        {iid: [PositionCheckpoint(start, False, 0), PositionCheckpoint(split, True, held)]},
        {iid: [fill(start, 1, "buy", 100, "10"), fill(split, 2, "sell", sold, "6")]},
    ))
    strategy.configure_divid_events_loader(lambda codes: {code: []})
    try:
        with patch.object(strategy, "_held_quantities", return_value={iid: held}):
            strategy._refresh_position_costs(day)
        context = strategy.planning_context_builder.build(day, snapshot={
            iid: {"last_price": comparison_price},
        }, stage="continuous")
        assert strategy._holding_exclusion(day, split, iid, 1, planning_context=context) == expected_exit
        audit = strategy._position_cost_decisions[iid]
        assert audit["entry_date"] == start
        assert audit["replayed_quantity"] == 100 - sold
        assert audit["position_quantity_mismatch"] is True
        assert audit["average_on_current_basis"] == Decimal(5)
    finally:
        engine.dispose()


def test_buy_after_split_uses_observed_shares_even_when_replay_has_gone_negative():
    fills = [
        fill(START, 1, "buy", 100, "10"),
        fill(BEFORE_EX, 2, "sell", 150, "5"),
        fill(EX_DATE, 3, "buy", 100, "8"),
    ]
    checkpoints = [PositionCheckpoint(START, False, 0), PositionCheckpoint(EX_DATE, False, 50)]
    data = {
        (STOCK, START): DailyStockData(STOCK, START, close=10),
        (STOCK, BEFORE_EX): DailyStockData(STOCK, BEFORE_EX, pre_close=5, close=5),
        (STOCK, EX_DATE): DailyStockData(STOCK, EX_DATE, pre_close=5),
    }
    cost, buys = prepare_position_cost(fills, checkpoints, 150, EX_DATE, initially_flat=False)
    adjust_position_cost(cost, buys, STOCK, EX_DATE, [START, BEFORE_EX, EX_DATE], data,
                         live=False, today_events=None)
    assert cost.entry_date == START
    assert buys[-1][1] == Decimal(50)
    assert cost.replayed_quantity == Decimal(50)
    assert cost.adjusted_average / cost.factors[EX_DATE] == Decimal(7)


def test_mysql_reader_deduplicates_actual_trades_and_discards_synthetic_events():
    iid = f"{STOCK}.BIGQMT"
    writer = LiveSnapshotWriter.for_testing(MagicMock())
    with patch.object(writer, "_query", side_effect=[
        [(START, "before_auction", None, None, None, None),
         (START, "after_trading", iid, 100, "ok", "live")],
        [(START, iid, "one", 1, 123), (EX_DATE, iid, "replay", 0, None)],
        [(START, iid, "one", "buy", 100, Decimal("16.35"), datetime(2026, 12, 2, 10))],
        [(START, iid, "one", "buy", 100, Decimal("16.35"), None),
         (EX_DATE, iid, "replay", "buy", 50, Decimal("99"), None)],
    ]):
        points, fills = writer.load_position_cost_history("a", "t", "s", EX_DATE, [iid], "Asia/Shanghai")
    assert [point.quantity for point in points[iid]] == [0, 100]
    assert fills[iid] == [CostFill(START, "one", 123, "buy", Decimal(100), Decimal("16.35"))]


def test_backtest_replays_real_nautilus_executions():
    engine, strategy, _, _ = replay_fixture(continuous=True)
    try:
        engine.run()
        strategy._refresh_position_costs(date(2026, 7, 8))
        fills = engine.trader.generate_fills_report()
        assert not fills.empty
        for iid, executions in fills.groupby("instrument_id"):
            quantity = sum(Decimal(str(row.last_qty)) for row in executions.itertuples())
            value = sum(Decimal(str(row.last_qty)) * Decimal(str(row.last_px))
                        for row in executions.itertuples())
            cost = strategy._position_costs[str(iid)]
            assert cost.unavailable is None
            assert cost.replayed_quantity == quantity
            assert cost.average == value / quantity
            assert strategy._backtest_position_checkpoints[str(iid)][date(2026, 7, 8)].quantity == quantity
    finally:
        engine.dispose()


@pytest.mark.parametrize(("buy_price", "price_below_stop", "expected_stop"), [
    ("16.35", 13.79, "13.80"),  # historical shadow input
    ("16.46", 13.88, "13.89"),  # persisted production execution
])
def test_live_planning_uses_corrected_stop_despite_quantity_mismatches(
    buy_price, price_below_stop, expected_stop,
):
    trading_date = date(2026, 7, 8)
    previous = date(2026, 7, 7)
    iid = "000001.SZ.QMT"
    code = "000001.SZ"
    engine, strategy, _, _ = replay_fixture(
        auction_enabled=False, transform_config=lambda config: replace(config, stop_loss=0.15),
    )
    engine.run(end=timestamp("2026-07-08 09:23:00"))
    strategy.clock.set_time(timestamp("2026-07-08 10:00:00"))
    strategy._roll_trading_day(trading_date)
    stored_fills = [fill(previous, 1, "buy", 1500, buy_price)]
    checkpoints = [PositionCheckpoint(previous, False, 0), PositionCheckpoint(previous, True, 1700)]
    factors = {}
    strategy.configure_position_cost_loader(lambda day, instruments: (
        {iid: checkpoints}, {iid: stored_fills},
    ))
    strategy.configure_divid_events_loader(lambda codes: factors)
    try:
        with (patch.object(strategy, "_held_instrument_ids", return_value={iid}),
              patch.object(strategy, "_current_quantity",
                           side_effect=lambda instrument: Decimal(1700 if str(instrument) == iid else 0)),
              patch.object(strategy, "_price_limits", return_value=(None, None))):
            for price, expected, unavailable in (
                (price_below_stop, False, "current_dividend_events_unavailable"),
                (13.90, False, None),
                (price_below_stop, True, None),
            ):
                context = strategy.planning_context_builder.build(trading_date, snapshot={
                    iid: {"last_price": price, "open": price, "last_close": 15.14},
                    "000002.SZ.QMT": {"last_price": 20, "open": 20, "last_close": 20},
                }, stage="continuous")
                plan = evaluate_plan(strategy, trading_date, planning_context=context)
                audit = strategy._latest_planning_inputs["position_costs"][iid]
                assert audit["unavailable"] is None
                assert audit["adjustment_unavailable"] == unavailable
                assert audit["held_quantity"] == 1700
                assert audit["replayed_quantity"] == "1500"
                assert audit["position_quantity_mismatch"] is True
                assert audit["snapshot_quantity_mismatches"] == [{
                    "trade_date": previous.isoformat(),
                    "after_close": True,
                    "snapshot_quantity": 1700,
                    "replayed_quantity": "1500",
                }]
                assert any(target.instrument_id == iid and target.quantity == 0 for target in plan.targets) == expected
                if unavailable == "current_dividend_events_unavailable":
                    factors[code] = [(trading_date, 1.007318)]
                else:
                    assert Decimal(audit["stop_loss_price"]).quantize(Decimal("0.01")) == Decimal(expected_stop)
    finally:
        engine.dispose()


@pytest.mark.parametrize(("buy_price", "sale_price", "peak_gain", "expected_exit"), [
    ("7.00", "7.63", "0.0932", None),  # 600250.SH
    ("4.01", "4.54", "0.1322", None),  # 002578.SZ
    ("7.00", "8.40", "0.20", "trailing_take_profit_triggered"),
])
def test_trailing_uses_buy_cost_after_partial_sell_despite_quantity_mismatch(
    buy_price, sale_price, peak_gain, expected_exit,
):
    trading_date = date(2026, 7, 8)
    previous = date(2026, 7, 7)
    start = date(2026, 7, 6)
    iid = "000001.SZ.QMT"
    code = "000001.SZ"
    engine, strategy, _, _ = replay_fixture(
        auction_enabled=False, transform_config=lambda config: replace(
            config, stop_loss=0.15, trailing_take_profit=0.06, trailing_take_profit_start=0.15,
        ),
    )
    peak = float(Decimal(buy_price) * (1 + Decimal(peak_gain)))
    strategy._trading_dates.insert(0, start)
    strategy._daily_stock_data[code, start] = DailyStockData(code, start, close=peak)
    strategy._daily_stock_data[code, previous] = DailyStockData(code, previous, pre_close=peak, close=peak)
    strategy.configure_position_cost_loader(lambda day, ids: (
        {iid: [PositionCheckpoint(start, False, 0)]},
        {iid: [fill(start, 1, "buy", 1000, buy_price),
               fill(previous, 2, "sell", 800, sale_price)]},
    ))
    strategy.configure_divid_events_loader(lambda codes: {code: []})
    try:
        with patch.object(strategy, "_held_quantities", return_value={iid: 300}):
            strategy._refresh_position_costs(trading_date)
        context = strategy.planning_context_builder.build(trading_date, snapshot={
            iid: {"last_price": peak * 0.93},
        }, stage="continuous")
        assert strategy._holding_exclusion(
            trading_date, previous, iid, 1, planning_context=context,
        ) == expected_exit
        decision = strategy._position_cost_decisions[iid]
        assert decision["entry_price"] == Decimal(buy_price)
        assert decision["position_quantity_mismatch"] is True
        assert (decision["trailing_stop_price"] is None) == (expected_exit is None)
    finally:
        engine.dispose()
