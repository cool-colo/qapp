from __future__ import annotations

import csv
import tempfile
import unittest
from dataclasses import replace
from datetime import date
from pathlib import Path

import pandas as pd
from msgspec.structs import replace as replace_config

from backtests.data_providers.clickhouse import ClickHouseConnectionConfig
from backtests.data_providers.historical_ticks import HistoricalTick, HistoricalTickDataProvider
from backtests.data_providers.ricequant_ticks import ClickHouseRicequantTickDataProvider
from backtests.target_model_predictions.auction_simulation import AuctionReplayFillModel
from backtests.target_model_predictions.opening_uncross import AuctionOrder, uncross
from backtests.target_model_predictions.replay_auction_participation import metrics, replay_group
from market_data import DailyStockData
from strategies.model_prediction_targets import TargetModelPredictionsStrategy
from tests.test_opening_auction import replay_fixture, timestamp


def keep_comparison_clock_running(rows):
    ts = timestamp("2026-07-08 09:30:12")
    return rows + [HistoricalTick("000001.SZ", "quote", ts, ts, 10, 10.01,
                                  10000, 10000, 10, 10)]


class AuctionReplayReviewTest(unittest.TestCase):
    def test_shanghai_filters_submitted_prices_before_calculating_a_midpoint(self):
        orders = [
            AuctionOrder((1, index), 0, index, side, price, quantity)
            for index, (side, price, quantity) in enumerate([
                ("BUY", 1000, 100), ("BUY", 1003, 200), ("BUY", 1004, 800),
                ("SELL", 1000, 1000), ("SELL", 1003, 500),
            ], start=1)
        ]
        actual = uncross(orders, "SH", 1002)
        self.assertEqual((actual.price_ticks, actual.shares), (1000, 1000))
        self.assertEqual(uncross(orders, "SZ", 1002).price_ticks, 1002)
        tied = [replace(orders[2], shares=100), replace(orders[3], shares=100)]
        self.assertEqual(uncross(tied, "SH", 1000).price_ticks, 1002)

    def test_unavailable_volume_keeps_planning_price_and_replaces_the_previous_depth(self):
        provider = ClickHouseRicequantTickDataProvider(ClickHouseConnectionConfig())
        base = dict(order_book_id="000001.XSHE", prev_close=10, open=0)
        inputs = [
            ("09:23:59", 10, 10000, 10000),
            ("09:24:00", 10.1, None, 10000),
            ("09:24:49", 10.2, 10000, 10000),
            ("09:24:49.500", 10.3, 12000, 11000),
        ]
        ticks = provider.build_ticks([
            dict(base, datetime=f"2026-07-08 {clock}", a1=price, b1=price, a1_v=ask, b1_v=bid)
            for clock, price, ask, bid in inputs
        ], {"000001.XSHE": "000001.SZ"})
        self.assertEqual([(tick.bid_price, tick.bid_size, tick.ask_size) for tick in ticks], [
            (10, 10000, 10000), (10.1, 0, 0), (10.2, 10000, 10000), (10.3, 0, 0),
        ])

        for bands in ((), (300, 100, 70, 20)):
            with self.subTest(bands=bands):
                engine, strategy, planner, _ = replay_fixture(
                    starting_cash=50000,
                    transform_rows=lambda rows: [
                        row for row in rows if (row.symbol, row.kind) != ("000001.SZ", "indicative")
                    ] + ticks,
                    transform_config=lambda cfg: replace_config(
                        cfg, auction_participation_bps=bands, auction_depth_quantity_multiplier=1),
                )
                try:
                    engine.run(end=timestamp("2026-07-08 09:24:59"))
                    candidates = {candidate.stock_code: candidate.open_price
                                  for candidate in planner.requests[0].candidates}
                    self.assertEqual(candidates["000001.SZ"], 10.1)
                    orders = {str(order.instrument_id): float(order.price) for order in engine.cache.orders()}
                    if bands:
                        self.assertNotIn("000001.SZ.QMT", orders)
                    else:
                        self.assertEqual(orders["000001.SZ.QMT"], 10.35)
                    self.assertIn("000002.SZ.QMT", orders)
                finally:
                    engine.dispose()

    def test_replay_keeps_auctions_created_by_our_order(self):
        def order(index, clock, direction, price, shares):
            return dict(time_trade=clock, business_seq=index, order_aisle=1, original_order_seq=index,
                        order_type="A", order_direction=direction, order_price=price, remain_order_volume=shares)

        orders = [
            order(1, "09:24:00", "B", 9.90, 1000),
            order(2, "09:24:00", "S", 10.10, 1000),
            order(3, "09:24:59.100", "B", 10.10, 500),
        ]
        tape = [dict(time_trade="09:25:00", trade_channel=1, trade_index=4, trade_price=10.10,
                     trade_buy_no=3, trade_sell_no=2, trade_volume=500)]
        snapshot_ns = timestamp("2026-07-08 09:24:58")
        row = dict(trade_date="2026-07-08", stock_code="600000.SH", client_order_id="our-order",
                   decision_ns=timestamp("2026-07-08 09:24:59"), snapshot_ns=snapshot_ns, side="买",
                   order_qty=500, limit_price=10.10, auction_fill_qty=500,
                   virtual_qty=10000)
        mean_ms = (9 * 3600 + 24 * 60 + 58) * 1000
        for reference, expected_fill in ((10.10, 500), (9.95, 0)):
            with self.subTest(reference=reference):
                group, details = replay_group(
                    [dict(row, virtual_price=reference, reference_price=reference)], orders, tape,
                    (1000, 900, 1100), None, mean_ms, (300, 100, 70, 20),
                )
                self.assertIsNone(group["without_own_ticks"])
                self.assertEqual(group["without_own_volume"], 0)
                actual = metrics([group], details, "actual")
                self.assertEqual(actual["shares"], 500)
                self.assertEqual(actual["symbols_auction_created_vs_without_own"], 1)
                recorded = metrics([group], details, "recorded")
                self.assertEqual(recorded["shares"], expected_fill)
                self.assertEqual(recorded["evaluated_orders"], 1)
                self.assertEqual(recorded["matched_actual_share_fill_rate"], 1.0)
                self.assertEqual(recorded["share_fill_rate_delta_pp"], 0.0 if expected_fill else -100.0)
                self.assertEqual(recorded["symbols_no_open"], int(expected_fill == 0))
                self.assertIsNone(recorded["mean_abs_impact_bp"])
                self.assertIsNone(details[0]["snapshot_fill"])
                self.assertEqual(group["snapshot_unavailable_reason"], "missing_virtual_cross")
                snapshot = metrics([group], details, "snapshot")
                self.assertEqual(snapshot["evaluated_orders"], 0)
                self.assertEqual(snapshot["symbols_no_open"], 0)
                self.assertIsNone(snapshot["share_fill_rate"])
                self.assertIsNone(snapshot["matched_actual_share_fill_rate"])
                self.assertIsNone(snapshot["share_fill_rate_delta_pp"])

    def test_fill_rates_compare_actual_on_each_scenarios_covered_symbol_days(self):
        groups = [
            dict(actual_open_ticks=1000, actual_open_volume=500, without_own_ticks=1000,
                 snapshot_open_ticks=1000, snapshot_open_volume=500),
            dict(actual_open_ticks=1000, actual_open_volume=500, without_own_ticks=1000,
                 snapshot_open_ticks=None, snapshot_open_volume=None),
        ]
        rows = [
            dict(submitted_shares=500, actual_fill=500, snapshot_fill=500),
            dict(submitted_shares=500, actual_fill=0, snapshot_fill=None),
        ]
        self.assertEqual(metrics(groups, rows, "actual")["share_fill_rate"], 0.5)
        snapshot = metrics(groups, rows, "snapshot")
        self.assertEqual(snapshot["evaluated_symbol_days"], 1)
        self.assertEqual(snapshot["unavailable_symbol_days"], 1)
        self.assertEqual(snapshot["evaluated_order_shares"], 500)
        self.assertEqual(snapshot["share_fill_rate"], 1.0)
        self.assertEqual(snapshot["matched_actual_shares"], 500)
        self.assertEqual(snapshot["matched_actual_share_fill_rate"], 1.0)
        self.assertEqual(snapshot["share_fill_rate_delta_pp"], 0.0)

    def test_live_limits_use_nautilus_when_only_prior_day_reference_exists(self):
        engine, strategy, _, _ = replay_fixture(
            strategy_type=TargetModelPredictionsStrategy,
            transform_config=lambda config: type(config)(**{**config.dict(), "daily_stock_data": (
                DailyStockData("000001.SZ", date(2026, 7, 7), up_limit=99, down_limit=1),
            )}),
        )
        try:
            strategy.clock.set_time(timestamp("2026-07-08 09:24:50"))
            self.assertEqual(strategy._price_limits("000001.SZ.QMT"), (11, 9))
            strategy.clock.set_time(timestamp("2026-07-08 14:30:00"))
            self.assertEqual(strategy._price_limits("000001.SZ.QMT"), (11, 9))
        finally:
            engine.dispose()

    def test_tick_backtest_limits_use_the_historical_trading_day(self):
        engine, strategy, _, _ = replay_fixture(transform_config=lambda config: type(config)(
            **{**config.dict(), "daily_stock_data": (
                DailyStockData("000001.SZ", date(2026, 7, 8), up_limit=12, down_limit=8),
                DailyStockData("000001.SZ", date(2026, 7, 9), up_limit=13, down_limit=7),
            )}))
        try:
            for day, limits in [(8, (12, 8)), (9, (13, 7)), (10, (None, None))]:
                strategy.clock.set_time(timestamp(f"2026-07-{day:02d} 14:30:00"))
                self.assertEqual(strategy._price_limits("000001.SZ.QMT"), limits)
        finally:
            engine.dispose()

    def test_comparison_uses_available_prices_when_opens_arrive_50_ms_apart(self):
        def delay_second_result(rows):
            return [replace(row, ts_init=row.ts_init + 50_000_000)
                    if row.symbol == "000002.SZ" and row.kind == "auction" else row
                    for row in rows]

        engine, strategy, planner, _ = replay_fixture(
            auction_enabled=False, transform_rows=lambda rows: keep_comparison_clock_running(delay_second_result(rows)))
        try:
            engine.run()
            self.assertEqual(len(planner.requests), 1)
            self.assertEqual({c.stock_code for c in planner.requests[0].candidates},
                             {"000001.SZ", "000002.SZ"})
        finally:
            engine.dispose()

    def test_comparison_plans_before_late_open_using_available_price(self):
        def delay_second_result(rows):
            return [replace(row, ts_init=timestamp("2026-07-08 09:30:10"))
                    if row.symbol == "000002.SZ" and row.kind == "auction" else row
                    for row in rows]

        engine, strategy, planner, _ = replay_fixture(
            auction_enabled=False, transform_rows=lambda rows: keep_comparison_clock_running(delay_second_result(rows)))
        planning_times = []
        original_plan = planner.plan

        def record_time(request):
            planning_times.append(strategy.clock.timestamp_ns())
            return original_plan(request)

        planner.plan = record_time
        try:
            engine.run()
            self.assertEqual(planning_times, [timestamp("2026-07-08 09:25:00.500")])
            self.assertEqual(len(planner.requests[0].candidates), 2)
            self.assertEqual({candidate.stock_code: candidate.open_price
                              for candidate in planner.requests[0].candidates},
                             {"000001.SZ": 10, "000002.SZ": 20})
        finally:
            engine.dispose()

    def test_comparison_missing_candidate_price_filters_only_that_candidate(self):
        engine, strategy, planner, _ = replay_fixture(
            auction_enabled=False, transform_rows=lambda rows: keep_comparison_clock_running([
                row for row in rows if row.symbol != "000002.SZ"]))
        try:
            engine.run()
            self.assertEqual(len(planner.requests), 1)
            self.assertEqual([candidate.stock_code for candidate in planner.requests[0].candidates],
                             ["000001.SZ"])
            self.assertTrue(strategy._target_version)
            self.assertTrue(any(event.stock_code == "000002.SZ"
                                and event.extra.get("reason") == "missing_open_price"
                                for event in strategy.signal_events))
        finally:
            engine.dispose()

    def test_comparison_does_not_wait_for_known_suspended_candidate(self):
        engine, strategy, planner, _ = replay_fixture(
            auction_enabled=False,
            transform_rows=lambda rows: keep_comparison_clock_running([row for row in rows if row.symbol != "000002.SZ"]),
            transform_config=lambda config: type(config)(**{
                **config.dict(), "suspended_by_date": {"2026-07-08": ["000002.SZ"]},
            }),
        )
        try:
            engine.run()
            self.assertEqual(len(planner.requests), 1)
            self.assertEqual([c.stock_code for c in planner.requests[0].candidates], ["000001.SZ"])
        finally:
            engine.dispose()

    def test_delayed_continuous_quote_cannot_cross_into_closing_auction(self):
        def append_delayed_quote(rows):
            return rows + [HistoricalTick("000001.SZ", "quote",
                timestamp("2026-07-08 14:56:59"), timestamp("2026-07-08 14:57:00"),
                10, 10, 10000, 10000, 10, 10)]

        engine, strategy, _, _ = replay_fixture(transform_rows=append_delayed_quote)
        try:
            engine.run()
            self.assertEqual(engine.trader.generate_fills_report().last_qty.astype(int).sum(), 200)
        finally:
            engine.dispose()

    def test_closing_reference_quotes_cannot_fill_opening_residual_orders(self):
        def append_closing_quote(rows):
            ts = timestamp("2026-07-08 14:58:00")
            return rows + [HistoricalTick("000001.SZ", "quote", ts, ts, 10, 10,
                                         10000, 10000, 10, 10)]

        engine, strategy, _, _ = replay_fixture(transform_rows=append_closing_quote)
        try:
            engine.run()
            fills = engine.trader.generate_fills_report()
            self.assertEqual(fills.last_qty.astype(int).sum(), 200)
            self.assertFalse(any(pd.Timestamp(ts).tz_convert("Asia/Shanghai").hour == 14
                                 for ts in fills.ts_event))
        finally:
            engine.dispose()

    def test_only_explicit_closing_result_adds_bounded_closing_liquidity(self):
        def append_closing_rows(rows):
            for clock_time, kind in [("14:58:00", "closing_indicative"),
                                     ("15:00:00", "closing_auction")]:
                ts = timestamp(f"2026-07-08 {clock_time}")
                rows = rows + [HistoricalTick(code, kind, ts, ts, price + .01, price + .01,
                                             1000, 1000, price, price)
                               for code, price in [("000001.SZ", 10), ("000002.SZ", 20)]]
            return rows

        engine, strategy, _, _ = replay_fixture(transform_rows=append_closing_rows)
        try:
            engine.run()
            fills = engine.trader.generate_fills_report()
            self.assertEqual(fills.last_qty.astype(int).sum(), 220)
            closing = fills[[pd.Timestamp(ts).tz_convert("Asia/Shanghai").hour == 15
                             for ts in fills.ts_event]]
            self.assertEqual(closing.last_qty.astype(int).sum(), 20)
        finally:
            engine.dispose()

    def test_fractional_final_timestamp_does_not_extend_opening_submission_cutoff(self):
        engine, strategy, _, _ = replay_fixture(submission_latency_ms=59025, transform_rows=lambda rows: [
            replace(row, ts_event=row.ts_event + 50_000_000, ts_init=row.ts_init + 50_000_000)
            if row.kind == "auction" else row for row in rows])
        try:
            engine.run()
            self.assertFalse(engine.trader.generate_orders_report().empty)
            self.assertTrue(engine.trader.generate_fills_report().empty)
        finally:
            engine.dispose()

    def test_csv_separates_opening_and_closing_results_and_rejects_closing_quote(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ticks.csv"
            opening = dict(symbol="000001.SZ", kind="auction",
                           ts_event="2026-07-08T09:25:00+08:00", ts_init="2026-07-08T09:25:00+08:00",
                           bid_price=10, ask_price=10, bid_size=1000, ask_size=1000,
                           previous_close=10, open_price=10)
            closing = dict(opening, kind="closing_auction", bid_price=10.50, ask_price=10.50,
                           ts_event="2026-07-08T15:00:00+08:00", ts_init="2026-07-08T15:00:00+08:00")

            def load(rows):
                with path.open("w", newline="") as target:
                    writer = csv.DictWriter(target, fieldnames=sorted(HistoricalTickDataProvider.COLUMNS))
                    writer.writeheader()
                    writer.writerows(rows)
                return HistoricalTickDataProvider().load(
                    str(path), start="2026-07-08", end="2026-07-09", symbols={"000001.SZ"})

            self.assertEqual([row.kind for row in load([opening, closing])], ["auction", "closing_auction"])
            with self.assertRaisesRegex(ValueError, "Multiple final closing_auction"):
                load([closing, dict(closing, ts_event="2026-07-08T15:00:00.050+08:00",
                                    ts_init="2026-07-08T15:00:00.050+08:00")])
            with self.assertRaisesRegex(ValueError, "continuous session"):
                load([dict(closing, kind="quote", ts_event="2026-07-08T14:58:00+08:00",
                           ts_init="2026-07-08T14:58:00+08:00")])
            next_day = dict(opening, ts_event="2026-07-09T09:25:00+08:00",
                            ts_init="2026-07-09T09:25:00+08:00")
            self.assertEqual(len(load([opening, next_day])), 2)

    def test_csv_rejects_two_final_results_in_the_same_second(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ticks.csv"
            rows = [dict(symbol="000001.SZ", kind="auction",
                         ts_event=f"2026-07-08T09:25:00.{millis}+08:00",
                         ts_init=f"2026-07-08T09:25:00.{millis}+08:00",
                         bid_price=10, ask_price=10, bid_size=1000, ask_size=1000,
                         previous_close=10, open_price=10) for millis in ["050", "100"]]
            with path.open("w", newline="") as target:
                writer = csv.DictWriter(target, fieldnames=sorted(HistoricalTickDataProvider.COLUMNS))
                writer.writeheader()
                writer.writerows(rows)
            with self.assertRaisesRegex(ValueError, "Multiple final.*000001.SZ"):
                HistoricalTickDataProvider().load(str(path), start="2026-07-08", end="2026-07-08",
                                                  symbols={"000001.SZ"})

    def test_fill_model_rejects_a_second_final_result_but_reobserving_one_is_safe(self):
        model = AuctionReplayFillModel(lambda: timestamp("2026-07-08 09:25:01"))
        ts = timestamp("2026-07-08 09:25:00.050")
        row = HistoricalTick("000001.SZ", "auction", ts, ts, 10, 10, 1000, 1000, 10, 10)
        model.observe("000001.SZ.QMT", row)
        model.observe("000001.SZ.QMT", row)  # Depth and QuoteTick carry the same observation.
        with self.assertRaisesRegex(ValueError, "Multiple final"):
            model.observe("000001.SZ.QMT", replace(row, ts_event=ts + 50_000_000,
                                                   ts_init=ts + 50_000_000))

    def test_ricequant_rejects_fractional_second_duplicate_final_results(self):
        provider = ClickHouseRicequantTickDataProvider(ClickHouseConnectionConfig())
        rows = [dict(order_book_id="000001.XSHE", datetime=f"2026-07-08 09:25:00.{millis}",
                     open=10, volume=1000, prev_close=10, a1=10, b1=10,
                     a1_v=1000, b1_v=1000) for millis in ["050", "100"]]
        with self.assertRaisesRegex(ValueError, "Multiple final"):
            provider.build_ticks(rows, {"000001.XSHE": "000001.SZ"})

    def test_ricequant_opening_result_window_preserves_event_and_receive_times(self):
        provider = ClickHouseRicequantTickDataProvider(
            ClickHouseConnectionConfig(), data_latency_ms=100)
        for clock, expected in [("09:25:00", 1), ("09:25:01.863", 1),
                                ("09:25:04.999999999", 1), ("09:25:05", 1),
                                ("09:25:05.000000001", 0), ("09:25:06", 0)]:
            with self.subTest(clock=clock):
                raw = dict(order_book_id="000001.XSHE", datetime=f"2026-07-08 {clock}",
                           open=10, volume=1000, prev_close=10, a1=10, b1=10,
                           a1_v=1000, b1_v=1000)
                ticks = provider.build_ticks([raw], {"000001.XSHE": "000001.SZ"})
                self.assertEqual(len(ticks), expected)
                if ticks:
                    self.assertEqual(ticks[0].kind, "auction")
                    self.assertEqual(ticks[0].ts_event, timestamp(raw["datetime"]))
                    self.assertEqual(ticks[0].ts_init, ticks[0].ts_event + 100_000_000)
                    self.assertEqual((ticks[0].bid_size, ticks[0].ask_size), (1000, 1000))

    def test_ricequant_expanded_window_rejects_duplicate_daily_liquidity(self):
        provider = ClickHouseRicequantTickDataProvider(ClickHouseConnectionConfig())
        first = dict(order_book_id="000001.XSHE", datetime="2026-07-08 09:25:00.050",
                     open=10, volume=1000, prev_close=10, a1=10, b1=10,
                     a1_v=1000, b1_v=1000)
        with self.assertRaisesRegex(ValueError, "Multiple final"):
            provider.build_ticks([first, dict(first, datetime="2026-07-08 09:25:02")],
                                 {"000001.XSHE": "000001.SZ"})
        ticks = provider.build_ticks([first, dict(first, datetime="2026-07-09 09:25:02")],
                                     {"000001.XSHE": "000001.SZ"})
        self.assertEqual(len(ticks), 2)

    def test_ricequant_closing_ticks_remain_indicative_even_at_15_00(self):
        provider = ClickHouseRicequantTickDataProvider(ClickHouseConnectionConfig())
        rows = [dict(order_book_id="000001.XSHE", datetime=f"2026-07-08 {clock_time}",
                     open=10, volume=1000000, prev_close=10, a1=10.01, b1=10,
                     a1_v=1000, b1_v=1000)
                for clock_time in ["14:56:59", "14:57:00", "14:58:00", "15:00:00"]]
        ticks = provider.build_ticks(rows, {"000001.XSHE": "000001.SZ"})
        self.assertEqual([row.kind for row in ticks],
                         ["quote", "closing_indicative", "closing_indicative", "closing_indicative"])


if __name__ == "__main__":
    unittest.main()
