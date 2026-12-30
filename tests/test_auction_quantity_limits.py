from __future__ import annotations

import json
import unittest
from dataclasses import replace
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from msgspec.structs import replace as replace_config

from backtests.result_writers.live_writer import LiveSnapshotWriter
from backtests.target_model_predictions.run_backtest import BacktestTargetModelPredictionsStrategy
from backtests.target_model_predictions.run_backtest import configure_target_plan_persistence
from lives.broker_data_source import BigQmtBrokerDataSource, coerce_tick_fields
from strategies.model_target_planners import CurrentHolding, build_model_target_planner
from strategies.replanning import PlanningAttempt
from strategies.tick_snapshot import TickSnapshot
from tests.orchestration_helpers import committed_archive, start_runtime
from tests.test_opening_auction import replay_fixture, timestamp
from trading_orchestration.services.whole_market_snapshot import SnapshotBatch


DAY = date(2026, 7, 8)
EVENT = timestamp("2026-07-08 09:22:20")
CLIENT_MODEL = "topn_openauction_qtylimits_client_g"
FIRST = "000001.SZ.QMT"
SECOND = "000002.SZ.QMT"


class AuctionQuantityLimitsTest(unittest.TestCase):
    def client_fixture(self, **kwargs):
        engine, strategy, planner, _ = replay_fixture(transform_config=lambda config: replace_config(
            config, risk_manager_risk_model_id=CLIENT_MODEL, auction_depth_quantity_multiplier=1,
        ), **kwargs)
        self.addCleanup(engine.dispose)
        return engine, strategy, planner

    def test_intraday_requests_reuse_first_batch_but_refresh_price_and_universe(self):
        engine, strategy, planner = self.client_fixture()
        strategy._st_by_date[DAY] = {"000002.SZ"}
        engine.run()
        self.assertEqual(planner.requests[0].auction_virtual_match_quantities, {"000001.SZ": 10000})
        strategy._st_by_date[DAY] = set()
        context = strategy.planning_context_builder.build(DAY, stage="continuous", snapshot={
            FIRST: dict(last_price=10.1, last_close=10, bid_vol=11, ask_vol=22),
            SECOND: dict(last_price=20.2, last_close=20, bid_vol=33, ask_vol=44),
        })
        holdings = [CurrentHolding("600000.SH.QMT", "600000.SH", 100, 15)]
        with patch.object(strategy, "_build_current_holdings", return_value=holdings):
            for _ in range(2):
                request, _, _ = strategy.prepare_target_planning(DAY, context)
                self.assertEqual(request.auction_virtual_match_quantities,
                                 {"000001.SZ": 10000, "000002.SZ": 10000, "600000.SH": 0})
                self.assertEqual(request.open_prices[SECOND], 20.2)
                request.auction_virtual_match_quantities.clear()
        strategy._roll_trading_day(date(2026, 7, 9))
        self.assertIsNone(strategy.auction_session.quantity_snapshot)

    def test_manual_replans_send_frozen_quantities_to_risk_manager(self):
        times = [timestamp(f"2026-07-08 {clock}") for clock in ("13:50:00", "14:00:00")]

        class ManualStrategy(BacktestTargetModelPredictionsStrategy):
            def on_quote_tick(self, tick):
                super().on_quote_tick(tick)
                if tick.ts_event in times and str(tick.instrument_id) == FIRST:
                    self.request_replanning()

        def with_replans(rows):
            return [*rows, *(replace(row, ts_event=stamp, ts_init=stamp) for stamp in times
                             for row in rows if row.kind == "quote" and row.ts_event == timestamp("2026-07-08 14:30:00"))]

        engine, strategy, _ = self.client_fixture(continuous=True, strategy_type=ManualStrategy,
                                                  transform_rows=with_replans)
        strategy._target_planner = build_model_target_planner(strategy.config, strategy.log)
        with patch.object(strategy._target_planner, "_post_json", return_value={
            "success": True, "target_weights": [{"stock_code": "000001.SZ", "target_quantity": 1000}],
        }) as post:
            engine.run()
        self.assertEqual(post.call_count, 3)
        self.assertEqual([attempt["source"] for attempt in strategy.planning_attempts.values()].count("manual"), 2)
        self.assertGreater(post.call_args_list[1].args[0]["current_weights"][0]["quantity"], 0)
        for call in post.call_args_list:
            payload = call.args[0]
            codes = {row["stock_code"] for row in payload["candidates"] + payload["current_weights"]}
            self.assertEqual(payload["trade_quantity_limits_source"], "client")
            self.assertEqual(payload["auction_virtual_match_quantities"], dict.fromkeys(codes, 10000))

    def test_failed_auction_restores_before_continuous_planning_without_committed_target(self):
        engine, strategy, planner = self.client_fixture()
        records = []
        at_dispatch = []
        strategy.configure_planning_archive(lambda attempt, plan: records.append(attempt.payload(plan)))

        def fail(request):
            at_dispatch.append((len(records), strategy.auction_session.quantity_snapshot.request_id))
            raise RuntimeError("infeasible_or_no_solution")

        with patch.object(planner, "plan", side_effect=fail):
            engine.run()
        self.assertEqual(at_dispatch, [(1, records[0]["request_id"])])
        self.assertEqual(records[0]["status"], "planning")
        self.assertEqual(records[0]["inputs"]["auction_quantity_snapshot_model"], CLIENT_MODEL)
        self.assertEqual(records[1]["status"], "safety")
        self.assertEqual(records[1]["inputs"]["auction_quantity_snapshot_model"], CLIENT_MODEL)
        self.assertEqual(strategy.auction_session.quantity_snapshot.quantities["000001.SZ"], 10000)
        archived = records[1]
        archived["inputs"]["request"]["auction_virtual_match_quantities"]["000001.SZ"] = 0
        restarted, restored, next_planner = self.client_fixture(auction_enabled=False, continuous=True)
        loader = MagicMock(return_value=archived)
        restored.configure_planning_archive(None, lambda day: None, auction_quantity_loader=loader)
        restarted.run()
        loader.assert_called_once_with(DAY, CLIENT_MODEL)
        self.assertEqual(next_planner.requests[0].auction_virtual_match_quantities,
                         {"000001.SZ": 0, "000002.SZ": 10000})
        self.assertEqual(restored.auction_session.quantity_snapshot.request_id, archived["request_id"])

    def test_persisted_reruns_keep_first_failed_auction_snapshot(self):
        args = SimpleNamespace(write_results=True, trader_id="TEST-001", exchange_timezone="Asia/Shanghai")
        writer = MagicMock(spec=LiveSnapshotWriter)
        writer.load_committed_target_plan.return_value = None
        archive = {}
        sent = []

        def upsert(account, trader, day, payload, *, execution_timezone):
            archive[account, trader, payload["request_id"]] = payload

        def load(account, trader, day, model):
            return next((payload for key, payload in archive.items()
                         if key[:2] == (account, trader) and payload["trading_date"] == day.isoformat()
                         and payload["inputs"].get("auction_quantity_snapshot_model") == model), None)

        def fail(request):
            sent.append(request.auction_virtual_match_quantities["000001.SZ"])
            raise RuntimeError("infeasible_or_no_solution")

        writer.write_planning_attempt.side_effect = upsert
        writer.load_auction_quantity_snapshot.side_effect = load
        for shares in (10000, 25000, 25000):
            def sizes(rows):
                return [replace(row, bid_size=shares, ask_size=shares) if row.kind == "indicative" else row
                        for row in rows]

            engine, strategy, planner = self.client_fixture(transform_rows=sizes)
            with patch.object(LiveSnapshotWriter, "from_pymysql_kwargs", return_value=writer):
                configure_target_plan_persistence(args, engine, strategy, "fixed-experiment")
            with patch.object(planner, "plan", side_effect=fail):
                engine.run()

        self.assertEqual(sent, [10000, 10000, 10000])
        self.assertEqual([row["status"] for row in archive.values()], ["safety"] * 3)
        self.assertEqual(["auction_quantity_snapshot_model" in row["inputs"] for row in archive.values()],
                         [True, False, False])

    def test_snapshot_requires_pending_optimizer_and_successful_archive(self):
        _, strategy, _ = self.client_fixture()
        inputs = dict(context=dict(stage="opening_auction", trading_date=DAY.isoformat(), ts_init=EVENT,
                                   instruments={FIRST: dict(auction_virtual_match_quantity=100)}),
                      request=dict(trading_date=DAY.isoformat(), auction_virtual_match_quantities={}))
        attempt = PlanningAttempt("first", DAY, "initial", None, status="planning", inputs=inputs)
        strategy.begin_planning_attempt(attempt, optimizer_pending=True)
        self.assertNotIn("auction_quantity_snapshot_model", inputs)
        inputs["request"]["auction_virtual_match_quantities"] = {"000001.SZ": 100}
        strategy.begin_planning_attempt(attempt, optimizer_pending=False)
        self.assertNotIn("auction_quantity_snapshot_model", inputs)
        strategy.configure_planning_archive(MagicMock(side_effect=RuntimeError("archive failed")))
        with self.assertRaisesRegex(RuntimeError, "archive failed"):
            strategy.begin_planning_attempt(attempt, optimizer_pending=True)
        self.assertIsNone(strategy.auction_session.quantity_snapshot)
        self.assertNotIn("auction_quantity_snapshot_model", inputs)
        strategy.configure_planning_archive(None)
        strategy.begin_planning_attempt(attempt, optimizer_pending=True)
        later = PlanningAttempt("second", DAY, "initial", None, status="planning", inputs={
            "context": inputs["context"], "request": {"auction_virtual_match_quantities": {"000001.SZ": 900}},
        })
        strategy.begin_planning_attempt(later, optimizer_pending=True)
        self.assertNotIn("auction_quantity_snapshot_model", later.inputs)
        self.assertEqual(strategy.auction_session.quantity_snapshot.request_id, "first")
        self.assertEqual(strategy.auction_session.quantity_snapshot.quantities["000001.SZ"], 100)

        _, restarted, _ = self.client_fixture()
        restarted.clock.set_time(timestamp("2026-07-08 14:30:00"))
        latest = committed_archive(dict(quantities={}, reason="replanned", version="later",
                                        signal_date=date(2026, 7, 7), target_extra={}))
        restarted.configure_planning_archive(None, lambda day: latest,
                                             auction_quantity_loader=lambda day, model: attempt.payload())
        start_runtime(restarted)
        self.assertEqual(restarted._target_version, "later")
        self.assertEqual(restarted.auction_session.quantity_snapshot.request_id, "first")

    def test_archive_lookup_scoped_and_not_limited_to_committed_plans(self):
        writer = LiveSnapshotWriter.for_testing(MagicMock())
        writer._query = MagicMock(return_value=[(json.dumps({"status": "keep_current"}),)])
        self.assertEqual(writer.load_auction_quantity_snapshot("account", "trader", DAY, CLIENT_MODEL),
                         {"status": "keep_current"})
        sql, params = writer._query.call_args.args
        self.assertEqual(params, ("account", "trader", DAY, CLIENT_MODEL))
        self.assertIn("auction_quantity_snapshot_model", sql)
        self.assertIn("ORDER BY `id` ASC LIMIT 1", sql)
        self.assertNotIn("committed", sql)
        writer._query.return_value = []
        self.assertIsNone(writer.load_auction_quantity_snapshot("account", "trader", DAY, CLIENT_MODEL))

    def test_archive_errors_do_not_imply_no_snapshot(self):
        _, strategy, _ = self.client_fixture()
        loader = MagicMock(side_effect=[RuntimeError("read failed"), {"request_id": "broken", "inputs": {}}])
        strategy.configure_planning_archive(None, auction_quantity_loader=loader)
        with self.assertRaisesRegex(RuntimeError, "read failed"):
            strategy.restore_auction_quantities(DAY)
        with self.assertRaises(KeyError):
            strategy.restore_auction_quantities(DAY)
        inputs = dict(auction_quantity_snapshot_model=CLIENT_MODEL,
                      context=dict(stage="opening_auction", trading_date=DAY.isoformat(), ts_init=EVENT,
                                   instruments={FIRST: dict(auction_virtual_match_quantity=100)}),
                      request=dict(trading_date=DAY.isoformat(), auction_virtual_match_quantities={"000001.SZ": -1}))
        loader.side_effect = None
        loader.return_value = {"request_id": "invalid", "inputs": inputs}
        with self.assertRaisesRegex(ValueError, "Invalid opening auction share quantity"):
            strategy.restore_auction_quantities(DAY)
        inputs["request"]["auction_virtual_match_quantities"]["000001.SZ"] = 100
        with self.assertRaisesRegex(ValueError, "Invalid opening auction quantity snapshot"):
            strategy.restore_auction_quantities(date(2026, 7, 9))
        self.assertIsNone(strategy.auction_session.quantity_snapshot)

    def test_live_top_level_survives_snapshot_and_freezes_shares(self):
        engine, strategy, _, _ = replay_fixture()
        self.addCleanup(engine.dispose)
        big = BigQmtBrokerDataSource._normalize_tick({
            "time": EVENT // 1_000_000, "bidPrice": [10, 9], "askPrice": [10, 11],
            "bidVol": [356, 10], "askVol": [356, 12], "volume": 99999,
        })
        proxy = coerce_tick_fields({
            "ts_event": EVENT, "bid_price": [20], "ask_price": [20],
            "bid_vol": [123], "ask_vol": [123], "pvolume": 88888,
        })
        batch = SnapshotBatch("test", EVENT, EVENT, {
            FIRST: TickSnapshot.from_fields(big), SECOND: TickSnapshot.from_fields(proxy),
        })
        fields = batch.fields()
        context = strategy.planning_context_builder.build(DAY, stage="opening_auction", snapshot=fields)
        fields[FIRST].update(bid_vol=1, ask_vol=1)
        self.assertEqual(context.instruments[FIRST].auction_virtual_match_quantity, 35600)
        self.assertEqual(context.instruments[SECOND].auction_virtual_match_quantity, 12300)

    def test_invalid_indicative_data_blocks_trade(self):
        engine, strategy, _, _ = replay_fixture()
        self.addCleanup(engine.dispose)
        valid = dict(ts_event=EVENT, bid_price=10, ask_price=10, bid_vol=100, ask_vol=100)
        for invalid in (
            dict(ask_price=11), dict(bid_price=0, ask_price=0), dict(bid_vol=101),
            dict(bid_vol=0, ask_vol=0), dict(ask_vol=None), dict(bid_vol=-1, ask_vol=-1),
            dict(bid_vol=float("inf"), ask_vol=float("inf")), dict(bid_vol=.001, ask_vol=.001),
            dict(ts_event=None), dict(ts_event=timestamp("2026-07-07 09:22:20")),
            dict(ts_event=timestamp("2026-07-08 09:14:59")), dict(ts_event=timestamp("2026-07-08 09:25:00")),
        ):
            with self.subTest(invalid=invalid):
                context = strategy.planning_context_builder.build(
                    DAY, stage="opening_auction", snapshot={FIRST: valid | invalid},
                )
                self.assertEqual(context.instruments[FIRST].auction_virtual_match_quantity, 0)

    def test_replay_posts_frozen_shares_only_for_client_auction(self):
        def with_sizes(rows):
            planning_time = timestamp("2026-07-08 09:24:01")
            result = []
            for row in rows:
                if row.kind == "indicative" and row.ts_event <= planning_time:
                    size = 35678 if row.symbol == "000001.SZ" else 0
                    row = replace(row, bid_size=size, ask_size=size)
                result.append(row)
            return result

        for model, auction in ((CLIENT_MODEL, True), (CLIENT_MODEL, False),
                               ("cn_a_basic_topn_holdings_integer_lots", True)):
            with self.subTest(model=model, auction=auction):
                engine, strategy, _, _ = replay_fixture(
                    auction_enabled=auction, continuous=not auction, transform_rows=with_sizes,
                    transform_config=lambda config: replace_config(
                        config, risk_manager_risk_model_id=model, auction_depth_quantity_multiplier=1,
                    ),
                )
                self.addCleanup(engine.dispose)
                strategy._target_planner = build_model_target_planner(strategy.config, strategy.log)
                loader = MagicMock(return_value=None)
                strategy.configure_planning_archive(None, auction_quantity_loader=loader)
                response = MagicMock()
                response.__enter__.return_value.read.return_value = b'{"success": true, "target_weights": []}'
                with patch("strategies.model_target_planners.risk_manager.urlopen", return_value=response) as http:
                    engine.run()
                http.assert_called_once()
                if model == CLIENT_MODEL:
                    loader.assert_called_once_with(DAY, CLIENT_MODEL)
                else:
                    loader.assert_not_called()
                payload = json.loads(http.call_args.args[0].data)
                if model == CLIENT_MODEL and auction:
                    self.assertEqual(payload["trade_quantity_limits_source"], "client")
                    quantities = payload["auction_virtual_match_quantities"]
                    self.assertEqual(quantities, {"000001.SZ": 35678, "000002.SZ": 0})
                    self.assertTrue(all(type(value) is int for value in quantities.values()))
                else:
                    self.assertNotIn("trade_quantity_limits_source", payload)
                    self.assertNotIn("auction_virtual_match_quantities", payload)

    def test_includes_held_only_and_missing_symbols_without_duplicate_candidates(self):
        engine, strategy, planner, _ = replay_fixture(transform_config=lambda config: replace_config(
            config, risk_manager_risk_model_id=CLIENT_MODEL, auction_depth_quantity_multiplier=1,
        ))
        self.addCleanup(engine.dispose)
        strategy._st_by_date[DAY] = {"000002.SZ"}
        holdings = [
            CurrentHolding(FIRST, "000001.SZ", 100, 10),
            CurrentHolding(SECOND, "000002.SZ", 100, 20),
            CurrentHolding("600000.SH.QMT", "600000.SH", 100, 15),
        ]
        with patch.object(strategy, "_build_current_holdings", return_value=holdings):
            engine.run()
        request = planner.requests[0]
        self.assertEqual([candidate.stock_code for candidate in request.candidates], ["000001.SZ"])
        self.assertEqual(request.auction_virtual_match_quantities,
                         {"000001.SZ": 10000, "000002.SZ": 10000, "600000.SH": 0})
