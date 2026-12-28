from __future__ import annotations

import json
import unittest
from dataclasses import replace
from datetime import date
from unittest.mock import MagicMock, patch

from msgspec.structs import replace as replace_config

from lives.broker_data_source import BigQmtBrokerDataSource, coerce_tick_fields
from strategies.model_target_planners import CurrentHolding, build_model_target_planner
from strategies.tick_snapshot import TickSnapshot
from tests.test_opening_auction import replay_fixture, timestamp
from trading_orchestration.services.whole_market_snapshot import SnapshotBatch


DAY = date(2026, 7, 8)
EVENT = timestamp("2026-07-08 09:22:20")
CLIENT_MODEL = "topn_openauction_qtylimits_client_g"
FIRST = "000001.SZ.QMT"
SECOND = "000002.SZ.QMT"


class AuctionQuantityLimitsTest(unittest.TestCase):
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
                response = MagicMock()
                response.__enter__.return_value.read.return_value = b'{"success": true, "target_weights": []}'
                with patch("strategies.model_target_planners.risk_manager.urlopen", return_value=response) as http:
                    engine.run()
                http.assert_called_once()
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
