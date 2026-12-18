from __future__ import annotations

import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
import re
import sqlite3
from unittest.mock import MagicMock

from web.returns_report import RETURN_COLUMNS, RETURNS_SQL, build_return_summary, csi2000_query, query_returns
from web.db import ClickHouseClient, MySqlSource, jsonable_rows


class WebReturnsReportTests(unittest.TestCase):
    def test_clickhouse_benchmark_values_feed_daily_and_weekly_returns(self) -> None:
        mysql = MagicMock(spec=MySqlSource)
        clickhouse = MagicMock(spec=ClickHouseClient)
        clickhouse.query.return_value = [
            {"trade_date": "2026-11-19", "close_price": 110.0, "pre_close": 100.0, "daily_rate": 0.1},
            {"trade_date": "2026-11-20", "close_price": 121.0, "pre_close": 110.0, "daily_rate": 0.1},
        ]
        query_returns(
            mysql, clickhouse, source="实盘", account_id="account", trader_id="trader",
            start_date="2026-11-19", end_date="2026-11-20", instrument_suffix=".BIGQMT",
        )
        sql, params = mysql.query.call_args.args
        self.assertIsInstance(params["benchmark_close_0"], Decimal)
        self.assertNotIn("399852.SZ", sql)
        self.assertNotIn("index_eod_price", sql)
        self.assertNotIn("csi1000", sql)
        rows = self._benchmark_rows(sql, params)
        self.assertAlmostEqual(rows[0]["csi2000_daily_rate"], 0.1)
        self.assertAlmostEqual(rows[0]["week_cum_csi2000_rate"], 0.1)
        self.assertAlmostEqual(rows[1]["week_cum_csi2000_rate"], 0.21)
        self.assertIn("w.strat_daily_rate - w.csi2000_daily_rate", sql)
        self.assertIn("w.week_cum_strat_rate - w.week_cum_csi2000_rate", sql)

    @staticmethod
    def _benchmark_rows(sql, params):
        # Execute the actual bound CTE and weekly benchmark expression. SQLite's
        # DATE() substitutes for MySQL's CAST(... AS DATE).
        start = sql.index("csi2000 AS (")
        end = sql.index("\n),", start) + 2
        cte = re.sub(r"%\((\w+)\)s", r":\1", sql[start:end])
        cte = re.sub(r"CAST\((:\w+) AS DATE\)", r"DATE(\1)", cte)
        expression_start = sql.index("CAST(csi2000_close - FIRST_VALUE")
        expression_end = sql.index(" AS week_cum_csi2000_rate", expression_start)
        weekly = sql[expression_start:expression_end]
        with sqlite3.connect(":memory:") as connection:
            connection.row_factory = sqlite3.Row
            connection.create_function("WEEKOFYEAR", 1, lambda day: date.fromisoformat(day).isocalendar().week)
            rows = connection.execute(
                "WITH " + cte + ", combined AS ("
                "SELECT trade_date, close_price AS csi2000_close, pre_close AS csi2000_preclose, "
                "start_price AS csi2000_start_price, trade_date = :benchmark_open_date AS csi2000_uses_open, "
                "daily_rate AS csi2000_daily_rate FROM csi2000) "
                "SELECT *, " + weekly + " AS week_cum_csi2000_rate FROM combined "
                "WINDOW w AS (PARTITION BY WEEKOFYEAR(trade_date) ORDER BY trade_date "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY trade_date",
                {key: float(value) if isinstance(value, Decimal) else value for key, value in params.items()},
            ).fetchall()
        return [dict(row, net_value=100.0, previous_net_value=100.0) for row in rows]

    def test_live_account_uses_november_9_open_for_daily_weekly_and_period_returns(self) -> None:
        mysql = MagicMock(spec=MySqlSource)
        clickhouse = MagicMock(spec=ClickHouseClient)
        clickhouse.query.return_value = [
            {
                "trade_date": day, "close_price": close, "pre_close": previous,
                "open_price": opening, "daily_rate": close / previous - 1,
            }
            for day, close, previous, opening in (
                ("2026-11-06", 100.0, 80.0, 90.0),
                ("2026-11-09", 121.0, 100.0, 110.0),
                ("2026-11-10", 133.1, 121.0, 130.0),
                ("2026-11-16", 146.41, 133.1, 135.0),
            )
        ]
        for source, account, adjusted in (
            ("实盘", "8886569186", True),
            ("模拟盘", "8886569186", False),
            ("实盘", "8886569183", False),
        ):
            with self.subTest(source=source, account=account):
                query_returns(
                    mysql, clickhouse, source=source, account_id=account, trader_id="trader",
                    start_date="2026-11-06", end_date="2026-11-16", instrument_suffix=".BIGQMT",
                )
                rows = self._benchmark_rows(*mysql.query.call_args.args)
                self.assertAlmostEqual(rows[0]["csi2000_daily_rate"], 0.25)
                self.assertAlmostEqual(rows[1]["csi2000_daily_rate"], 0.1 if adjusted else 0.21)
                self.assertAlmostEqual(rows[1]["week_cum_csi2000_rate"], rows[1]["csi2000_daily_rate"])
                self.assertAlmostEqual(rows[2]["csi2000_daily_rate"], 0.1)
                self.assertAlmostEqual(rows[2]["week_cum_csi2000_rate"], 0.21 if adjusted else 0.331)
                self.assertAlmostEqual(rows[3]["week_cum_csi2000_rate"], 0.1)
                week = build_return_summary(rows[1:3])
                self.assertAlmostEqual(week["csi2000_daily_rate"], rows[2]["week_cum_csi2000_rate"])
                period = build_return_summary(rows)
                self.assertAlmostEqual(
                    period["csi2000_daily_rate"],
                    (1.25 * (1.1 if adjusted else 1.21) * 1.1 * 1.1) - 1,
                )

        clickhouse.query.return_value[1]["open_price"] = None
        query_returns(
            mysql, clickhouse, source="实盘", account_id="8886569186", trader_id="trader",
            start_date="2026-11-06", end_date="2026-11-16", instrument_suffix=".BIGQMT",
        )
        rows = self._benchmark_rows(*mysql.query.call_args.args)
        self.assertIsNone(rows[1]["csi2000_daily_rate"])
        self.assertIsNone(rows[2]["week_cum_csi2000_rate"])
        self.assertIsNone(build_return_summary(rows)["csi2000_daily_rate"])

    def test_missing_benchmark_keeps_strategy_query_without_snapshot_substitution(self) -> None:
        mysql = MagicMock(spec=MySqlSource)
        clickhouse = MagicMock(spec=ClickHouseClient)
        clickhouse.query.return_value = []
        mysql.query.return_value = [{"trade_date": "2026-11-20", "net_value": 100}]
        rows = query_returns(
            mysql, clickhouse, source="实盘", account_id="account", trader_id="trader",
            start_date="2026-11-20", end_date="2026-11-20", instrument_suffix=".BIGQMT",
        )
        self.assertEqual(rows, mysql.query.return_value)
        self.assertEqual(mysql.query.call_args.args[0], RETURNS_SQL)

    def test_realtime_query_uses_latest_observation_and_previous_trading_close(self) -> None:
        sql = csi2000_query("2026-11-20", "2026-11-20")
        self.assertIn("ricequant_index_daily", sql)
        self.assertIn("ricequant_index_minute_realtime", sql)
        self.assertIn("order_book_id = '932000.INDX'", sql)
        self.assertIn("argMax(tuple(close, prev_close, open)", sql)
        self.assertIn("if(isFinite(open_price) AND open_price > 0, open_price, NULL)", sql)
        self.assertIn("argMax(tuple(close), tuple(datetime, received_at, event_id))", sql)
        self.assertIn("trade_date NOT IN (SELECT trade_date FROM daily)", sql)
        self.assertIn("WHERE trade_date < toDate(now('Asia/Shanghai'))", sql)
        self.assertIn("AND datetime <= now64(3, 'Asia/Shanghai')", sql)
        self.assertIn("AND received_at <= now64(6, 'Asia/Shanghai')", sql)

    def test_invalid_dates_fail_before_database_queries(self) -> None:
        mysql = MagicMock(spec=MySqlSource)
        clickhouse = MagicMock(spec=ClickHouseClient)
        for start in ("2026-11-21", "2026-11-20' OR 1=1"):
            with self.subTest(start=start), self.assertRaises(ValueError):
                query_returns(
                    mysql, clickhouse, source="实盘", account_id="account", trader_id="trader",
                    start_date=start, end_date="2026-11-20", instrument_suffix=".BIGQMT",
                )
        mysql.query.assert_not_called()
        clickhouse.query.assert_not_called()

    def test_strategy_daily_rate_uses_previous_after_trading_net_value(self) -> None:
        self.assertIn(
            "r.return_amount / NULLIF(an.previous_net_value, 0)",
            RETURNS_SQL,
        )
        self.assertIn("market_value + cash + frozen_cash", RETURNS_SQL)
        self.assertNotIn("after_market_value - r.return_amount", RETURNS_SQL)

    def test_reports_exclude_deposit_before_computing_net_value_endpoints(self) -> None:
        canonical_sql = (
            Path(__file__).resolve().parents[1] / "scripts/weekly_slippage_return_report.sql"
        ).read_text()
        # Execute the actual asset CTEs in memory; these SQL operations are shared
        # by SQLite and MySQL, unlike the report's later risk/formatting functions.
        with sqlite3.connect(":memory:") as connection:
            connection.row_factory = sqlite3.Row
            connection.execute(
                "CREATE TABLE live_asset_snapshot (account_id TEXT, trader_id TEXT, trade_date TEXT, "
                "snapshot_type TEXT, market_value NUMERIC, cash NUMERIC, frozen_cash NUMERIC, total_asset NUMERIC)",
            )
            connection.executemany(
                "INSERT INTO live_asset_snapshot VALUES (?, ?, ?, 'after_trading', 0, ?, 0, ?)",
                [
                    (account_id, "trader", day, cash, cash + 100)
                    for account_id in ("8886569186", "other")
                    for day, cash in (
                        ("2026-11-17", 990000), ("2026-11-18", 1000000),
                        ("2026-11-19", 1160000), ("2026-11-20", 1165000),
                        ("2026-12-17", 1165000), ("2026-12-18", 1275000),
                        ("2026-12-21", 1280000),
                    )
                ],
            )
            for source_sql in (RETURNS_SQL, canonical_sql):
                start = source_sql.index("asset_nav_history AS (")
                end = source_sql.index("\n),", source_sql.index("asset_nav AS (")) + 2
                ctes = source_sql[start:end]
                ctes = re.sub(r"%\((\w+)\)s", r":\1", ctes)
                ctes = re.sub(r"@(\w+)", r":\1", ctes)
                sql = (
                    "WITH " + ctes + " SELECT * FROM asset_nav "
                    "WHERE trade_date BETWEEN :start_date AND :end_date ORDER BY trade_date"
                )
                for account_id in ("8886569186", "other"):
                    with self.subTest(web=source_sql == RETURNS_SQL, account_id=account_id):
                        params = {
                            "account_id": account_id, "trader_id": "trader",
                            "start_date": "2026-11-18", "end_date": "2026-11-20",
                        }
                        rows = [dict(row) for row in connection.execute(sql, params)]
                        expected = (
                            [(1000000, 990000), (1010000, 1000000), (1015000, 1010000)]
                            if account_id == "8886569186" else
                            [(1000000, 990000), (1160000, 1000000), (1165000, 1160000)]
                        )
                        self.assertEqual(
                            [(row["net_value"], row["previous_net_value"]) for row in rows], expected,
                        )
                        if source_sql == RETURNS_SQL:
                            self.assertEqual(RETURN_COLUMNS[:2], ["trade_date", "after_total_asset"])
                            self.assertEqual(
                                [row["after_total_asset"] for row in rows],
                                [1000100, 1010100, 1015100] if account_id == "8886569186"
                                else [1000100, 1160100, 1165100],
                            )
                        summary = build_return_summary(rows[1:])
                        self.assertIsNotNone(summary)
                        assert summary is not None
                        self.assertEqual(summary["return_amount"], 15000 if account_id == "8886569186" else 165000)
                        self.assertAlmostEqual(summary["strat_daily_rate"], 0.015 if account_id == "8886569186" else 0.165)

                        # A range starting after the deposit must also adjust its
                        # previous-day lookback, not just the displayed dates.
                        params["start_date"] = "2026-11-20"
                        rows = [dict(row) for row in connection.execute(sql, params)]
                        self.assertEqual(len(rows), 1)
                        self.assertEqual((rows[0]["net_value"], rows[0]["previous_net_value"]), expected[-1])

                        params.update(start_date="2026-12-18", end_date="2026-12-21")
                        rows = [dict(row) for row in connection.execute(sql, params)]
                        if account_id == "8886569186":
                            expected = [(1025000, 1015000), (1030000, 1025000)]
                        else:
                            expected = [(1275000, 1165000), (1280000, 1275000)]
                        self.assertEqual(
                            [(row["net_value"], row["previous_net_value"]) for row in rows], expected,
                        )
                        if source_sql == RETURNS_SQL:
                            self.assertEqual(
                                [row["after_total_asset"] for row in rows],
                                [1025100, 1030100] if account_id == "8886569186" else [1275100, 1280100],
                            )
                        summary = build_return_summary(rows)
                        self.assertIsNotNone(summary)
                        assert summary is not None
                        self.assertEqual(summary["return_amount"], 15000 if account_id == "8886569186" else 115000)

    def test_weekly_and_period_summary_use_net_value_endpoints(self) -> None:
        self.assertIn(
            "net_value - FIRST_VALUE(previous_net_value) OVER w",
            RETURNS_SQL,
        )

        rows = [
            {
                "net_value": Decimal("110"),
                "previous_net_value": Decimal("100"),
                "csi2000_close": Decimal("110"),
                "csi2000_start_price": Decimal("100"),
            },
            {
                "net_value": Decimal("121"),
                "previous_net_value": Decimal("110"),
                "csi2000_close": Decimal("121"),
                "csi2000_start_price": Decimal("110"),
            },
        ]
        summary = build_return_summary(rows)

        self.assertIsNotNone(summary)
        assert summary is not None
        self.assertEqual(Decimal("21"), summary["return_amount"])
        self.assertEqual(Decimal("0.21"), summary["strat_daily_rate"])
        self.assertEqual(Decimal("0.21"), summary["csi2000_daily_rate"])
        self.assertEqual(Decimal("0"), summary["excess_daily_rate"])
        self.assertEqual(Decimal("21"), summary["week_cum_return_amount"])

    def test_summary_values_are_json_numbers(self) -> None:
        summary = build_return_summary(
            [
                {
                    "net_value": Decimal("110"),
                    "previous_net_value": Decimal("100"),
                    "csi2000_close": Decimal("110"),
                    "csi2000_start_price": Decimal("100"),
                }
            ]
        )

        self.assertIsNotNone(summary)
        assert summary is not None
        serialized = jsonable_rows([summary])[0]
        self.assertEqual(0.1, serialized["strat_daily_rate"])
        self.assertEqual(10.0, serialized["return_amount"])

    def test_missing_period_endpoint_does_not_shorten_benchmark_range(self) -> None:
        complete = {
            "net_value": Decimal("110"), "previous_net_value": Decimal("100"),
            "csi2000_close": Decimal("110"), "csi2000_start_price": Decimal("100"),
        }
        missing = {"net_value": Decimal("110"), "previous_net_value": Decimal("100")}
        for rows in ([complete, missing], [missing, complete]):
            summary = build_return_summary(rows)
            self.assertEqual(summary["strat_daily_rate"], Decimal("0.1"))
            self.assertIsNone(summary["csi2000_daily_rate"])
            self.assertIsNone(summary["excess_daily_rate"])


if __name__ == "__main__":
    unittest.main()
