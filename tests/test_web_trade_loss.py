from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from fastapi import HTTPException

from web.app import auction_trade_loss, list_dates, realtime_trade_loss, snapshot_trade_loss
from web.trade_loss_report import (
    build_minute_trade_loss,
    build_trade_book,
    minute_loss_query,
    query_auction_trade_loss,
    query_minute_trade_loss,
)


TARGETS = [
    {"stock_code": "000001.SZ", "target_qty": 100, "current_qty": 100, "target_version": "v1"},
    {"stock_code": "600000.SH", "target_qty": 100, "current_qty": 100, "target_version": "v1"},
    {"stock_code": "300001.SZ", "target_qty": 100, "current_qty": 100, "target_version": "v1"},
]
POSITIONS = [
    {"stock_code": "600000.SH", "volume": 200},
    {"stock_code": "300001.SZ", "volume": 100},
    # Stop-loss exit intentionally absent from the target portfolio.
    {"stock_code": "300002.SZ", "volume": 50},
]
MINUTES = [
    {"order_book_id": symbol, "ts": f"2026-11-13 {minute}", "open": opening, "close": close}
    for minute, prices in (
        ("09:31:00.000", [("000001.XSHE", 10, 11), ("600000.XSHG", 20, 18), ("300002.XSHE", 30, 27)]),
        ("09:32:00.000", [("000001.XSHE", 11, 9), ("600000.XSHG", 18, 22), ("300002.XSHE", 27, 33)]),
    )
    for symbol, opening, close in prices
]


class FakeMySql:
    def __init__(self, targets=None, positions=None, assets=None, fills=None, orders=None):
        self.targets = TARGETS if targets is None else targets
        self.positions = POSITIONS if positions is None else positions
        self.assets = [] if assets is None else assets
        self.fills = [] if fills is None else fills
        self.orders = [] if orders is None else orders
        self.calls = []
        self.plans = [{
            "request_id": "p1", "target_version": "v1", "updated_at": "2026-11-13 09:24:30",
            "payload": json.dumps({
                "inputs": {"context": {"stage": "opening_auction"}},
                "quantities": {row["stock_code"] + ".BIGQMT": row["target_qty"] for row in self.targets},
            }),
        }] if self.targets else []

    def query(self, sql, params):
        self.calls.append((sql, params))
        if "FROM live_target_plan" in sql:
            return self.plans
        if "FROM live_position_snapshot" in sql:
            return self.positions
        if "FROM live_asset_snapshot" in sql:
            return self.assets
        if "FROM live_trade_realtime" in sql:
            return self.fills
        if "FROM live_order_realtime" in sql:
            return self.orders
        raise AssertionError(sql)


class FakeClickHouse:
    def __init__(self, minutes=None, *, next_day=None, next_open=None):
        self.minutes = MINUTES if minutes is None else minutes
        self.next_day = next_day
        self.next_open = [] if next_open is None else next_open
        self.calls = []

    def query(self, sql):
        self.calls.append(sql)
        if "FROM dwd_trade_calendar" in sql:
            return [{"trade_date": self.next_day}] if self.next_day else []
        if "LIMIT 1 BY order_book_id" in sql:
            return self.next_open
        return self.minutes


def query_report(mysql, clickhouse, **kwargs):
    return query_minute_trade_loss(
        mysql, clickhouse, account="A1", trader="T1", trading_date="2026-11-13", **kwargs,
    )


def execution_fill(trade_id, code, side, quantity, price, timestamp, *, origin="realtime"):
    return {
        "origin": origin, "trade_id": trade_id, "stock_code": code, "side": side,
        "quantity": quantity, "price": price,
        "trade_time": f"2026-11-13 {timestamp}" if timestamp else None,
    }


@pytest.fixture
def auction_range_mysql():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function("JSON_UNQUOTE", 1, lambda value: value)
        connection.executescript("""
            CREATE TABLE live_target_plan (
                id INTEGER, trade_date TEXT, updated_at TEXT, account_id TEXT, trader_id TEXT,
                status TEXT, request_id TEXT, target_version TEXT, payload TEXT
            );
            CREATE TABLE live_position_snapshot (
                trade_date TEXT, account_id TEXT, trader_id TEXT, snapshot_type TEXT, status TEXT,
                stock_code TEXT, volume INTEGER
            );
            CREATE TABLE live_asset_snapshot (
                trade_date TEXT, account_id TEXT, trader_id TEXT, snapshot_type TEXT, status TEXT,
                market_value INTEGER
            );
        """)
        plans = [
            (50, "2026-11-13", "09:22:00", "A1", "T1", "committed", "older", "opening_auction", 400),
            (2, "2026-11-13", "09:23:00", "A1", "T1", "committed", "lower-id", "opening_auction", 200),
            (3, "2026-11-13", "09:23:00", "A1", "T1", "committed", "chosen", "opening_auction", 100),
            (4, "2026-11-13", "09:24:00", "A1", "T1", "failed", "failed", "opening_auction", 500),
            (5, "2026-11-13", "11:00:00", "A1", "T1", "committed", "continuous", "continuous", 600),
            (6, "2026-11-13", "09:24:00", "A2", "T1", "committed", "other-account", "opening_auction", 700),
            (7, "2026-11-13", "09:24:00", "A1", "T2", "committed", "other-trader", "opening_auction", 800),
            (8, "2026-11-16", "09:23:00", "A1", "T1", "committed", "exit", "opening_auction", 0),
            (9, "2026-11-17", "09:23:00", "A1", "T1", "committed", "reused", "pre_open", 100),
            (10, "2026-11-18", "09:23:00", "A1", "T1", "committed", "no-snapshot", "opening_auction", 100),
            (11, "2026-11-19", "09:23:00", "A1", "T1", "committed", "no-trades", "opening_auction", 0),
            (12, "2026-11-20", "09:23:00", "A1", "T1", "committed", "no-bars", "opening_auction", 100),
        ]
        connection.executemany("INSERT INTO live_target_plan VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", [
            (row_id, day, f"{day} {updated_at}", account, trader, status, request_id, request_id,
             json.dumps({"inputs": {"context": {"stage": stage}},
                         "quantities": {"000001.SZ.BIGQMT": quantity} if quantity else {}}))
            for row_id, day, updated_at, account, trader, status, request_id, stage, quantity in plans
        ])
        connection.executemany("INSERT INTO live_position_snapshot VALUES (?, ?, ?, ?, ?, ?, ?)", [
            ("2026-11-13", "A1", "T1", "after_trading", "ok", "000001.SZ", 100),
            ("2026-11-16", "A1", "T1", "before_auction", "ok", "000001.SZ", 200),
            ("2026-11-16", "A1", "T1", "before_auction", "ok", "600000.SH", 100),
            ("2026-11-18", "A1", "T1", "before_auction", "failed", "000001.SZ", 100),
        ])
        connection.executemany("INSERT INTO live_asset_snapshot VALUES (?, ?, ?, ?, ?, ?)", [
            (day, "A1", "T1", "before_auction", "ok", market_value)
            for day, market_value in (("2026-11-13", 0), ("2026-11-18", 1000), ("2026-11-19", 0), ("2026-11-20", 0))
        ])

        class AuctionRangeMySql:
            def query(self, sql, params):
                if "FROM live_trade_realtime" in sql:
                    if params["trade_date"] == "2026-11-13":
                        return [
                            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00"),
                            execution_fill("before", "000001.SZ", "BUY", 10, 10, "10:59:00"),
                            execution_fill("after", "000001.SZ", "BUY", 40, 10, "11:00:00"),
                        ]
                    return [{**execution_fill("auction", "000001.SZ", "SELL", 50, 11, "09:25:00"),
                             "trade_time": "2026-11-16 09:25:00"}]
                if "FROM live_order_realtime" in sql:
                    day = params["trade_date"]
                    buys = day == "2026-11-13"
                    return [{"origin": "local", "client_order_id": "auction", "venue_order_id": "auction",
                             "stock_code": "000001.SZ", "side": "BUY" if buys else "SELL",
                             "quantity": 60 if buys else 50, "target_version": "chosen" if buys else "exit",
                             "sent_at": f"{day} 09:24:00"}]
                for name in params:
                    sql = sql.replace(f"%({name})s", f":{name}")
                values = {key: value.isoformat() if isinstance(value, date) else value
                          for key, value in params.items()}
                return [dict(row) for row in connection.execute(sql, values)]

        yield AuctionRangeMySql()


class AuctionRangeClickHouse:
    def __init__(self, *, next_open_available=True):
        self.calls = []
        self.next_open_available = next_open_available

    def query(self, sql):
        self.calls.append(sql)
        if "FROM dwd_trade_calendar" in sql:
            assert "exchange = 'SSE' AND is_open = 1" in sql
            calendar = ("2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20")
            if "UNION ALL" in sql:
                start, end, _ = re.findall(r"toDate\('(\d{4}-\d{2}-\d{2})'\)", sql)
                within = [day for day in calendar if start <= day <= end]
            else:
                end, = re.findall(r"toDate\('(\d{4}-\d{2}-\d{2})'\)", sql)
                within = []
            return [{"trade_date": day} for day in within + [day for day in calendar if day > end][:1]]

        assert "FROM ricequant_stock_minute\n" in sql
        bars = [
            ("2026-11-13", "09:31", "000001.XSHE", 10, 10.1),
            ("2026-11-13", "09:32", "000001.XSHE", 10.1, 10),
            ("2026-11-16", "09:31", "000001.XSHE", 11, 11.3),
            ("2026-11-16", "09:31", "600000.XSHG", 10, 10),
            ("2026-11-16", "09:32", "000001.XSHE", 10.3, 9),
        ]
        if "LIMIT 1 BY order_book_id" in sql:
            if not self.next_open_available:
                return []
            opening_bars = [bar for bar in bars if bar[1] == "09:31"]
            opening_bars.append(("2026-11-17", "09:31", "000001.XSHE", 12, 12))
            return [{"order_book_id": symbol, "open": opening}
                    for day, _, symbol, opening, _ in opening_bars if f"'{day}'" in sql and f"'{symbol}'" in sql]
        return [
            {"ts": f"{day} {minute}:00", "order_book_id": symbol, "open": opening, "close": close}
            for day, minute, symbol, opening, close in bars if f"'{day}'" in sql and f"'{symbol}'" in sql
        ]


def test_auction_range_uses_only_committed_auction_plans_and_complete_minute_samples(auction_range_mysql):
    clickhouse = AuctionRangeClickHouse()
    result = query_auction_trade_loss(auction_range_mysql, clickhouse, account="A1", trader="T1",
                                      start=date(2026, 11, 13), end=date(2026, 11, 20))

    days = {day["trade_date"]: day for day in result["days"]}
    assert days["2026-11-13"]["request_id"] == "chosen"
    assert [(day["status"], day["valid_minutes"]) for day in days.values()] == [
        ("ok", 2), ("ok", 1), ("missing_auction_plan", 0), ("missing_preopen_positions", 0),
        ("no_trades", 0), ("missing_minutes", 0),
    ]
    points = {point["minute"]: point for point in result["points"]}
    assert points["09:31"]["series"]["plan"] == {
        "valid_days": 2, "loss_bps_denominator": 2100, "loss_bps": pytest.approx(-50 / 2100 * 10_000),
    }
    assert points["09:31"]["series"]["pending_loss"] == {
        "valid_days": 2, "loss_bps_denominator": 1625, "loss_bps": pytest.approx(-39 / 1625 * 10_000),
    }
    assert points["09:32"]["series"]["plan"] == {"valid_days": 1, "loss_bps_denominator": 500, "loss_bps": 0}
    assert points["09:32"]["series"]["delayed_loss"] == {
        "valid_days": 2, "loss_bps_denominator": 475, "loss_bps": pytest.approx(100 / 475 * 10_000),
    }
    assert points["09:33"]["series"]["plan"] == {"valid_days": 0, "loss_bps_denominator": 0, "loss_bps": None}
    assert "12:00" not in points
    assert result["points"][-1]["minute"] == "next_open"
    assert points["next_open"]["series"]["plan"] == {"valid_days": 1, "loss_bps_denominator": 500, "loss_bps": 2000}
    assert points["next_open"]["series"]["delayed_loss"] == {"valid_days": 2, "loss_bps_denominator": 525, "loss_bps": 0}
    assert len(clickhouse.calls) == 6


def test_auction_range_single_day_matches_snapshot_with_same_request(auction_range_mysql):
    day = date(2026, 11, 13)
    clickhouse = AuctionRangeClickHouse()
    result = query_auction_trade_loss(auction_range_mysql, clickhouse, account="A1", trader="T1", start=day, end=day)
    single = query_minute_trade_loss(auction_range_mysql, clickhouse, account="A1", trader="T1",
                                     trading_date=day.isoformat(), request_id="chosen", historical=True,
                                     include_execution=True)
    points = {point["minute"]: point["series"] for point in result["points"]}
    assert len(result["days"]) == 1
    for point in single["points"]:
        key = "next_open" if point.get("kind") == "next_open" else point["ts"][11:16]
        aggregate = points[key]
        expected = {"plan": point["loss_bps"]}
        for group, fields in (("execution", ("delayed_loss", "pending_loss")),
                              ("auction", ("submitted", "not_submitted", "filled", "remaining"))):
            expected.update({field: point[group][f"{field}_bps"] for field in fields})
        assert set(aggregate) == set(expected)
        for field, bps in expected.items():
            assert aggregate[field]["loss_bps"] == pytest.approx(bps)
    assert points["next_open"]["delayed_loss"]["loss_bps_denominator"] == 250


def test_auction_range_keeps_gaps_for_unavailable_next_open_and_zero_quantity(auction_range_mysql):
    day = date(2026, 11, 13)
    clickhouse = AuctionRangeClickHouse(next_open_available=False)
    read = auction_range_mysql.query
    with patch.object(auction_range_mysql, "query", side_effect=lambda sql, params:
                      [] if "FROM live_trade_realtime" in sql else read(sql, params)):
        result = query_auction_trade_loss(auction_range_mysql, clickhouse, account="A1", trader="T1", start=day, end=day)

    points = {point["minute"]: point["series"] for point in result["points"]}
    blank = {"valid_days": 0, "loss_bps_denominator": 0, "loss_bps": None}
    assert points["09:31"]["delayed_loss"] == points["09:31"]["filled"] == blank
    assert points["09:31"]["pending_loss"] == points["09:31"]["plan"]
    assert all(sample == blank for sample in points["next_open"].values())
    assert result["days"][0]["valid_minutes"] == 2


def test_auction_range_endpoint_handles_empty_and_inverted_ranges():
    class NoTradingDays:
        def query(self, sql):
            assert "dwd_trade_calendar" in sql
            return []

    class DashboardData:
        clickhouse = NoTradingDays()

        def mysql(self, source):
            assert source == "simulation"
            return self

    day = date(2026, 11, 14)
    result = auction_trade_loss("simulation", "A1", "T1", day, day, DashboardData())
    assert result == {"start": "2026-11-14", "end": "2026-11-14", "days": [], "points": []}
    with pytest.raises(HTTPException) as exc_info:
        auction_trade_loss("simulation", "A1", "T1", date(2026, 11, 15), day, DashboardData())
    assert exc_info.value.status_code == 422


def test_fixed_book_includes_stop_loss_exits_and_ignores_completed_live_quantities():
    book = build_trade_book(TARGETS, POSITIONS)

    assert book == [
        {"stock_code": "000001.SZ", "side": "BUY", "preopen_qty": 0, "target_qty": 100, "trade_qty": 100},
        {"stock_code": "300002.SZ", "side": "SELL", "preopen_qty": 50, "target_qty": 0, "trade_qty": 50},
        {"stock_code": "600000.SH", "side": "SELL", "preopen_qty": 200, "target_qty": 100, "trade_qty": 100},
    ]
    # All live current_qty values already equal target_qty, but the preopen
    # rebalance remains unchanged after execution has completed.
    changed = [{**row, "current_qty": 9999} for row in TARGETS]
    assert build_trade_book(changed, POSITIONS) == book


def test_minute_close_loss_uses_fixed_open_gross_notional_and_side_sign():
    book = build_trade_book(TARGETS, POSITIONS)
    result = build_minute_trade_loss(book, list(reversed(MINUTES)))

    assert result["open_amount"] == 4500.0
    assert result["buy_count"] == 1
    assert result["sell_count"] == 2
    assert result["missing_open_stock_codes"] == []
    first, second = result["points"]
    assert first["buy_loss_amount"] == 100.0
    assert first["sell_loss_amount"] == 350.0
    assert first["loss_amount"] == 450.0
    assert first["loss_bps"] == 1000.0
    assert second["loss_amount"] == -450.0
    assert second["loss_bps"] == -1000.0


def test_execution_reprices_only_fills_through_each_minute_and_keeps_fixed_denominator():
    mysql = FakeMySql(fills=[
        execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00"),
        execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00", origin="broker"),
        execution_fill("exit", "300002.SZ", "SELL", 50, 29, "09:30:40", origin="broker"),
        execution_fill("partial", "000001.SZ", "BUY", 60, 9.5, "09:31:15"),
        execution_fill("final", "600000.SH", "SELL", 100, 21, "09:32:00"),
    ])
    result = query_report(mysql, FakeClickHouse(), include_execution=True)
    first, second = result["points"]
    assert result["open_amount"] == 4500
    assert result["execution"] == {
        "start": "2026-11-13 09:24:30", "end": None,
        "incomplete_fill_count": 0, "unpriced_fill_count": 0,
    }
    assert result["loss_bps_denominator"] == 2250
    assert first["loss_bps"] == 2000
    assert first["execution"] == pytest.approx({
        "delayed_loss_amount": 190, "delayed_loss_open_amount": 1900,
        "delayed_loss_bps_denominator": 950, "delayed_loss_bps": 190 / 950 * 10000,
        "pending_loss_amount": 260, "pending_loss_open_amount": 2600,
        "pending_loss_bps_denominator": 1300, "pending_loss_bps": 260 / 1300 * 10000,
        "actual_loss_amount": 50, "actual_loss_open_amount": 1900,
        "actual_loss_bps_denominator": 950, "actual_loss_bps": 50 / 950 * 10000,
        "delay_cost_amount": 140, "delay_cost_open_amount": 1900,
        "delay_cost_bps_denominator": 950, "delay_cost_bps": 140 / 950 * 10000,
    })
    assert second["execution"]["delayed_loss_bps"] == second["loss_bps"]
    assert second["execution"]["pending_loss_bps"] is None
    assert second["execution"]["pending_loss_amount"] == 0
    assert second["execution"]["pending_loss_open_amount"] == 0
    assert second["execution"]["actual_loss_amount"] == -80
    assert second["execution"]["delay_cost_amount"] == -370
    assert all(point["execution"]["pending_loss_amount"] + point["execution"]["delayed_loss_amount"]
               == pytest.approx(point["loss_amount"]) for point in result["points"])
    assert sum(stock["points"][0]["weighted_loss_bps"] for stock in result["stock_series"]) == first["loss_bps"]


def test_auction_splits_planned_quantities_and_uses_each_legs_own_open_amount():
    def order(client, venue, code, side, qty, *, origin="local", version="v1", at="09:24:59"):
        return {
            "origin": origin, "client_order_id": client, "venue_order_id": venue,
            "stock_code": code, "side": side, "quantity": qty,
            "target_version": version, "sent_at": f"2026-11-13 {at}",
        }

    mysql = FakeMySql(
        orders=[
            order("partial", "A", "000001.SZ", "BUY", 60),
            order("", "A", "000001.SZ", "BUY", 60, origin="broker", version=None),
            order("rejected", None, "600000.SH", "SELL", 70),
            order("resubmitted", None, "600000.SH", "SELL", 70),
            order("old-plan", None, "300002.SZ", "SELL", 50, version="old"),
            order("continuous", None, "300002.SZ", "SELL", 50, at="09:30:00"),
        ],
        fills=[
            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00"),
            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00", origin="broker"),
            execution_fill("continuous", "300002.SZ", "SELL", 50, 29, "09:30:40", origin="broker"),
        ],
    )
    report = query_report(mysql, FakeClickHouse(), include_execution=True, include_latest_tables=True)
    assert report["auction"] == {"incomplete_orders": False, "incomplete_fills": False}
    first, second = report["points"]
    assert first["auction"] == pytest.approx({
        "submitted_open_amount": 2600, "submitted_amount": 260, "submitted_bps": 2000, "submitted_bps_denominator": 1300,
        "not_submitted_open_amount": 1900, "not_submitted_amount": 190, "not_submitted_bps": 2000,
        "not_submitted_bps_denominator": 950,
        "filled_open_amount": 400, "filled_amount": 40, "filled_bps": 2000, "filled_bps_denominator": 200,
        "remaining_open_amount": 4100, "remaining_amount": 410, "remaining_bps": 2000, "remaining_bps_denominator": 2050,
    })
    assert second["auction"]["remaining_open_amount"] == 4100
    assert second["auction"]["remaining_amount"] == -410
    assert second["execution"]["pending_loss_open_amount"] == 2600
    tables = report["latest_tables"]
    assert set(tables) == {"plan", "delayed_loss", "pending_loss", "submitted", "not_submitted", "filled", "remaining"}
    for field, table in tables.items():
        assert table["ts"] == second["ts"]
        assert all("loss_bps" not in row for row in table["rows"])
        assert table["summary"]["open_amount"] == sum(row["open_amount"] for row in table["rows"])
        assert table["summary"]["current_amount"] == sum(row["current_amount"] for row in table["rows"])
        curve = second if field == "plan" else second["execution"] if field.endswith("_loss") else second["auction"]
        assert table["summary"]["loss_bps"] == curve["loss_bps" if field == "plan" else f"{field}_bps"]
        assert table["summary"]["loss_amount"] == curve["loss_amount" if field == "plan" else f"{field}_amount"]


def test_auction_submission_query_counts_sent_rejections_and_skips_unsent_or_synthetic_orders():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function("JSON_UNQUOTE", 1, lambda value: value)
        connection.create_function("SUBSTRING_INDEX", 3, lambda value, sep, count: sep.join(value.split(sep)[:count]))
        for table in ("live_order_realtime", "live_order"):
            connection.execute(f"""
                CREATE TABLE {table} (
                    account_id TEXT, trader_id TEXT, trade_date TEXT, client_order_id TEXT, venue_order_id TEXT,
                    stock_code TEXT, instrument_id TEXT, side TEXT, quantity INT, target_version TEXT,
                    order_time TEXT, submitted_at TEXT
                )
            """)
        connection.executescript("""
            CREATE TABLE live_order_event (
                account_id TEXT, trader_id TEXT, trade_date TEXT, client_order_id TEXT,
                event_type TEXT, reconciliation INT
            );
            CREATE TABLE live_order_decision (
                account_id TEXT, trader_id TEXT, trade_date TEXT, client_order_id TEXT,
                decision_type TEXT, decision_time TEXT, context TEXT
            );
        """)
        scope = ("A1", "T1", "2026-11-13")
        connection.executemany(
            "INSERT INTO live_order_realtime VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            [(*scope, order, None, "000001.SZ", "000001.SZ.BIGQMT", "buy", 20, "v1",
              None, "2026-11-13 09:25:01") for order in ("sent", "unsent", "synthetic")],
        )
        connection.execute(
            "INSERT INTO live_order VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (*scope, "broker-only", "broker-id", None, "000001.SZ.BIGQMT", "buy", 30, None,
             "2026-11-13 09:24:58", None),
        )
        connection.executemany(
            "INSERT INTO live_order_event VALUES (?,?,?,?,?,?)",
            [(*scope, "sent", "OrderSubmitted", False), (*scope, "sent", "OrderRejected", False),
             (*scope, "unsent", "OrderInitialized", False), (*scope, "synthetic", "OrderSubmitted", True)],
        )
        connection.executemany(
            "INSERT INTO live_order_decision VALUES (?,?,?,?,?,?,?)",
            [(*scope, order, "SUBMIT_REQUESTED", "2026-11-13 09:24:59.500000", '{"execution_phase":"opening_auction"}')
             for order in ("sent", "unsent", "synthetic")],
        )

        class SqliteOrderReader(FakeMySql):
            def query(self, sql, params):
                if "FROM live_order_realtime" not in sql:
                    return super().query(sql, params)
                sql = sql.replace("IN %(stock_codes)s", "IN (:stock_code)")
                sql = re.sub(r"%\((\w+)\)s", r":\1", sql)
                assert params["stock_codes"] == ("000001.SZ",)
                return [dict(row) for row in connection.execute(sql, {**params, "stock_code": "000001.SZ"})]

        reader = SqliteOrderReader(targets=TARGETS[:1], positions=[], assets=[{"market_value": 0}])
        minutes = [row for row in MINUTES if row["order_book_id"] == "000001.XSHE"]
        report = query_report(reader, FakeClickHouse(minutes), include_execution=True)
        first = report["points"][0]["auction"]
        assert first["submitted_open_amount"] == 500
        assert first["not_submitted_open_amount"] == 500
        assert first["filled_bps"] is None


def test_execution_query_includes_broker_fills_and_excludes_reconciliation_only_rows():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function("SUBSTRING_INDEX", 3, lambda value, sep, count: sep.join(value.split(sep)[:count]))
        for table in ("live_trade", "live_trade_realtime"):
            connection.execute(f"""
                CREATE TABLE {table} (
                    account_id TEXT, trader_id TEXT, trade_date TEXT, trade_id TEXT, client_order_id TEXT,
                    stock_code TEXT, instrument_id TEXT, side TEXT, quantity INT, price NUMERIC, trade_time TEXT
                )
            """)
        connection.execute("""
            CREATE TABLE live_order_event (
                account_id TEXT, trader_id TEXT, trade_date TEXT, trade_id TEXT, client_order_id TEXT,
                event_type TEXT, reconciliation INT, broker_time_kind TEXT, broker_event_time TEXT
            )
        """)
        trade_rows = [
            (account, trader, day, trade_id, trade_id, None, "000001.SZ.BIGQMT",
             "buy", quantity, 10, "2026-11-13 09:31:00")
            for account, trader, day, trade_id, quantity in [
                ("A1", "T1", "2026-11-13", "actual", 40),
                ("A1", "T1", "2026-11-13", "synthetic", 60),
                ("A1", "T1", "2026-11-13", "broker-only", 10),
                ("A2", "T1", "2026-11-13", "other-account", 100),
                ("A1", "T2", "2026-11-13", "other-trader", 100),
                ("A1", "T1", "2026-11-12", "other-day", 100),
            ]
        ]
        connection.executemany("INSERT INTO live_trade_realtime VALUES (?,?,?,?,?,?,?,?,?,?,?)", trade_rows[:2])
        connection.executemany("INSERT INTO live_trade VALUES (?,?,?,?,?,?,?,?,?,?,?)", trade_rows[:1] + trade_rows[2:])
        connection.executemany(
            "INSERT INTO live_order_event VALUES (?,?,?,?,?,?,?,?,?)",
            [("A1", "T1", "2026-11-13", trade_id, trade_id,
              "OrderFilled", reconciliation, "trade_time", timestamp)
             for trade_id, reconciliation, timestamp in [
                 ("synthetic", True, "2026-11-13 09:30:00"),
                 ("actual", True, "2026-11-13 09:30:00"),
                 ("actual", False, "2026-11-13 09:31:00.125"),
             ]],
        )

        class SqliteFillReader(FakeMySql):
            def query(self, sql, params):
                if "FROM live_trade_realtime" not in sql:
                    return super().query(sql, params)
                symbols = ", ".join(f":stock_{index}" for index, _ in enumerate(params["stock_codes"]))
                sql = sql.replace("IN %(stock_codes)s", f"IN ({symbols})")
                sql = re.sub(r"%\((\w+)\)s", r":\1", sql)
                bindings = {f"stock_{index}": code for index, code in enumerate(params["stock_codes"])}
                return [dict(row) for row in connection.execute(sql, {**params, **bindings})]

        result = query_report(SqliteFillReader(), FakeClickHouse(), include_execution=True)
        first, second = result["points"]
        assert first["execution"]["delayed_loss_amount"] == 10
        assert second["execution"]["delayed_loss_amount"] == -50


@pytest.mark.parametrize("historical", [False, True])
def test_execution_assigns_fills_to_the_active_plan_at_subsecond_boundaries(historical):
    mysql = FakeMySql(
        targets=TARGETS[:1], positions=[], assets=[{"market_value": 0}],
        fills=[
            execution_fill("early", "000001.SZ", "BUY", 40, 10, "09:35:00"),
            execution_fill("before", "000001.SZ", "BUY", 10, 11, "13:30:30.100000"),
            execution_fill("boundary", "000001.SZ", "BUY", 25, 11, "13:30:30.500000"),
        ],
    )
    mysql.plans.insert(0, {
        "request_id": "afternoon", "target_version": "v2", "updated_at": "2026-11-13 13:30:30.500000",
        "payload": {
            "inputs": {"context": {"stage": "continuous"}, "actual_holdings": {"000001.SZ.BIGQMT": 50}},
            "quantities": {"000001.SZ.BIGQMT": 100},
        },
    })
    minutes = [
        {"order_book_id": "000001.XSHE", "ts": f"2026-11-13 {timestamp}", "open": 10, "close": 12}
        for timestamp in ("09:31:00", "09:35:00", "13:30:00", "13:31:00")
    ]
    clickhouse = FakeClickHouse(minutes, next_day="2026-11-16", next_open=[
        {"order_book_id": "000001.XSHE", "open": 13},
    ])
    morning = query_report(mysql, clickhouse, request_id="p1", include_execution=True, historical=historical)
    morning_points = {point["ts"][11:16]: point for point in morning["points"]}
    assert morning["execution"]["end"] == "2026-11-13 13:30:30.500000"
    assert morning_points["09:31"]["execution"]["delayed_loss_bps"] is None
    assert morning_points["09:31"]["execution"]["delayed_loss_open_amount"] == 0
    assert morning_points["09:31"]["execution"]["pending_loss_bps"] == morning_points["09:31"]["loss_bps"]
    assert morning_points["13:30"]["execution"]["delayed_loss_amount"] == 80
    assert "execution" not in morning_points["13:31"]
    if historical:
        next_open = morning["points"][-1]
        assert next_open["kind"] == "next_open"
        assert next_open["execution"]["delayed_loss_amount"] == 150
        assert next_open["execution"]["pending_loss_amount"] == 150
    else:
        assert "kind" not in morning["points"][-1]

    afternoon = query_report(mysql, FakeClickHouse(minutes), include_execution=True, historical=historical)
    afternoon_points = {point["ts"][11:16]: point for point in afternoon["points"]}
    assert "execution" not in afternoon_points["13:30"]
    assert "auction" not in afternoon
    assert afternoon_points["13:31"]["execution"]["delayed_loss_amount"] == 50
    assert afternoon_points["13:31"]["execution"]["pending_loss_amount"] == 50
    assert afternoon_points["13:31"]["execution"]["actual_loss_amount"] == 25


def test_utc_execution_archives_and_minute_offsets_use_shanghai_planning_boundaries():
    mysql = FakeMySql(
        targets=TARGETS[:1], positions=[], assets=[{"market_value": 0}],
        orders=[{
            "origin": "local", "client_order_id": "auction", "venue_order_id": "venue",
            "stock_code": "000001.SZ", "side": "BUY", "quantity": 40,
            "target_version": "v1", "sent_at": "2026-11-13 01:24:59",
        }],
        fills=[
            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "01:25:00"),
            execution_fill("before", "000001.SZ", "BUY", 10, 10, "05:30:29"),
            execution_fill("after", "000001.SZ", "BUY", 25, 11, "05:30:32"),
        ],
    )
    morning_payload = json.loads(mysql.plans[0]["payload"])
    mysql.plans[0]["payload"] = {**morning_payload, "execution_timezone": "UTC"}
    mysql.plans.insert(0, {
        "request_id": "afternoon", "target_version": "v2", "updated_at": "2026-11-13 13:30:30",
        "payload": {
            "execution_timezone": "UTC",
            "inputs": {"context": {"stage": "continuous"}, "actual_holdings": {"000001.SZ.BIGQMT": 50}},
            "quantities": {"000001.SZ.BIGQMT": 100},
        },
    })
    minutes = [
        {"order_book_id": "000001.XSHE", "ts": f"2026-11-13 {timestamp}+00:00", "open": 10, "close": 12}
        for timestamp in ("01:31:00", "05:30:00", "05:31:00")
    ]
    morning = query_report(mysql, FakeClickHouse(minutes), request_id="p1", include_execution=True)
    first, last = morning["points"][0], morning["points"][-1]
    assert first["ts"] == "2026-11-13 09:31:00.000"
    assert first["auction"]["submitted_open_amount"] == 400
    assert first["auction"]["filled_open_amount"] == 400
    assert "execution" not in last
    afternoon = query_report(mysql, FakeClickHouse(minutes), include_execution=True)
    assert afternoon["points"][-1]["execution"]["delayed_loss_open_amount"] == 250
    assert afternoon["points"][-1]["execution"]["pending_loss_open_amount"] == 250


def test_execution_missing_close_only_gaps_the_exposed_leg_and_missing_fill_price_only_gaps_actual():
    mysql = FakeMySql(fills=[execution_fill("filled", "000001.SZ", "BUY", 100, None, "09:31:00")])
    minutes = [bar for bar in MINUTES if not (bar["order_book_id"] == "000001.XSHE" and "09:32" in bar["ts"])]
    result = query_report(mysql, FakeClickHouse(minutes), include_execution=True)
    first, second = result["points"]
    assert result["execution"]["unpriced_fill_count"] == 1
    assert first["execution"]["delayed_loss_amount"] == 100
    assert first["execution"]["actual_loss_amount"] is None
    assert first["execution"]["delay_cost_amount"] is None
    assert second["execution"]["delayed_loss_amount"] is None
    assert second["execution"]["pending_loss_amount"] == -350


def test_pending_loss_bp_uses_its_own_open_notional_even_when_a_completed_stock_lacks_an_open():
    mysql = FakeMySql(
        targets=[
            {"stock_code": "000001.SZ", "target_qty": 10000},
            {"stock_code": "600000.SH", "target_qty": 50},
        ],
        positions=[], assets=[{"market_value": 0}],
        fills=[execution_fill("bought", "600000.SH", "BUY", 50, 20, "09:25:00")],
    )
    result = query_report(mysql, FakeClickHouse([
        {"order_book_id": "000001.XSHE", "ts": "2026-11-13 09:31:00", "open": 10, "close": 10.1},
        {"order_book_id": "000001.XSHE", "ts": "2026-11-13 09:32:00", "open": 10.1, "close": 9.9},
    ]), include_execution=True)
    first, second = result["points"]
    assert first["loss_bps"] is None
    assert first["execution"]["delayed_loss_bps"] is None
    assert first["execution"]["pending_loss_open_amount"] == 100000
    assert first["execution"]["pending_loss_amount"] == 1000
    assert first["execution"]["pending_loss_bps_denominator"] == 50000
    assert first["execution"]["pending_loss_bps"] == 200
    assert second["execution"]["pending_loss_bps"] == -200


@pytest.mark.parametrize(("quantity", "timestamp", "priced_minutes"), [(None, "09:32:00", 1), (100, None, 0)])
def test_incomplete_fills_do_not_turn_into_unfilled_orders(quantity, timestamp, priced_minutes):
    mysql = FakeMySql(fills=[execution_fill("unknown", "000001.SZ", "BUY", quantity, 10, timestamp)])
    result = query_report(mysql, FakeClickHouse(), include_execution=True)
    assert result["execution"]["incomplete_fill_count"] == 1
    assert result["points"][0]["loss_bps"] == 2000
    assert sum("execution" in point for point in result["points"]) == priced_minutes


def test_missing_minute_never_drops_a_stock_or_changes_denominator():
    minutes = [row for row in MINUTES if not (row["order_book_id"] == "300002.XSHE" and "09:32" in row["ts"])]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)

    assert result["stock_count"] == 3
    assert result["open_amount"] == 4500.0
    assert result["points"][0]["loss_bps"] == 1000.0
    assert result["points"][1]["priced_count"] == 2
    assert result["points"][1]["loss_bps"] is None
    assert result["points"][1]["loss_amount"] is None


def test_late_first_bar_open_is_not_used_as_daily_open():
    minutes = [row for row in MINUTES if not (row["order_book_id"] == "300002.XSHE" and "09:31" in row["ts"])]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)

    assert result["missing_open_stock_codes"] == ["300002.SZ"]
    assert result["open_amount"] is None
    assert all(point["loss_bps"] is None for point in result["points"])


def test_whole_missing_minute_is_a_gap_and_lunch_is_not_a_trading_minute():
    minutes = [
        {**row, "ts": "2026-11-13 13:01:00"} if "09:32" in row["ts"] else row
        for row in MINUTES
    ]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)
    points = {point["ts"][11:16]: point for point in result["points"]}
    assert points["09:32"]["loss_bps"] is None
    assert points["09:32"]["priced_count"] == 0
    assert "12:00" not in points
    assert points["13:01"]["loss_bps"] == -1000.0


@pytest.mark.parametrize("close", [None, 0, -1, float("nan"), float("inf")])
def test_invalid_close_produces_a_gap(close):
    minutes = [{**row, "close": close} if row["order_book_id"] == "300002.XSHE" else row for row in MINUTES]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)
    assert result["open_amount"] == 4500.0
    assert all(point["loss_bps"] is None for point in result["points"])


def test_query_uses_latest_targets_and_preopen_positions_with_fixed_symbols():
    mysql, clickhouse = FakeMySql(), FakeClickHouse()
    result = query_report(mysql, clickhouse)

    assert result["status"] == "ok"
    assert result["target_versions"] == ["v1"]
    assert result["points"][0]["loss_bps"] == 1000.0
    assert len(mysql.calls) == 2
    target_sql = mysql.calls[0][0]
    assert "snapshot_type" not in target_sql
    assert "ORDER BY updated_at DESC, id DESC" in target_sql
    assert "snapshot_type = 'before_auction'" in mysql.calls[1][0]
    assert "status = 'committed'" in target_sql
    for sql, params in mysql.calls:
        assert params == {"account_id": "A1", "trader_id": "T1", "trade_date": "2026-11-13"}
    assert len(clickhouse.calls) == 1
    sql = clickhouse.calls[0]
    assert "FROM ricequant_stock_minute_realtime" in sql
    assert "trade_date = toDate('2026-11-13')" in sql
    assert "argMax(tuple(open, close), tuple(received_at, event_id))" in sql
    assert "'300002.XSHE'" in sql
    assert "'300001.XSHE'" not in sql
    assert "received_at <= now64" in sql
    assert "datetime <= now64" in sql


def test_archived_target_selection_uses_one_complete_book_and_planning_time():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("""CREATE TABLE live_target_plan (
            id INTEGER, updated_at TEXT, account_id TEXT, trader_id TEXT,
            trade_date TEXT, status TEXT, request_id TEXT, target_version TEXT, payload TEXT
        )""")
        rows = [
            (1, "2026-11-13 09:24:00", "A1", "T1", "2026-11-13", "committed", "old", "z-old", json.dumps({
                "inputs": {"context": {"stage": "opening_auction"}},
                "quantities": {"000001.SZ.BIGQMT": 100, "300001.SZ.BIGQMT": 100},
            })),
            (2, "2026-11-13 13:00:00", "A1", "T1", "2026-11-13", "committed", "new", "a-new", json.dumps({
                "inputs": {
                    "context": {"stage": "continuous"},
                    "actual_holdings": {"000001.SZ.BIGQMT": 100, "300001.SZ.BIGQMT": 100},
                },
                "quantities": {"000001.SZ.BIGQMT": 200, "600000.SH.BIGQMT": 100},
            })),
            (3, "15:00:00", "A2", "T1", "2026-11-13", "committed", "other", "other", json.dumps({"quantities": {}})),
            (4, "15:00:00", "A1", "T1", "2026-11-13", "failed", "failed", "failed", json.dumps({"quantities": {}})),
        ]
        connection.executemany("INSERT INTO live_target_plan VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

        class PlanTableMySql(FakeMySql):
            def query(self, sql, params):
                if "FROM live_target_plan" not in sql:
                    return super().query(sql, params)
                for name in params:
                    sql = sql.replace(f"%({name})s", f":{name}")
                return [dict(row) for row in connection.execute(sql, params)]

        mysql = PlanTableMySql()
        result = query_report(mysql, FakeClickHouse(minutes=[]))
        assert result["target_versions"] == ["a-new"]
        assert result["planning_time"] == "2026-11-13 13:00:00"
        assert result["selected_request_id"] == "new"
        assert result["position_snapshot_type"] == "planning_inputs"
        assert result["target_plans"] == [
            {"request_id": "new", "target_version": "a-new", "planning_time": "2026-11-13 13:00:00"},
            {"request_id": "old", "target_version": "z-old", "planning_time": "2026-11-13 09:24:00"},
        ]
        trades = {row["stock_code"]: row for row in result["trades"]}
        assert trades["000001.SZ"]["trade_qty"] == 100
        assert trades["300001.SZ"]["target_qty"] == 0
        assert trades["600000.SH"]["side"] == "BUY"
        assert "300002.SZ" not in trades
        old = query_minute_trade_loss(mysql, FakeClickHouse(minutes=[]), account="A1", trader="T1",
                                    trading_date="2026-11-13", request_id="old")
        assert old["target_versions"] == ["z-old"]
        assert old["planning_time"] == "2026-11-13 09:24:00"
        assert old["position_snapshot_type"] == "before_auction"
        assert "300001.SZ" not in {row["stock_code"] for row in old["trades"]}
        with pytest.raises(ValueError, match="does not exist"):
            query_minute_trade_loss(mysql, FakeClickHouse(), account="A1", trader="T1",
                                   trading_date="2026-11-13", request_id="other")


def test_afternoon_replan_excludes_auction_fills_from_its_seven_planned_trades():
    auction_sells = [f"00000{index}.SZ" for index in range(1, 5)]
    auction_buy = "000005.SZ"
    planned_sells = [f"60000{index}.SH" for index in range(1, 5)]
    planned_buys = [f"60000{index}.SH" for index in range(5, 8)]
    mysql = FakeMySql(positions=[{"stock_code": code, "volume": 100} for code in auction_sells + planned_sells])
    targets = planned_buys + [auction_buy]
    mysql.plans.insert(0, {
        "request_id": "afternoon", "target_version": "v2", "updated_at": "2026-11-13 13:30:00",
        "payload": {
            "inputs": {
                "context": {"stage": "continuous"},
                "actual_holdings": {f"{code}.BIGQMT": 100 for code in planned_sells + [auction_buy]},
            },
            "quantities": {f"{code}.BIGQMT": 100 for code in targets},
        },
    })
    clickhouse = FakeClickHouse(minutes=[])
    result = query_report(mysql, clickhouse)

    auction_baseline = build_trade_book(
        [{"stock_code": code, "target_qty": 100} for code in targets], mysql.positions,
    )
    assert len(auction_baseline) == 12
    assert result["stock_count"] == 7
    assert result["buy_count"] == 3 and result["sell_count"] == 4
    assert [row["stock_code"] for row in result["trades"]] == planned_sells + planned_buys
    assert len(mysql.calls) == 1
    assert all(".XSHE" not in sql for sql in clickhouse.calls)


@pytest.mark.parametrize(("holdings", "expected_status", "expected_count"), [
    (None, "missing_planning_positions", 0),
    ({}, "ok", 3),
])
def test_replan_distinguishes_missing_holdings_from_empty_holdings(holdings, expected_status, expected_count):
    mysql = FakeMySql()
    payload = json.loads(mysql.plans[0]["payload"])
    payload["inputs"]["context"]["stage"] = "continuous"
    if holdings is not None:
        payload["inputs"]["actual_holdings"] = holdings
    mysql.plans[0]["payload"] = payload
    clickhouse = FakeClickHouse(minutes=[])

    result = query_report(mysql, clickhouse)

    assert result["status"] == expected_status
    assert result["stock_count"] == expected_count
    assert len(mysql.calls) == 1
    assert bool(clickhouse.calls) == bool(expected_count)


def test_minute_query_supports_beijing_symbol_and_rejects_invalid_input():
    assert "'920001.BJSE'" in minute_loss_query(["920001.BJ"], "2026-11-13")
    with pytest.raises(ValueError):
        minute_loss_query(["unsafe'"], "2026-11-13")
    with pytest.raises(ValueError):
        minute_loss_query(["000001.SZ"], "invalid")


def test_missing_target_snapshot_is_not_interpreted_as_full_liquidation():
    mysql, clickhouse = FakeMySql(targets=[]), FakeClickHouse()
    result = query_report(mysql, clickhouse)
    assert result["status"] == "missing_preopen_target"
    assert result["points"] == []
    assert clickhouse.calls == []


def test_missing_position_snapshot_is_not_interpreted_as_zero_holdings():
    mysql, clickhouse = FakeMySql(positions=[], assets=[{"market_value": Decimal("10000")}]), FakeClickHouse()
    result = query_report(mysql, clickhouse)
    assert result["status"] == "missing_preopen_positions"
    assert clickhouse.calls == []


def test_verified_flat_account_can_estimate_preopen_buys():
    mysql = FakeMySql(targets=TARGETS[:1], positions=[], assets=[{"market_value": Decimal("0")}])
    result = query_report(mysql, FakeClickHouse(minutes=[row for row in MINUTES if row["order_book_id"] == "000001.XSHE"]))
    assert result["status"] == "ok"
    assert result["stock_count"] == 1
    assert result["points"][0]["loss_bps"] == 1000.0


def test_unchanged_preopen_book_never_queries_market_data():
    mysql, clickhouse = FakeMySql(targets=TARGETS[2:], positions=POSITIONS[1:2]), FakeClickHouse()
    result = query_report(mysql, clickhouse)
    assert result["status"] == "no_trades"
    assert clickhouse.calls == []


def test_missing_market_data_keeps_fixed_book_visible():
    result = query_report(FakeMySql(), FakeClickHouse(minutes=[]))
    assert result["stock_count"] == 3
    assert result["missing_minute_stock_codes"] == ["000001.SZ", "300002.SZ", "600000.SH"]
    assert result["open_amount"] is None
    assert result["points"] == []


@pytest.mark.parametrize("quantity", [None, -1, 1.5, "NaN"])
def test_invalid_snapshot_quantity_fails_instead_of_changing_the_book(quantity):
    with pytest.raises(ValueError, match="invalid"):
        build_trade_book([{"stock_code": "000001.SZ", "target_qty": quantity}], [])


def test_duplicate_stock_snapshot_fails_fast():
    with pytest.raises(ValueError, match="duplicate"):
        build_trade_book(TARGETS + TARGETS[:1], POSITIONS)


def test_endpoint_uses_shanghai_day_and_source_without_a_node_api():
    class FakeData:
        def __init__(self):
            self.clickhouse = FakeClickHouse()
            self.reader = FakeMySql()

        def mysql(self, source):
            assert source == "simulation"
            return self.reader

        def attach_names(self, rows):
            return [{**row, "stock_name": "测试股票"} for row in rows]

    data = FakeData()
    with patch("web.app.datetime") as clock:
        clock.now.return_value = datetime(2026, 11, 13, 0, 10, tzinfo=ZoneInfo("Asia/Shanghai"))
        result = realtime_trade_loss("simulation", "A1", "T1", data)
        clock.now.assert_called_once_with(ZoneInfo("Asia/Shanghai"))
    assert result["trade_date"] == "2026-11-13"
    assert result["stock_count"] == 3
    assert result["trades"][0]["stock_name"] == "测试股票"
    assert result["points"][0]["execution"]["pending_loss_bps"] == result["points"][0]["loss_bps"]


def test_snapshot_endpoint_uses_selected_date_and_plan_with_historical_minutes():
    class SnapshotData:
        clickhouse = FakeClickHouse()
        reader = FakeMySql(fills=[
            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00", origin="broker"),
            execution_fill("buy", "000001.SZ", "BUY", 60, 9, "09:31:22"),
            execution_fill("exit", "300002.SZ", "SELL", 50, 31, "09:32:00", origin="broker"),
            execution_fill("sell", "600000.SH", "SELL", 100, 21, "09:32:00"),
        ])

        def mysql(self, source):
            assert source == "simulation"
            return self.reader

        def attach_names(self, rows):
            return rows

    data = SnapshotData()
    result = snapshot_trade_loss("simulation", "A1", "T1", date(2026, 11, 13), data, request_id="p1")

    assert result["trade_date"] == "2026-11-13"
    assert result["selected_request_id"] == "p1"
    first, second = result["points"]
    assert first["loss_bps"] == 2000.0
    assert first["execution"]["delayed_loss_amount"] == 40
    assert first["execution"]["pending_loss_amount"] == 410
    assert first["execution"]["delay_cost_amount"] == 40
    assert second["execution"]["pending_loss_bps"] is None
    assert second["execution"]["pending_loss_amount"] == 0
    assert second["execution"]["delayed_loss_bps"] == second["loss_bps"]
    assert second["execution"]["actual_loss_amount"] == -210
    assert any("FROM live_trade_realtime" in sql and "FROM live_trade " in sql for sql, _ in data.reader.calls)
    assert all(params["trade_date"] == "2026-11-13" for _, params in data.reader.calls)
    sql, calendar_sql = data.clickhouse.calls
    assert "FROM ricequant_stock_minute\n" in sql
    assert "trading_date = toDate32('2026-11-13')" in sql
    assert "'000001.XSHE'" in sql and "'600000.XSHG'" in sql
    assert "'300001.XSHE'" not in sql
    assert "received_at" not in sql
    assert "cal_date > toDate('2026-11-13')" in calendar_sql


@pytest.mark.parametrize("missing_open", [False, True])
def test_historical_plan_extends_to_next_trading_open_with_same_book(missing_open):
    closes = {"000001.XSHE": 9, "300002.XSHE": 31, "600000.XSHG": 22}
    minutes = MINUTES + [
        {"order_book_id": symbol, "ts": "2026-11-13 15:00:00", "open": price, "close": price}
        for symbol, price in closes.items()
    ]
    opens = {"000001.XSHE": 11, "300002.XSHE": 32, "600000.XSHG": 21}
    if missing_open:
        opens.pop("300002.XSHE")
    clickhouse = FakeClickHouse(minutes, next_day="2026-11-16", next_open=[
        {"order_book_id": symbol, "open": price} for symbol, price in opens.items()
    ])
    mysql = FakeMySql(
        orders=[{
            "origin": "local", "client_order_id": "auction", "venue_order_id": "venue",
            "stock_code": "000001.SZ", "side": "BUY", "quantity": 60,
            "target_version": "v1", "sent_at": "2026-11-13 09:24:59",
        }],
        fills=[
            execution_fill("auction", "000001.SZ", "BUY", 40, 10, "09:25:00"),
            execution_fill("exit", "300002.SZ", "SELL", 50, 31, "14:59:00"),
            execution_fill("after-close", "000001.SZ", "BUY", 60, 9, "15:01:00"),
        ],
    )
    result = query_report(mysql, clickhouse, historical=True, include_execution=True)

    close, next_open = result["points"][-2:]
    assert close["ts"] == "2026-11-13 15:00:00.000"
    assert close["loss_amount"] == -350
    assert next_open["ts"] == "2026-11-16 09:30:00.000"
    assert next_open["kind"] == "next_open"
    execution = next_open["execution"]
    auction = next_open["auction"]
    assert execution["pending_loss_amount"] == -40
    assert execution["pending_loss_bps"] == pytest.approx(-40 / 1300 * 10_000)
    assert execution["actual_loss_amount"] == close["execution"]["actual_loss_amount"] == -50
    assert auction["submitted_bps"] == 2000
    assert auction["filled_bps"] == 2000
    buy = result["stock_series"][0]["points"][-1]
    assert buy["open"] == 11
    assert buy["price_change_bps"] == 1000
    if missing_open:
        assert next_open["loss_bps"] is None
        assert next_open["overnight_change_bps"] is None
        assert next_open["missing_stock_codes"] == ["300002.SZ"]
        assert execution["delayed_loss_bps"] is None
        assert auction["not_submitted_bps"] is None
        assert auction["remaining_bps"] is None
    else:
        assert next_open["loss_amount"] == -100
        assert next_open["loss_bps"] == pytest.approx(-100 / 2250 * 10_000)
        assert next_open["overnight_change_bps"] == pytest.approx(250 / 2250 * 10_000)
        assert execution["delayed_loss_bps"] == pytest.approx(-60 / 950 * 10_000)
        assert auction["not_submitted_bps"] == pytest.approx(-160 / 1950 * 10_000)
        assert auction["remaining_bps"] == pytest.approx(-140 / 2050 * 10_000)
        assert sum(stock["points"][-1]["weighted_loss_bps"] for stock in result["stock_series"]) == pytest.approx(
            next_open["loss_bps"],
        )
    assert "cal_date > toDate('2026-11-13')" in clickhouse.calls[1]
    assert "toDate32('2026-11-16')" in clickhouse.calls[2]
    assert "09:30:00" in clickhouse.calls[2] and "09:31:00" in clickhouse.calls[2]


def test_planning_dates_are_scoped_to_committed_plans_for_the_account():
    class PlanDatesData:
        def mysql(self, source):
            assert source == "simulation"
            return self

        def query(self, sql, params):
            assert "SELECT DISTINCT trade_date" in sql
            assert "FROM live_target_plan" in sql and "status = 'committed'" in sql
            assert "account_id = %(account_id)s AND trader_id = %(trader_id)s" in sql
            assert "ORDER BY trade_date DESC" in sql
            assert params == {"account_id": "A1", "trader_id": "T1"}
            return [{"trade_date": date(2026, 11, 13)}]

    assert list_dates("simulation", "A1", "T1", "live_target_plan", PlanDatesData()) == {
        "dates": ["2026-11-13"],
    }


def test_stock_weights_include_both_sides_and_contributions_sum_to_total():
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), MINUTES)
    stocks = {stock["stock_code"]: stock for stock in result["stock_series"]}
    assert sum(stock["weight"] for stock in stocks.values()) == pytest.approx(1)
    assert stocks["000001.SZ"]["weight"] == pytest.approx(1000 / 4500)
    assert stocks["300002.SZ"]["weight"] == pytest.approx(1500 / 4500)
    assert stocks["600000.SH"]["weight"] == pytest.approx(2000 / 4500)
    assert stocks["000001.SZ"]["points"][0]["price_change_bps"] == 1000
    assert stocks["600000.SH"]["points"][0]["price_change_bps"] == -1000
    assert stocks["600000.SH"]["points"][0]["weighted_loss_bps"] == pytest.approx(2000 / 4500 * 1000)
    for index, total in enumerate(result["points"]):
        assert sum(stock["points"][index]["weighted_loss_bps"] for stock in stocks.values()) == pytest.approx(total["loss_bps"])


def test_missing_stock_minute_preserves_other_weights_and_contributions():
    minutes = [row for row in MINUTES if not (row["order_book_id"] == "300002.XSHE" and "09:32" in row["ts"])]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)
    stocks = {stock["stock_code"]: stock for stock in result["stock_series"]}
    assert result["points"][1]["loss_bps"] is None
    assert stocks["300002.SZ"]["points"][1]["weighted_loss_bps"] is None
    assert stocks["000001.SZ"]["points"][1]["weighted_loss_bps"] == pytest.approx(-1000 * 1000 / 4500)
    assert stocks["000001.SZ"]["weight"] == pytest.approx(1000 / 4500)


def test_missing_open_keeps_individual_raw_bp_but_never_reweights_remaining_stocks():
    minutes = [row for row in MINUTES if row["order_book_id"] != "300002.XSHE"]
    result = build_minute_trade_loss(build_trade_book(TARGETS, POSITIONS), minutes)
    assert all(stock["weight"] is None for stock in result["stock_series"])
    buy = result["stock_series"][0]
    assert buy["points"][0]["price_change_bps"] == 1000
    assert buy["points"][0]["weighted_loss_bps"] is None


def test_committed_empty_plan_sells_all_preauction_holdings():
    class EmptyPlanMySql(FakeMySql):
        def query(self, sql, params):
            if "FROM live_target_plan" in sql:
                return [{"request_id": "empty", "target_version": "v-empty", "updated_at": "2026-11-13 09:24:00",
                         "payload": json.dumps({"quantities": {}, "inputs": {"context": {"stage": "opening_auction"}}})}]
            return super().query(sql, params)

    result = query_report(EmptyPlanMySql(), FakeClickHouse(minutes=[]))
    assert result["status"] == "ok"
    assert result["target_versions"] == ["v-empty"]
    assert result["stock_count"] == len(POSITIONS)
    assert all(row["side"] == "SELL" and row["target_qty"] == 0 for row in result["trades"])
