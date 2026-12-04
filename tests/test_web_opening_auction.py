from datetime import date, datetime, time

import pytest
from fastapi import HTTPException

from web.app import app, get_opening_auction_orders
from web import opening_auction_report
from web.opening_auction_report import SHANGHAI, query_opening_auction_orders

DAY = date(2026, 12, 2)
PRIOR_SESSIONS = ["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01"]


def at(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime.combine(DAY, time(hour, minute, second))


def ns(value: datetime) -> int:
    return int(value.replace(tzinfo=SHANGHAI).timestamp()) * 10**9


def order(order_id: str, **changes):
    return {
        "trade_date": DAY, "client_order_id": order_id, "venue_order_id": f"V-{order_id}",
        "stock_code": "688231.SH", "side": "sell", "status": "filled", "quantity": 2200,
        "limit_price": 18.07, "order_time": at(9, 24, 59), "origin": "broker",
        **changes,
    }


def trade(order_id, trade_id, qty, clock, origin="broker"):
    return {
        "trade_date": DAY, "client_order_id": order_id, "trade_id": trade_id,
        "quantity": qty, "trade_time": clock, "origin": origin,
    }


class MySqlFixture:
    def __init__(self) -> None:
        self.orders = [
            order("auction-partial"), order("later-only"),
            order("auction-full"), order("cancel", status="canceled"),
            order("partial-cancel", status="canceled"),
            order("continuous", order_time=at(9, 24, 59)),
            order("too-late", order_time=at(9, 25)),
            order("local-denied", order_time=None, initialized_at=at(9, 24, 58), origin="local", status="denied"),
        ]
        self.decisions = [
            {"trade_date": DAY, "client_order_id": order_id, "decision_ns": ns(at(9, 24, 59)) + 12_000_000,
             "phase": phase}
            for order_id, phase in [("auction-partial", "opening_auction"), ("continuous", "continuous")]
        ]
        level = {"price": 18.16, "size": 13.0}
        self.events = [{
            **order("auction-partial"),
            "local_received_time": at(9, 24, 59),
            "book_snapshot": {
                "bids": [level], "asks": [level],
                "ts_event": ns(at(9, 24, 58)), "ts_init": ns(at(9, 24, 58)) + 800_000_000,
            },
        }]
        self.trades = [
            trade("auction-partial", "T1", 1225, at(9, 25)),
            trade("auction-partial", "T1", 1225, at(9, 25), origin="local"),
            trade("auction-partial", "T2", 975, at(9, 30)),
            trade("later-only", "T3", 2200, at(9, 31)),
            trade("auction-full", "T4", 2200, at(9, 29, 59), origin="local"),
            trade("partial-cancel", "T5", 100, at(9, 25)),
        ]

    def query(self, sql, params):
        assert "account_id = %(account)s AND trader_id = %(trader)s" in sql
        assert "side, status" not in sql
        assert params == {"account": "test-account", "trader": "test-trader", "start": DAY, "end": DAY}
        if "FROM live_order_decision" in sql:
            return self.decisions
        if "FROM live_order WHERE" in sql:
            return self.orders
        if "event_type = 'OrderInitialized'" in sql:
            return self.events
        assert sql.count("TIME(t.trade_time) >= '09:25:00' AND TIME(t.trade_time) < '09:30:00'") == 2
        assert "e.reconciliation = FALSE" in sql
        return [row for row in self.trades if time(9, 25) <= row["trade_time"].time() < time(9, 30)]


class ClickHouseFixture:
    def __init__(self) -> None:
        self.calendar = PRIOR_SESSIONS
        self.daily = [
            dict(trade_day=day, source_code="688231.SH", circulating_market_cap=index * 1e8,
                 total_market_cap=index * 2e8, turnover_rate=index / 100)
            for index, day in enumerate(self.calendar, start=1)
        ]
        self.ticks = [
            dict(event_ns=ns(at(9, 24, 58)) + 706_000_000, open=0, volume=0,
                 a1=18.16, b1=18.16, a1_v=1325, b1_v=1325, b2_v=0, a2_v=225),
            dict(event_ns=ns(at(9, 24, 59)) + 12_000_000, a1=99, b1=99, a1_v=1, b1_v=1),
            dict(event_ns=ns(at(9, 25, 1)), open=18.07, volume=2125),
        ]

    def query(self, sql):
        if "FROM dwd_trade_calendar" in sql:
            assert "is_open = 1" in sql
            assert "cal_date < toDate('2026-12-02')" in sql
            assert "LIMIT 5" in sql
            return [{"trade_day": day} for day in self.calendar]
        if "FROM dws_stock_factor_wide" in sql:
            assert "circ_mv * 10000.0 AS circulating_market_cap" in sql
            assert "total_mv * 10000.0 AS total_market_cap" in sql
            assert "turn_over / 100.0 AS turnover_rate" in sql
            assert "'2026-11-28'" not in sql and "'2026-11-29'" not in sql
            return [row for row in self.daily
                    if f"(toDate('{row['trade_day']}'), '{row['source_code']}')" in sql]
        assert "(toDate('2026-12-02'), '688231.XSHG')" in sql
        assert "toUnixTimestamp64Nano" in sql
        return [{**tick, "trade_day": DAY.isoformat(), "order_book_id": "688231.XSHG"} for tick in self.ticks]


def report(mysql=None, clickhouse=None):
    return query_opening_auction_orders(
        mysql or MySqlFixture(), clickhouse or ClickHouseFixture(),
        account="test-account", trader="test-trader", start=DAY, end=DAY,
    )


def test_auction_report_counts_only_auction_fills_and_keeps_other_outcomes():
    rows = {row["client_order_id"]: row for row in report()}
    assert set(rows) == {"auction-partial", "later-only", "auction-full", "cancel", "partial-cancel", "local-denied"}
    expected = {
        "auction-partial": (1225, "部成", "partial"),
        "later-only": (0, "未成", "unfilled"),
        "auction-full": (2200, "全成", "filled"),
        "cancel": (0, "未成", "unfilled"),
        "partial-cancel": (100, "部成", "partial"),
        "local-denied": (0, "未成", "unfilled"),
    }
    for order_id, (qty, status, tone) in expected.items():
        assert (rows[order_id]["auction_fill_qty"], rows[order_id]["status"], rows[order_id]["tone"]) == (qty, status, tone)
        assert rows[order_id]["auction_fill_rate"] == pytest.approx(qty / 2200)


def test_auction_report_market_metrics_and_strict_asof_tick():
    row = report()[0]
    assert row["decision_time"] == "09:24:59.012000000"
    assert row["venue_order_id"] == "V-auction-partial"
    assert row["initialized_at"] == "2026-12-02T09:24:59"
    assert row["order_time"] == "2026-12-02T09:24:59"
    assert (row["virtual_price"], row["virtual_qty"], row["open_price"], row["open_qty"]) == (18.16, 1300, 18.07, 2125)
    assert (row["transfer_ms"], row["to_decision_ms"]) == (800, 1012)
    assert row["order_virtual_rate"] == pytest.approx(2200 / 1300)
    assert row["fill_open_rate"] == pytest.approx(1225 / 2125)
    assert row["open_virtual_bps"] == pytest.approx(-0.09 / 18.16 * 10_000)
    assert row["limit_virtual_bps"] == pytest.approx(0.09 / 18.16 * 10_000)
    assert row["limit_open_bps"] == 0
    assert (row["rq_time"], row["rq_price"], row["rq_qty"]) == ("09:24:58.706000000", 18.16, 1325)
    assert (row["rq_unmatched_qty"], row["rq_unmatched_side"]) == (225, "卖")
    assert (row["open_source"], row["open_capture_time"]) == ("ricequant", None)
    assert (row["circulating_market_cap"], row["total_market_cap"]) == (5e8, 10e8)
    assert row["average_turnover_rate_5d"] == pytest.approx(0.03)


def test_auction_daily_metrics_use_each_order_dates_previous_five_sessions():
    clickhouse = ClickHouseFixture()
    clickhouse.calendar = [*PRIOR_SESSIONS, DAY.isoformat()]
    clickhouse.daily.append(dict(clickhouse.daily[-1], trade_day=DAY.isoformat(), turnover_rate=0.08,
                                 circulating_market_cap=6e8, total_market_cap=12e8))
    code = "688231.SH"
    later = date(2026, 12, 3)
    metrics = opening_auction_report._prior_daily_metrics(clickhouse, {(DAY, code), (later, code)})
    assert metrics[DAY, code]["average_turnover_rate_5d"] == pytest.approx(0.03)
    assert metrics[DAY, code]["total_market_cap"] == 10e8
    assert metrics[later, code]["average_turnover_rate_5d"] == pytest.approx(0.044)
    assert metrics[later, code]["total_market_cap"] == 12e8

    clickhouse.daily[-1]["turnover_rate"] = None
    assert opening_auction_report._prior_daily_metrics(clickhouse, {(DAY, code), (later, code)})[
        later, code
    ]["average_turnover_rate_5d"] is None


def test_missing_books_and_market_keep_orders_visible():
    clickhouse = ClickHouseFixture()
    clickhouse.ticks = []
    row = next(r for r in report(clickhouse=clickhouse) if r["client_order_id"] == "cancel")
    assert row["identity_source"] == "broker_time"
    assert row["decision_time"] is None
    assert row["order_time"] == "2026-12-02T09:24:59"
    assert row["auction_fill_rate"] == 0
    assert all(row[column] is None for column in ("open_qty", "fill_open_rate", "virtual_qty", "transfer_ms", "rq_time"))


def test_latest_invalid_tick_remains_the_asof_observation():
    clickhouse = ClickHouseFixture()
    clickhouse.ticks.insert(1, dict(event_ns=ns(at(9, 24, 59)), a1=18.16, b1=18.10))
    row = report(clickhouse=clickhouse)[0]
    assert row["rq_time"] == "09:24:59.000000000"
    assert row["rq_price"] is None
    assert row["rq_unmatched_qty"] is None


def test_ricequant_query_keeps_one_asof_per_distinct_decision_and_each_opening_timestamp():
    mysql = MySqlFixture()
    earlier = ns(at(9, 24, 58)) + 800_000_000
    later = ns(at(9, 24, 59)) + 12_000_000
    opening = ns(at(9, 25))
    mysql.decisions.append(dict(trade_date=DAY, client_order_id="auction-full",
                                decision_ns=earlier, phase="opening_auction"))

    class ReducedTickFixture(ClickHouseFixture):
        def query(self, sql):
            if "FROM ricequant_stock_tick" not in sql:
                return super().query(sql)
            assert f"('2026-12-02', '688231.XSHG', {opening}, {earlier})" in sql
            assert f"('2026-12-02', '688231.XSHG', {opening}, {later})" in sql
            assert "event_ns < cutoff_ns" in sql
            assert "LIMIT 1 BY trading_date, order_book_id" in sql
            assert "if(event_ns >= opening_ns, 0, cutoff_ns)" in sql
            assert "if(event_ns >= opening_ns, event_ns, 0)" in sql
            return super().query(sql)

    clickhouse = ReducedTickFixture()
    clickhouse.ticks[1]["event_ns"] -= 1_000_000
    rows = {row["client_order_id"]: row for row in report(mysql=mysql, clickhouse=clickhouse)}
    assert rows["auction-full"]["rq_price"] == 18.16
    assert rows["auction-partial"]["rq_price"] == 99
    assert rows["auction-full"]["open_price"] == rows["auction-partial"]["open_price"] == 18.07


def test_today_uses_ods_open_and_share_volume_when_ricequant_is_missing(monkeypatch):
    class Today(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.combine(DAY, time(11), tz)

    monkeypatch.setattr(opening_auction_report, "datetime", Today)

    class OpeningArchive(ClickHouseFixture):
        def query(self, sql):
            if "FROM ods_stock_full_tick_snapshot" not in sql:
                return super().query(sql)
            assert "ingest_time >= toDateTime('2026-12-02 09:25:00', 'UTC')" in sql
            assert "toString(ingest_time, 'UTC')" in sql
            assert f"time_ms BETWEEN {ns(at(9, 25)) // 1_000_000}" in sql
            assert "ORDER BY symbol, ingest_time, time_ms" in sql
            return [dict(symbol="688231.SH", open=18.07, pvolume=2125, volume=21,
                         capture_time="2026-12-02 09:26:03")]

    clickhouse = OpeningArchive()
    clickhouse.ticks = clickhouse.ticks[:1]
    row = report(clickhouse=clickhouse)[0]
    assert (row["open_price"], row["open_qty"]) == (18.07, 2125)
    assert (row["open_source"], row["open_capture_time"]) == ("ods", "2026-12-02 09:26:03")
    assert row["fill_open_rate"] == pytest.approx(1225 / 2125)
    assert row["rq_price"] == 18.16


def test_auction_report_route_and_date_validation():
    class DataFixture:
        clickhouse = ClickHouseFixture()

        def mysql(self, source):
            assert source == "prod"
            return MySqlFixture()

        def attach_names(self, rows):
            return [dict(row, stock_name="示例") for row in rows]

    assert any(route.path == "/api/opening-auction-orders" for route in app.routes)
    params = {"source": "prod", "account": "test-account", "trader": "test-trader",
              "start": DAY, "end": DAY, "data": DataFixture()}
    assert get_opening_auction_orders(**params)["rows"][0]["stock_name"] == "示例"
    with pytest.raises(HTTPException) as error:
        get_opening_auction_orders(**{**params, "start": date(2026, 12, 3)})
    assert error.value.status_code == 422
