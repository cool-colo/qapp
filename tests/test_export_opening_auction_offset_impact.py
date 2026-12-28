from datetime import datetime
from decimal import Decimal

from backtests.target_model_predictions.opening_uncross import AuctionOrder
from scripts import export_opening_auction_offset_impact as report


def test_wind_records_normalize_price_keys_clock_and_cancellation():
    raw = {"时间": 92459120, "委托编号": 200, "交易所委托号": 42, "委托类型": "A",
           "委托代码": "S", "委托价格": 105600, "委托数量": 100}
    order = report._wind_order(raw, "SH")
    assert (order["time_trade"], order["order_price"], order["original_order_seq"]) == (
        "09:24:59.120", Decimal("10.56"), 42,
    )
    trade = report._wind_trade({
        "时间": 91500160, "成交编号": 92, "成交代码": "C", "成交价格": 0,
        "成交数量": 100, "叫买序号": 0, "叫卖序号": 42,
    }, "SZ")
    assert (trade["time_trade"], trade["trade_code"], trade["trade_sell_no"]) == ("09:15:00.160", "C", 42)


def test_removing_actual_buy_offset_reprices_same_order_without_removing_it(monkeypatch, tmp_path):
    own = AuctionOrder((0, 1), 33_899_100, 1, "BUY", 1010, 100)
    offer = AuctionOrder((0, 2), 33_898_000, 2, "SELL", 1000, 100)
    book = {entry.key: entry for entry in (own, offer)}
    matches = [(1000, own.key, offer.key, 100)]
    monkeypatch.setattr(report, "_read_book", lambda directory, exchange: (book, matches, 1000, 100, 999))
    submitted = datetime(2026, 12, 22, 9, 24, 59)
    order = {
        "trade_date": "2026-12-22", "stock_code": "000001.SZ", "side": "买", "status": "全成",
        "client_order_id": "live", "order_qty": 100, "auction_fill_qty": 100,
        "auction_fill_notional": Decimal("1000"), "auction_fill_sizes": (100,), "limit_price": "10.10",
        "submitted_at": submitted, "accepted_at": submitted,
    }
    fields = {"reference_price": "9.98", "reference_ts_event": "1", "price_limit_down": "9.00",
              "price_limit_up": "10.10", "limit_price": "10.10", "auction_offset_bps": "300"}
    direct, one_tick = report._run_order(order, tmp_path, [("000001.SZ", "buy", 100, fields, "live.log", 3)])
    assert direct["原样回放结果"] == one_tick["原样回放结果"] == "完全一致"
    assert (direct["新委托限价"], one_tick["新委托限价"]) == (Decimal("9.98"), Decimal("9.99"))
    assert direct["结果"] == one_tick["结果"] == "反事实无市场撮合"
    assert direct["复算我方成交股数"] == one_tick["复算我方成交股数"] == 0
    assert book[own.key] == own
    [summary] = [row for row in report._summaries([direct]) if row["方向"] == "买" and row["实盘加点_bp"] == "合计"]
    assert summary["无市场撮合数"] == 1
    assert summary["实成交额加权复算价变化_bp"] is None


def test_remove_own_deletes_even_the_unfilled_remainder(monkeypatch, tmp_path):
    own = AuctionOrder((0, 1), 33_899_100, 1, "BUY", 1100, 300)
    first = AuctionOrder((0, 2), 33_898_000, 2, "SELL", 1000, 100)
    second = AuctionOrder((0, 3), 33_898_100, 3, "SELL", 1100, 100)
    other_buy = AuctionOrder((0, 4), 33_898_200, 4, "BUY", 1000, 100)
    book = {entry.key: entry for entry in (own, first, second, other_buy)}
    matches = [(1100, own.key, entry.key, 100) for entry in (first, second)]
    monkeypatch.setattr(report, "_read_book", lambda directory, exchange: (book, matches, 1100, 200, 1000))
    submitted = datetime(2026, 12, 22, 9, 24, 59)
    order = {
        "trade_date": "2026-12-22", "stock_code": "000001.SZ", "side": "买", "status": "部成",
        "client_order_id": "live", "order_qty": 300, "auction_fill_qty": 200,
        "auction_fill_notional": Decimal("2200"), "auction_fill_sizes": (100, 100), "limit_price": "11.00",
        "submitted_at": submitted, "accepted_at": submitted,
    }
    fields = {"reference_price": "10.70", "reference_ts_event": "1", "price_limit_down": "9.00",
              "price_limit_up": "11.00", "limit_price": "11.00", "auction_offset_bps": "300"}
    [row] = report._run_order(order, tmp_path, [("000001.SZ", "buy", 300, fields, "live.log", 3)], remove_own=True)
    assert row["原样回放结果"] == "完全一致"
    assert row["情景"] == report.REMOVE_OWN
    assert "新委托限价" not in row
    assert (row["复算撮合价"], row["复算撮合量"], row["复算我方成交股数"]) == (Decimal("10.00"), 100, 0)
    assert book[own.key] == own


def test_sell_zero_bp_preserves_minimum_tick_only_in_strategy_scenario():
    fields = {"reference_price": "10", "price_limit_down": "9", "price_limit_up": "11",
              "limit_price": "9.93", "auction_offset_bps": "70"}
    assert report._prices(fields, False) == (993, 1000, 999)
