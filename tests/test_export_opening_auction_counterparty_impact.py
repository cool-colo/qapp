from collections import Counter
from datetime import date
from decimal import Decimal

from backtests.target_model_predictions.opening_uncross import AuctionOrder
from scripts.export_opening_auction_counterparty_impact import (
    _eligible, _replay, _scenarios, _summaries, _unchanged, _unchanged_summary,
)


def test_delay_replay_leaves_own_order_and_only_deducts_filled_shares_from_one_opponent():
    row = {
        "交易日": "2026-12-15", "方向": "买", "交易所委托键": "1:4", "交易所委托时间": "09:24:59.000",
        "委托限价": "11", "委托股数": "700", "逐笔竞价成交价": "11", "逐笔竞价成交股数": "2800",
        "我方竞价成交股数": "700", "我方竞价成交额": "7700", "有向冲击_bps": "1000", "结果": "已验证",
    }

    def market_order(index, side, price, shares, clock):
        return dict(time_trade=clock, order_aisle=1, order_index=index, order_form_type="2",
                    order_code=side, order_price=price, order_volume=shares)

    orders = [
        market_order(1, "S", 11, 250, "09:24:58.000"),
        market_order(2, "B", 10, 200, "09:24:58.000"),
        market_order(4, "B", 11, 700, "09:24:59.000"),
        market_order(5, "S", "10.99", 750, "09:24:59.000"),
        market_order(6, "S", "10.99", 750, "09:24:59.120"),
        market_order(7, "S", 10, 100, "09:24:59.200"),
        market_order(8, "S", 11, 800, "09:24:59.200"),
        market_order(9, "S", "10.99", 700, "09:24:59.210"),
        market_order(10, "B", 11, 2100, "09:24:59.300"),
    ]
    trades = [
        dict(time_trade="09:25:00", trade_channel=1, trade_code="F", trade_price=11,
             trade_volume=volume, trade_buy_no=buy_index, trade_sell_no=sell_index)
        for buy_index, sell_index, volume in (
            (4, 7, 100), (4, 5, 600), (10, 5, 150), (10, 6, 750), (10, 9, 700), (10, 1, 250), (10, 8, 250),
        )
    ]
    delays = (0, 100, 200, 500)
    result = _replay([row], "SZ", orders, trades, (10, 11, 2800), delays, 50)
    assert [entry.get("对手委托键") for entry in result] == ["1:5", "1:6", "1:9", None]
    assert [entry.get("实际延时_ms") for entry in result] == [0, 120, 210, None]
    assert [entry.get("对手剩余股数") for entry in result] == [50, 50, 0, None]
    assert [entry.get("历史与我方直接配对股数") for entry in result] == [600, 0, 0, None]
    assert result[0]["复算成交价"] == Decimal("11")
    assert result[0]["复算成交股数"] == 2650
    assert result[0]["复算我方成交股数"] == 700
    assert result[-1]["复算结果"] == "没有合格对手"
    summary = _summaries(result, delays, date(2026, 12, 9))
    assert summary[0]["成交额加权复算价格变化_bps"] == 0
    assert summary[3]["成交额加权复算价格变化_bps"] is None

    both = _replay([row], "SZ", orders, trades, (10, 11, 2800), delays, 50, remove_own=True)
    assert both[0]["对手委托键"] == result[0]["对手委托键"]
    assert both[0]["对手剩余股数"] == 50
    assert both[0]["我方移除股数"] == 700
    assert both[0]["复算成交股数"] == 2100
    assert both[0]["复算我方成交股数"] == 0
    by_band = _summaries(both, delays, date(2026, 12, 9), (Decimal(25), Decimal(100)))
    assert (by_band[0]["委托占比档"], by_band[0]["样本委托数"]) == ("≤25%", 1)
    assert (by_band[1]["委托占比档"], by_band[1]["样本委托数"]) == (">25%–100%", 0)

    original = _unchanged([dict(row, 股票="000001.SZ")], "SZ", orders, trades, (10, 11, 2800))
    assert original["复算结果"] == "完全一致"
    assert original["成交配对一致"]
    assert original["复算成交股数"] == 2800
    assert original["复算价格变化_bps"] == 0
    assert _unchanged_summary([original])["最大绝对价格变化_bps"] == 0

    altered = [dict(trade, trade_price=10) for trade in trades]
    mismatch = _unchanged([dict(row, 股票="000001.SZ")], "SZ", orders, altered, (10, 11, 2800))
    assert mismatch["复算结果"] == "未通过核对"
    assert mismatch["复算成交价"] == Decimal(11)
    assert mismatch["复算价格变化_bps"] == 1000


def test_partial_fill_keeps_full_own_quantity_and_prices_change_relative_to_original():
    own = AuctionOrder((1, 1), 1000, 1, "BUY", 1100, 300)
    response = AuctionOrder((1, 2), 1001, 2, "SELL", 1099, 300)
    other = AuctionOrder((1, 3), 1002, 3, "SELL", 1200, 100)
    better = AuctionOrder((1, 4), 1003, 4, "BUY", 1200, 200)
    row = {
        "交易所委托键": "1:1", "交易所委托时间": "00:00:01.000", "方向": "买", "委托股数": "300",
        "委托限价": "11", "我方竞价成交股数": "100", "逐笔竞价成交价": "11",
    }
    [scenario] = _scenarios(row, {order.key: order for order in (own, response, other, better)}, {own.key},
                            Counter({(own.key, response.key): 100}), "SZ", 1100, (0,), None)
    assert scenario["对手扣减股数"] == 100
    assert scenario["复算成交价"] == Decimal("11.01")
    assert scenario["复算成交股数"] == 200
    assert scenario["复算我方成交股数"] == 0
    assert scenario["复算价格变化_bps"] == Decimal("9.090909")

    [both] = _scenarios(row, {order.key: order for order in (own, response, other, better)}, {own.key},
                        Counter({(own.key, response.key): 100}), "SZ", 1100, (0,), None, remove_own=True)
    assert (both["我方移除股数"], both["对手扣减股数"], both["对手剩余股数"]) == (300, 100, 200)
    assert both["复算成交价"] == Decimal("11")


def test_sell_uses_later_buys_strictly_above_the_clearing_price():
    own = AuctionOrder((1, 4), 1000, 4, "SELL", 98, 300)
    market = [
        AuctionOrder((1, 3), 1000, 3, "BUY", 101, 100),
        AuctionOrder((2, 5), 1000, 5, "BUY", 101, 100),
        AuctionOrder((1, 5), 1000, 5, "BUY", 101, 100),
        AuctionOrder((1, 6), 1001, 6, "BUY", 101, 100),
        AuctionOrder((1, 7), 1002, 7, "BUY", 99, 100),
        AuctionOrder((1, 8), 1002, 8, "BUY", 100, 100),
    ]
    assert _eligible({order.key: order for order in market}, own, {(1, 5)}, 100, 100) == [market[3]]
