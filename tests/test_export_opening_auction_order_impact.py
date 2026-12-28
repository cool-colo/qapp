from datetime import date, datetime
from decimal import Decimal

from scripts.export_opening_auction_order_impact import _impact_rows


def test_partial_fill_removes_entire_order_and_replays_remaining_market():
    day = date(2026, 12, 15)
    submitted = datetime.combine(day, datetime.strptime("09:24:59", "%H:%M:%S").time())
    own = {
        "stock_code": "000001.SZ", "side": "买", "status": "部成", "client_order_id": "own",
        "submitted_at": submitted, "accepted_at": submitted, "limit_price": 11, "order_qty": 200,
        "auction_fill_qty": 100, "auction_fill_notional": Decimal(1100), "auction_fill_sizes": (50, 50),
    }

    def market_order(index, side, price, shares, clock="09:24:58"):
        return dict(time_trade=clock, order_aisle=1, order_index=index, order_form_type="2",
                    order_code=side, order_price=price, order_volume=shares)

    orders = [
        market_order(1, "B", 10, 100), market_order(2, "S", 10, 50), market_order(3, "S", 11, 50),
        market_order(4, "B", 11, 200, "09:24:59"),
    ]
    trades = [
        dict(time_trade="09:25:00", trade_channel=1, trade_code="F", trade_price=11,
             trade_volume=50, trade_buy_no=4, trade_sell_no=sell_index)
        for sell_index in (2, 3)
    ]
    [row] = _impact_rows(day, "SZ", [own], orders, trades, (10, 11, 100))
    assert row["结果"] == "已验证"
    assert row["交易所委托键"] == "1:4"
    assert row["我方占竞价成交量_pct"] == 100
    assert (row["移除委托后成交价"], row["移除委托后成交股数"]) == (10, 50)
    assert row["有向冲击_bps"] == 1000

    [unverified] = _impact_rows(day, "SZ", [own], orders, trades, (10, 11, 99))
    assert unverified["结果"] == "无法验证"
    assert "移除委托后成交价" not in unverified
