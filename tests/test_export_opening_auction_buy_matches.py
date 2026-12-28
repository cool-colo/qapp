import csv
from collections import Counter
from datetime import date, datetime, time
from decimal import Decimal
from types import SimpleNamespace

import pytest

from scripts import export_opening_auction_buy_matches as report
from web.opening_auction_report import _build_rows, _epoch_ns


DAY = date(2026, 12, 21)
PRIOR_DAY = date(2026, 12, 18)
BUY = "000001.SZ"
PEER = "600001.SH"


def command_args(*extra):
    return [
        "--start", str(PRIOR_DAY), "--end", str(DAY), "--source", "test", "--account", "account",
        "--trader", "trader", "--output", "unused.csv",
        "--signal-source", f"{PRIOR_DAY}..{PRIOR_DAY}=default.old",
        "--signal-source", f"{DAY}..{DAY}=prod.new",
        *extra,
    ]


@pytest.mark.parametrize("extra", [
    ("--max-liquidity-diff-pct", "NaN"),
    ("--start", "2026-12-22"),
    ("--tick-cutoff", "09:25:00"),
    ("--tick-cutoff", "09:24:59.1"),
    ("--signal-source", "2026-12-17..2026-12-21=prod.overlap"),
])
def test_cli_rejects_invalid_inputs_before_reading(extra):
    with pytest.raises(SystemExit, match="2"):
        report.main(command_args(*extra))


def test_cli_accepts_repeatable_tick_cutoffs():
    args = report.build_parser().parse_args(command_args("--tick-cutoff", "09:24:50", "--tick-cutoff", "09:24:58"))
    assert args.tick_cutoff == [time(9, 24, 50), time(9, 24, 58)]


def test_signal_table_switch_uses_prior_session_and_full_normalized_ranks():
    args = report.build_parser().parse_args(command_args())
    tables = report._signal_tables([PRIOR_DAY, DAY], args.signal_source)
    earlier = date(2026, 12, 17)
    prior = {PRIOR_DAY: [earlier], DAY: [PRIOR_DAY]}

    def query(sql):
        if "FROM `default`.`old`" in sql:
            assert "2026-12-17" in sql
            return [{"date": str(earlier), "stock_code": BUY, "score": 4}]
        assert "FROM `prod`.`new`" in sql and "2026-12-18" in sql
        return [
            {"date": str(PRIOR_DAY), "stock_code": "SH600001", "score": 4},
            {"date": str(PRIOR_DAY), "stock_code": "SZ000001", "score": 4},
            {"date": str(PRIOR_DAY), "stock_code": BUY, "score": 1},
            {"date": str(PRIOR_DAY), "stock_code": "BJ920001", "score": 5},
        ]

    ranks = report._predictions(SimpleNamespace(query=query), tables, prior, ["920001.BJ"])
    assert ranks == {PRIOR_DAY: {BUY: {"排名": 1, "分数": 4}},
                     DAY: {BUY: {"排名": 1, "分数": 4}, PEER: {"排名": 2, "分数": 4}}}
    with pytest.raises(ValueError, match="2026-12-22 requires exactly one"):
        report._signal_tables([date(2026, 12, 22)], args.signal_source)


def test_strict_minute_prefers_broker_fills_and_checks_all_orders_per_side():
    def order(order_id, code, **fields):
        return dict(trade_date=DAY, client_order_id=order_id, venue_order_id=f"V-{order_id}",
                    stock_code=code, side="buy", quantity=100, order_time=datetime.combine(DAY, time(9, 24)),
                    origin="broker") | fields

    def fill(order_id, trade_id, qty, clock, price, **kwargs):
        return dict(dict(trade_date=DAY, client_order_id=order_id, venue_order_id=f"V-{order_id}",
                         trade_id=trade_id, quantity=qty, trade_time=datetime.combine(DAY, clock),
                         price=Decimal(price), origin="broker"), **kwargs)

    orders = [
        order("a", BUY), order("b", BUY), order("c", PEER), order("d", PEER),
        order("e", "600002.SH", side="sell", origin="local", venue_order_id=None,
              submitted_at=datetime.combine(DAY, time(9, 24))),
        order("f", "600003.SH", side="sell", origin="local", venue_order_id=None),
        order("g", BUY, side="sell"),
    ]
    trades = [
        fill("a", "T1", 100, time(9, 25), "10"),
        fill("a", "T1", 100, time(9, 25), "99", origin="local"),
        fill("b", "T2", 50, time(9, 25, 59, 999999), "11"),
        fill("b", "T3", 50, time(9, 25), "13", client_order_id=None),
        fill("c", "T4", 100, time(9, 25), "10"),
        fill("d", "T5", 100, time(9, 26), "10"),
        fill("d", "T5", 100, time(9, 25), "10", origin="local"),
        fill("g", "T6", 100, time(9, 25), "12"),
    ]
    samples, submitted = report.collect_samples(_build_rows(orders, [], [], trades, fill_end=time(9, 26)))
    assert set(samples) == {DAY} and set(samples[DAY]) == {BUY}
    assert {sample["方向"]: sample for sample in samples[DAY][BUY]} == {
        "买入": {"方向": "买入", "委托笔数": 2, "委托股数": 200, "实成交股数": 200, "账户成交均价": Decimal(11),
               "账户成交额": Decimal(2200)},
        "卖出": {"方向": "卖出", "委托笔数": 1, "委托股数": 100, "实成交股数": 100, "账户成交均价": Decimal(12),
               "账户成交额": Decimal(1200)},
    }
    assert submitted == {(DAY, BUY), (DAY, PEER), (DAY, "600002.SH")}


def test_matching_includes_all_three_boundaries_and_keeps_unmatched_stock():
    args = report.build_parser().parse_args(command_args())
    ranks = {BUY: {"排名": 100, "分数": 5}, PEER: {"排名": 150, "分数": 4},
             "600002.SH": {"排名": 151, "分数": 3}, "600003.SH": {"排名": 101, "分数": 4}}
    metrics = {
        BUY: {"总市值": Decimal(100), "平均换手率": Decimal("0.04"), "turnover_sum": Decimal(20)},
        PEER: {"总市值": Decimal(120), "平均换手率": Decimal("0.032"), "turnover_sum": Decimal(16)},
        "600002.SH": {"总市值": Decimal(100), "平均换手率": Decimal("0.04"), "turnover_sum": Decimal(20)},
        "600003.SH": {"总市值": Decimal(121), "平均换手率": Decimal("0.04"), "turnover_sum": Decimal(20)},
    }
    samples = {BUY: [{"方向": "买入"}, {"方向": "卖出"}]}
    rows = report._match_rows(DAY, PRIOR_DAY, samples, {(PRIOR_DAY, PEER)}, ranks, metrics, args)
    assert [row["方向"] for row, _, _ in rows] == ["买入", "卖出"]
    row, base, peer = rows[1]
    assert (base, peer, row["总市值差_pct"], row["平均换手率差_pct"], row["排名差"]) == (BUY, PEER, 20, -20, 50)
    rows = report._match_rows(DAY, PRIOR_DAY, samples, {(DAY, PEER)}, ranks, metrics, args)
    assert len(rows) == 2 and all(peer is None and row["匹配状态"] == "无匹配" for row, _, peer in rows)


def test_fifteen_fixed_slots_and_one_prior_quote_are_separate_in_csv(tmp_path):
    def tick(clock, price, *, offset=0, is_open=False):
        return dict(event_ns=_epoch_ns(DAY, clock) + offset, a1=price, b1=price, a1_v=100, b1_v=100,
                    open=price if is_open else 0, volume=200 if is_open else 0)

    early = tick(time(9, 24, 44), 9, offset=700_000_000)
    ticks = [
        tick(time(9, 24, 43), 8),
        early,
        tick(time(9, 24, 44), 0, offset=800_000_000),
        tick(time(9, 24, 45), 9.5),
        tick(time(9, 24, 55), 10),
        tick(time(9, 24, 56), 0),
        tick(time(9, 24, 57), 11, offset=300_000_000),
        tick(time(9, 24, 57), 11.5, offset=300_000_000),
        tick(time(9, 24, 59), 12, offset=400_000_000),
        tick(time(9, 24, 59), 0, offset=400_000_000),
        tick(time(9, 25), 13, offset=900_000_000, is_open=True),
    ]
    row = {"交易日": DAY, "信号日期": PRIOR_DAY}
    cutoffs = report.DEFAULT_TICK_CUTOFFS
    layout = report._tick_layout(cutoffs)
    report._append_ticks(row, "实成交股", report._tick_snapshots(DAY, ticks, cutoffs), layout)
    report._append_ticks(row, "对照股", report._tick_snapshots(DAY, [early], cutoffs), layout)
    output = tmp_path / "result.csv"
    report._write_csv(output, [row], layout)
    assert output.read_bytes().startswith(b"\xef\xbb\xbf")
    with output.open(encoding="utf-8-sig", newline="") as stream:
        [data] = list(csv.DictReader(stream))
    assert len(data) == len(report.BASE_COLUMNS) + 80
    assert "09:24:44_实成交股_虚拟成交价" not in data
    assert data["窗口前最近有效_实成交股_时间"] == "09:24:44.700000000"
    assert data["窗口前最近有效_实成交股_虚拟成交价"] == "9.0"
    assert data["窗口前最近有效_实成交股_虚拟成交量"] == "100"
    assert data["09:24:45_实成交股_虚拟成交价"] == "9.5"
    assert data["09:24:54_实成交股_虚拟成交价"] == ""
    assert data["09:24:55_实成交股_虚拟成交价"] == "10.0"
    assert data["09:24:57_实成交股_虚拟成交价"] == "11.5"
    assert data["09:24:59_实成交股_虚拟成交价"] == ""
    assert "09:24:59前最近有效_实成交股_时间" not in data
    assert "最后有效_实成交股_时间" not in data
    assert data["09:24:59_对照股_虚拟成交价"] == ""
    assert data["窗口前最近有效_对照股_时间"] == "09:24:44.700000000"
    assert data["09:25撮合_实成交股_成交价"] == "13.0"
    assert data["09:25撮合_实成交股_成交量"] == "200"
    assert data["09:25撮合_对照股_成交价"] == ""
    assert all("库" not in column and "表" not in column for column in data)


def test_returns_use_strictly_prior_quotes_and_keep_price_change_sign():
    row = {"方向": "卖出", "账户成交均价": Decimal("10.00")}
    actual = {
        report.WINDOW_PRIOR_LABEL: {"rq_price": 8},
        "09:24:55": {"rq_price": 12.5},
        "09:24:57": {"rq_price": 10},
        "09:24:58": {"rq_time": "09:24:58.000000000"},
        report.OPEN_LABEL: {"rq_price": 11},
    }
    report._append_returns(row, "实成交股", actual)
    report._append_returns(row, "对照股", {"09:24:57": {"rq_price": 11}, report.OPEN_LABEL: {"rq_price": 12.1}})
    assert row["09:24:55前_实成交股_涨幅_bps"] == 2500
    assert row["09:24:57前_实成交股_涨幅_bps"] == -2000
    assert row["09:24:59前_实成交股_涨幅_bps"] == 0
    assert "09:24:55前_对照股_涨幅_bps" not in row
    assert "09:24:57前_对照股_涨幅_bps" not in row
    assert row["09:24:59前_对照股_涨幅_bps"] == 1000


def test_conflicting_auction_matches_leave_opening_snapshot_blank():
    ticks = [
        {"event_ns": _epoch_ns(DAY, time(9, 25)), "open": 10, "volume": 100},
        {"event_ns": _epoch_ns(DAY, time(9, 25, 1)), "open": 11, "volume": 120},
    ]
    assert report._tick_snapshots(DAY, ticks, (time(9, 24, 50),)) == {}


def test_weighted_summary_counts_each_stock_day_once_and_averages_controls_inside_group():
    def pair(code, weight, actual, peer, *, day=DAY, side="买入"):
        return {
            "交易日": day, "方向": side, "实成交股_代码": code, "账户成交额": Decimal(weight),
            "09:24:59前_实成交股_涨幅_bps": Decimal(actual),
            "09:24:59前_对照股_涨幅_bps": Decimal(peer) if peer is not None else None,
        }

    rows = [
        pair(BUY, 100, 40, 0), pair(BUY, 100, 40, 20), pair(BUY, 100, 40, None),
        pair(BUY, 300, 0, 30, day=PRIOR_DAY), pair(PEER, 999, 90, None),
        pair(BUY, 200, -10, 5, side="卖出"),
    ]
    summary = {(row["方向"], row["参考时点"]): row for row in report._weighted_summary(rows, Counter())}
    buy = summary["买入", "09:24:59前"]
    assert (buy["有效股日"], buy["有效配对"], buy["有效账户成交额"]) == (2, 3, 400)
    assert (buy["实成交股加权涨幅_bps"], buy["对照股加权涨幅_bps"], buy["加权差值_bps"]) == (10, 25, -15)
    assert summary["卖出", "09:24:59前"]["加权差值_bps"] == -15


def test_submitted_samples_include_partial_and_zero_fills_with_order_weights():
    common = {"trade_date": str(DAY), "auction_submitted": True, "order_qty": 200, "limit_price": 10.5}
    orders = [
        common | {"stock_code": BUY, "side": "买", "auction_fill_qty": 0, "auction_fill_notional": Decimal(0)},
        common | {"stock_code": PEER, "side": "卖", "auction_fill_qty": 100, "auction_fill_notional": Decimal(1020)},
        common | {"stock_code": "600002.SH", "side": "卖", "auction_fill_qty": 0,
                  "auction_fill_notional": Decimal(0), "auction_submitted": False},
    ]
    samples, _ = report.collect_samples(orders, include_submitted=True)
    buy = samples[DAY][BUY][0]
    sell = samples[DAY][PEER][0]
    assert set(samples[DAY]) == {BUY, PEER}
    assert (buy["竞价成交状态"], buy["账户成交额"], buy["账户委托额"], buy["账户成交均价"]) == ("未成", 0, 2100, None)
    assert (sell["竞价成交状态"], sell["账户成交额"], sell["账户委托额"], sell["账户成交均价"]) == (
        "部成", 1020, 2100, Decimal("10.2"),
    )
    snapshots = {report.WINDOW_PRIOR_LABEL: {"rq_price": 10}, report.OPEN_LABEL: {"rq_price": 11}}
    report._append_returns(buy, "实成交股", snapshots, market_close=True)
    assert buy["09:24:59前_实成交股_涨幅_bps"] == 1000
    pair = buy | {"交易日": DAY, "实成交股_代码": BUY, "09:24:59前_对照股_涨幅_bps": Decimal(100)}
    original = report._weighted_summary([pair], Counter())[2]
    weighted = report._weighted_summary([pair], Counter(), weight_column="账户委托额")[2]
    assert original["有效股日"] == 0
    assert weighted["有效账户委托额"] == 2100 and weighted["加权差值_bps"] == 900
