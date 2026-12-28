"""Replay opening auctions with and without each filled production order."""

from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date, time
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

import yaml

from backtests.target_model_predictions.opening_uncross import AuctionOrder, OrderKey, uncross
from scripts.export_opening_auction_buy_matches import _write_rows
from web.config import load_config
from web.db import ClickHouseClient, DataAccess, quote_literal, ricequant_order_book_id
from web.opening_auction_report import OPEN, Row, _epoch_ns, _opening_market, query_opening_auction_order_summary

CENT = Decimal("0.01")
OPEN_MS = (9 * 3600 + 25 * 60) * 1000
ORDER_COLUMNS = {
    "SZ": "thscode,time_trade,order_aisle,order_index,order_price,order_volume,order_form_type,order_code",
    "SH": "thscode,time_trade,order_aisle,order_type,original_order_seq,order_price,remain_order_volume,order_direction,business_seq",
}
TRADE_COLUMNS = "thscode,time_trade,trade_channel,trade_index,trade_price,trade_volume,trade_code,trade_buy_no,trade_sell_no"
DETAIL = (
    "交易日", "股票", "方向", "成交状态", "客户委托编号", "报单时间", "委托限价", "委托股数",
    "我方竞价成交股数", "我方竞价成交均价", "我方竞价成交额", "逐笔竞价成交价", "逐笔竞价成交股数",
    "我方占竞价成交量_pct", "独立行情竞价成交价", "独立行情竞价成交股数", "交易所委托键", "交易所委托时间",
    "移除委托后成交价", "移除委托后成交股数", "移除后价格变化_pct", "原价相对移除后冲击_bps",
    "有向冲击_bps", "结果", "原因",
)
SUMMARY = (
    "阶段", "方向", "成交状态", "样本委托数", "验证通过委托数", "反事实无成交委托数", "可计算价格委托数",
    "价格变化委托数", "移除后价升委托数", "移除后价跌委托数", "覆盖成交额_pct",
    "可计算委托成交额", "成交额加权我方占比_pct", "成交额加权移除后价格变化_pct",
    "成交额加权有向冲击_bps", "成交额加权绝对冲击_bps",
)


class ReplayError(ValueError):
    pass


class L2Reader:
    def __init__(self, config_path: Path):
        config = yaml.safe_load(config_path.read_text())["database"]["default"]
        target = urlsplit(config["url"].replace("jdbc:clickhouse://", "http://", 1))
        settings = urlencode({"database": "hf_market_data", "readonly": 1, "max_execution_time": 45})
        self.url = f"{target.scheme}://{target.netloc}/?{settings}"
        self.headers = {"X-ClickHouse-User": config["username"], "X-ClickHouse-Key": config["password"]}

    def query(self, sql: str) -> list[Row]:
        request = Request(self.url, data=f"{sql} FORMAT JSONEachRow".encode(), headers=self.headers)
        with urlopen(request, timeout=55) as response:
            return [json.loads(line, parse_float=Decimal) for line in response]

    def tables(self) -> set[str]:
        return {row["name"] for row in self.query(
            "SELECT name FROM system.tables WHERE database=currentDatabase() AND total_rows > 0"
        )}


def _time_ms(value: str) -> int:
    parsed = time.fromisoformat(value.split("T")[-1])
    return ((parsed.hour * 60 + parsed.minute) * 60 + parsed.second) * 1000 + parsed.microsecond // 1000


def _ticks(raw) -> int:
    if raw is None:
        raise ReplayError("缺少价格")
    value = Decimal(str(raw)) / CENT
    rounded = value.to_integral_value()
    if value <= 0 or abs(value - rounded) > Decimal("0.000001"):
        raise ReplayError("证券价格不符合分价位")
    return int(rounded)


def _table_names(day: date, exchange: str) -> tuple[str, str]:
    suffix = day.strftime("%Y_%m%d")
    return f"{'sh_stock_order' if exchange == 'SH' else 'stock_order'}_{suffix}", f"{exchange.lower()}_stock_trade_{suffix}"


def _stream(reader: L2Reader, table: str, columns: str, day: date, symbols: str, end: str) -> dict[str, list[Row]]:
    rows = reader.query(f"""
        SELECT {columns} FROM {table}
        WHERE thscode IN ({symbols}) AND date_trade = '{day}'
          AND time_trade >= '09:15:00' AND time_trade < '{end}'
    """)
    result = defaultdict(list)
    for row in rows:
        result[row["thscode"]].append(row)
    return result


def _independent_market(client: ClickHouseClient, day: date, codes: set[str]) -> dict[str, tuple]:
    symbols = {ricequant_order_book_id(code): code for code in codes}
    joined = ", ".join(quote_literal(symbol) for symbol in sorted(symbols))
    rows = client.query(f"""
        SELECT order_book_id, toUnixTimestamp64Nano(datetime) AS event_ns, prev_close, open, volume
        FROM ricequant_stock_tick
        WHERE trading_date = toDate('{day}') AND order_book_id IN ({joined})
          AND datetime >= toDateTime64('{day} 09:15:00',9,'Asia/Shanghai')
          AND datetime <= toDateTime64('{day} 09:25:05',9,'Asia/Shanghai')
        ORDER BY order_book_id, datetime, tick_sequence, _ingest_time DESC
        LIMIT 1 BY order_book_id, datetime, tick_sequence
    """)
    ticks: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        row["event_ns"] = int(row["event_ns"])
        ticks[symbols[row["order_book_id"]]].append(row)
    result = {}
    for symbol in codes:
        price, shares = _opening_market(day, ticks[symbol])
        closes = {row["prev_close"] for row in ticks[symbol] if row["prev_close"] and row["prev_close"] > 0}
        result[symbol] = (next(iter(closes)) if len(closes) == 1 else None, price, shares)
    return result


def _reconstruct(exchange: str, orders: list[Row], trades: list[Row]) -> tuple[dict[OrderKey, AuctionOrder], list[tuple]]:
    events = []
    side_codes = {"B": "BUY", "S": "SELL"}
    for row in orders:
        when = _time_ms(row["time_trade"])
        channel = int(row["order_aisle"])
        if exchange == "SZ":
            index = int(row["order_index"])
            key = channel, index
            if str(row["order_form_type"]) != "2" or row["order_code"] not in side_codes:
                raise ReplayError("不支持的深市委托类型")
            order = AuctionOrder(key, when, index, side_codes[row["order_code"]],
                                 _ticks(row["order_price"]), int(row["order_volume"]))
        else:
            index, key = int(row["business_seq"]), (channel, int(row["original_order_seq"]))
            if row["order_type"] == "D":
                events.append((when, index, key, int(row["remain_order_volume"])))
                continue
            if row["order_type"] != "A" or row["order_direction"] not in side_codes:
                raise ReplayError("不支持的沪市委托类型")
            order = AuctionOrder(key, when, index, side_codes[row["order_direction"]],
                                 _ticks(row["order_price"]), int(row["remain_order_volume"]))
        events.append((when, index, key, order))

    matches = []
    for row in trades:
        when = _time_ms(row["time_trade"])
        channel = int(row["trade_channel"])
        if exchange == "SZ" and row["trade_code"] == "C":
            if when < OPEN_MS:
                references = [int(row[column]) for column in ("trade_buy_no", "trade_sell_no") if row[column]]
                if len(references) != 1:
                    raise ReplayError("深市撤单关联不唯一")
                events.append((when, int(row["trade_index"]), (channel, references[0]), int(row["trade_volume"])))
        elif OPEN_MS <= when < OPEN_MS + 1000:
            if exchange == "SZ" and row["trade_code"] != "F":
                raise ReplayError("不支持的深市撮合事件")
            matches.append((_ticks(row["trade_price"]), (channel, int(row["trade_buy_no"])),
                            (channel, int(row["trade_sell_no"])), int(row["trade_volume"])))
        elif when < OPEN_MS:
            raise ReplayError("竞价撮合前出现成交")

    book = {}
    for _, _, key, value in sorted(events, key=lambda event: event[:3]):
        if isinstance(value, AuctionOrder):
            if key in book or value.shares <= 0:
                raise ReplayError("重复或非正数委托")
            book[key] = value
        else:
            current = book.get(key)
            if current is None or not 0 < value <= current.shares:
                raise ReplayError("撤单量超过可用委托量")
            if current.shares == value:
                del book[key]
            else:
                book[key] = replace(current, shares=current.shares - value)
    return book, matches


def _own_candidates(book: dict[OrderKey, AuctionOrder], matches: list[tuple], order: Row) -> list[AuctionOrder]:
    submit = order["submitted_at"]
    accepted = order["accepted_at"]
    if submit is None or accepted is None:
        raise ReplayError("缺少发送或受理时间")
    lower = _time_ms(submit.isoformat()) - 1000
    upper = min(OPEN_MS, _time_ms(accepted.isoformat()) + 1000)
    side = {"买": "BUY", "卖": "SELL"}[order["side"]]
    limit = _ticks(order["limit_price"])
    match_sizes: dict[OrderKey, list[int]] = defaultdict(list)
    for _, buy, sell, volume in matches:
        match_sizes[buy if side == "BUY" else sell].append(volume)
    return [candidate for candidate in book.values()
            if candidate.side == side and candidate.price_ticks == limit and candidate.shares == order["order_qty"]
            and lower <= candidate.time_ms < upper
            and tuple(sorted(match_sizes[candidate.key])) == order["auction_fill_sizes"]]


def _validate_replay(book: dict[OrderKey, AuctionOrder], trades: list[tuple], exchange: str,
                     close: int, price: int, shares: int) -> None:
    if {trade_price for trade_price, *_ in trades} != {price} or sum(trade[-1] for trade in trades) != shares:
        raise ReplayError("逐笔撮合价量与基线不一致")
    replay = uncross(list(book.values()), exchange, close)
    if (replay.price_ticks, replay.shares) != (price, shares):
        raise ReplayError("回放未复现逐笔撮合价量")
    if Counter(replay.matches) != Counter((buy, sell, volume) for _, buy, sell, volume in trades):
        raise ReplayError("回放未复现逐笔成交配对")


def _impact_rows(day: date, exchange: str, own_orders: list[Row], order_rows: list[Row], trade_rows: list[Row],
                 independent: tuple) -> list[Row]:
    previous, observed_price, observed_shares = independent
    output = []
    for order in own_orders:
        notional = order["auction_fill_notional"]
        quantity = order["auction_fill_qty"]
        output.append({
            "交易日": day, "股票": order["stock_code"], "方向": order["side"], "成交状态": order["status"],
            "客户委托编号": order["client_order_id"],
            "报单时间": order["submitted_at"].isoformat(sep=" ") if order["submitted_at"] else order["initialized_at"],
            "委托限价": order["limit_price"], "委托股数": order["order_qty"], "我方竞价成交股数": quantity,
            "我方竞价成交均价": notional / quantity if notional is not None else None,
            "我方竞价成交额": notional, "独立行情竞价成交价": observed_price, "独立行情竞价成交股数": observed_shares,
        })
    try:
        if not order_rows:
            raise ReplayError("缺逐笔委托")
        if not trade_rows:
            raise ReplayError("缺逐笔成交")
        book, trades = _reconstruct(exchange, order_rows, trade_rows)
        trade_prices = {price for price, *_ in trades}
        shares = sum(volume for *_, volume in trades)
        if len(trade_prices) != 1 or shares <= 0:
            raise ReplayError("逐笔撮合价量不唯一或缺失")
        price = next(iter(trade_prices))
        for row in output:
            row.update(逐笔竞价成交价=price * CENT, 逐笔竞价成交股数=shares,
                       我方占竞价成交量_pct=round(Decimal(row["我方竞价成交股数"]) * 100 / shares, 6))
        if observed_price is not None and (_ticks(observed_price), observed_shares) != (price, shares):
            raise ReplayError("逐笔价量与独立行情不一致")
        close = _ticks(previous) if exchange == "SZ" else price
        _validate_replay(book, trades, exchange, close, price, shares)
    except (KeyError, TypeError, ValueError) as exc:
        for row in output:
            row.update(结果="无法验证", 原因=str(exc))
        return output

    candidates = []
    for row, order in zip(output, own_orders):
        try:
            if row["我方竞价成交均价"] != price * CENT:
                raise ReplayError("我方成交均价与逐笔撮合价不一致")
            options = _own_candidates(book, trades, order)
            if len(options) != 1:
                raise ReplayError(f"我方委托关联候选数={len(options)}")
            candidates.append(options[0])
        except (KeyError, TypeError, ValueError) as exc:
            candidates.append(None)
            row.update(结果="无法验证", 原因=str(exc))
    used = Counter(candidate.key for candidate in candidates if candidate is not None)
    for row, candidate in zip(output, candidates):
        if candidate is None:
            continue
        if used[candidate.key] != 1:
            row.update(结果="无法验证", 原因="交易所委托键被多个实盘委托匹配")
            continue
        row.update(交易所委托键=":".join(map(str, candidate.key)),
                   交易所委托时间=time(9, candidate.time_ms // 60000 % 60, candidate.time_ms // 1000 % 60,
                                          candidate.time_ms % 1000 * 1000).isoformat(timespec="milliseconds"))
        try:
            without = uncross([entry for key, entry in book.items() if key != candidate.key], exchange, close)
        except ValueError as exc:
            row.update(结果="无法验证", 原因=str(exc))
            continue
        row["移除委托后成交股数"] = without.shares
        if without.price_ticks is None:
            row.update(结果="反事实无成交")
            continue
        impact = Decimal(price - without.price_ticks) / without.price_ticks * 10_000
        row.update(
            移除委托后成交价=without.price_ticks * CENT,
            移除后价格变化_pct=round(Decimal(without.price_ticks - price) / price * 100, 8),
            原价相对移除后冲击_bps=round(impact, 6),
            有向冲击_bps=round(impact if row["方向"] == "买" else -impact, 6),
            结果="已验证",
        )
    return output


def _summaries(rows: list[Row], split: date) -> list[Row]:
    result = []
    for phase in ("全区间", "变更前", "变更后"):
        period = [row for row in rows if phase == "全区间" or (row["交易日"] < split) == (phase == "变更前")]
        for side in ("合计", "买", "卖"):
            for status in ("合计", "全成", "部成"):
                sample = [row for row in period if (side == "合计" or row["方向"] == side)
                          and (status == "合计" or row["成交状态"] == status)]
                if not sample:
                    continue
                valid = [row for row in sample if row["结果"] == "已验证"]
                no_match = sum(row["结果"] == "反事实无成交" for row in sample)
                total = sum(row["我方竞价成交额"] or 0 for row in sample)
                amount = sum(row["我方竞价成交额"] for row in valid)
                amount_fields = ("我方占竞价成交量_pct", "移除后价格变化_pct", "有向冲击_bps")
                means = [round(sum(row["我方竞价成交额"] * row[field] for row in valid) / amount, 6)
                         if amount else None for field in amount_fields]
                absolute = round(sum(row["我方竞价成交额"] * abs(row["有向冲击_bps"]) for row in valid) / amount, 6) if amount else None
                result.append(dict(zip(SUMMARY, [
                    phase, side, status, len(sample), len(valid) + no_match, no_match, len(valid),
                    sum(row["移除后价格变化_pct"] != 0 for row in valid),
                    sum(row["移除后价格变化_pct"] > 0 for row in valid),
                    sum(row["移除后价格变化_pct"] < 0 for row in valid),
                    round(amount / total * 100, 6) if total else None, amount, *means, absolute,
                ])))
    return result


def run(args: argparse.Namespace) -> None:
    access = DataAccess(load_config(args.config))
    l2 = L2Reader(args.l2_config)
    tables = l2.tables()
    covered = sorted(date.fromisoformat(f"{name[-9:-5]}-{name[-4:-2]}-{name[-2:]}")
                     for name in tables if name.startswith("stock_order_") and len(name) == 21 and name[-4:].isdigit())
    covered = [day for day in covered if all(set(_table_names(day, exchange)) <= tables for exchange in ("SH", "SZ"))]
    if not covered:
        raise ReplayError("阿里云未找到沪深齐全的逐笔交易日")
    start, end = args.start or covered[0], min(args.end or covered[-1], covered[-1])
    if start > end:
        raise ReplayError("查询日期晚于逐笔覆盖截止日")
    orders = query_opening_auction_order_summary(
        access.mysql("实盘"), account=args.account, trader=args.trader, start=start, end=end, fill_end=time(9, 26),
    )
    groups: dict[tuple[date, str], list[Row]] = defaultdict(list)
    for order in orders:
        if order["auction_fill_qty"] > 0 and order["side"] in ("买", "卖"):
            if not order["stock_code"] or order["stock_code"][-2:] not in ("SH", "SZ"):
                raise ReplayError("发现逐笔数据未支持的实盘成交标的")
            groups[date.fromisoformat(order["trade_date"]), order["stock_code"][-2:]].append(order)
    print(f"逐笔覆盖 {covered[0]} 至 {covered[-1]}；统计 {start} 至 {end}；实盘成交委托 {sum(map(len, groups.values()))}", flush=True)

    def replay(item):
        (day, exchange), day_orders = item
        codes = {order["stock_code"] for order in day_orders}
        joined = ", ".join(quote_literal(code) for code in sorted(codes))
        order_table, trade_table = _table_names(day, exchange)
        market = _independent_market(access.clickhouse, day, codes)
        market_orders = (_stream(l2, order_table, ORDER_COLUMNS[exchange], day, joined, "09:25:00")
                         if order_table in tables else {})
        market_trades = (_stream(l2, trade_table, TRADE_COLUMNS, day, joined, "09:25:01")
                         if trade_table in tables else {})
        return [row for code in sorted(codes) for row in _impact_rows(
            day, exchange, [order for order in day_orders if order["stock_code"] == code],
            market_orders.get(code, []), market_trades.get(code, []), market[code],
        )]

    with ThreadPoolExecutor(max_workers=4) as workers:
        rows = [row for group in workers.map(replay, sorted(groups.items())) for row in group]
    stem = f"opening_auction_order_impact_{start:%Y%m%d}_{end:%Y%m%d}"
    _write_rows(args.output / f"{stem}_detail.csv", rows, DETAIL)
    _write_rows(args.output / f"{stem}_summary.csv", _summaries(rows, args.split), SUMMARY)
    print(Counter((row["方向"], row["结果"], row.get("原因")) for row in rows))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--l2-config", type=Path, required=True)
    parser.add_argument("--account", default="8886569186")
    parser.add_argument("--trader", default="BIGQMT-PROD-001")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--split", type=date.fromisoformat, default=date(2026, 12, 9))
    parser.add_argument("--output", type=Path, default=Path("output"))
    run(parser.parse_args())


if __name__ == "__main__":
    main()
