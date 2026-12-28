"""Measure the opening auction impact of live price offsets using Wind L2 Parquet."""

from __future__ import annotations

import argparse
import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date, time
from decimal import Decimal
from pathlib import Path

from backtests.target_model_predictions.opening_uncross import uncross
from scripts.export_opening_auction_buy_matches import _write_rows
from scripts.export_opening_auction_order_impact import (
    CENT, ReplayError, _own_candidates, _reconstruct, _ticks, _validate_replay,
)
from strategies.opening_auction import auction_limit_price
from web.config import load_config
from web.db import DataAccess
from web.opening_auction_report import Row, query_opening_auction_order_summary

OPEN = 92500000
START = 91500000
RECORDED = re.compile(r"Recorded order instrument_id=(\d{6}\.(?:SH|SZ))\.BIGQMT side=(buy|sell)"
                      r" quantity=(\d+) .*? status=submitted .*? order_id=([^ ]+) intent_context=\{")
LOG_FIELDS = ("reference_price", "reference_ts_event", "auction_offset_bps", "limit_price",
              "price_limit_down", "price_limit_up")
LOG_VALUES = re.compile(r"(?:\{|, )(" + "|".join(LOG_FIELDS) + r")=([^,} ]+)")
BASE = (
    "交易日", "股票", "方向", "成交状态", "客户委托编号", "委托股数", "我方实成交股数", "我方实成交额",
    "原委托限价", "实盘加点_bp", "报单参考价", "参考行情时间_ns", "日志文件", "日志行号", "交易所委托号",
    "实际撮合价", "实际撮合量", "原样回放成交价", "原样回放成交量", "原样回放结果", "原因",
)
SCENARIOS = ("不加点直接报参考价", "参数0bp保留一跳")
REMOVE_OWN = "移除我方整笔委托"
RESULT = (
    "新委托限价", "复算撮合价", "复算撮合量", "复算我方成交股数", "复算价相对实际变化_bp", "加点有向冲击_bp", "结果",
)
DETAIL = (*BASE, "情景", *RESULT)
SUMMARY = (
    "情景", "方向", "实盘加点_bp", "样本数", "已验证复算数", "可比较价格数", "价格变化数",
    "无市场撮合数", "我方不再成交数", "我方成交减少笔数", "原实成交股数", "复算我方成交股数",
    "股数保留率_pct", "价格统计成交额覆盖_pct", "实成交额加权复算价变化_bp",
    "实成交额加权加点有向冲击_bp", "最大绝对价格变化_bp",
)


def _clock(value: int) -> str:
    hours, rest = divmod(value, 10_000_000)
    minutes, rest = divmod(rest, 100_000)
    seconds, millis = divmod(rest, 1000)
    return f"{hours:02}:{minutes:02}:{seconds:02}.{millis:03}"


def _yuan(value: int) -> Decimal:
    return Decimal(value).scaleb(-4)


def _wind_order(row: Row, exchange: str) -> Row | None:
    kind, side = row["委托类型"], row["委托代码"]
    index = row["交易所委托号"]
    price, shares = _yuan(row["委托价格"]), row["委托数量"]
    base = dict(time_trade=_clock(row["时间"]), order_aisle=0, order_price=price)
    if exchange == "SZ":
        if kind != "0" or side not in ("B", "S") or index <= 0:
            raise ReplayError("未知深市逐笔委托记录")
        return dict(base, order_index=index, order_volume=shares, order_form_type="2", order_code=side)
    if kind == "S" and index == 0 and price == shares == 0:
        return None
    if kind not in ("A", "D") or side not in ("B", "S") or index <= 0:
        raise ReplayError("未知沪市逐笔委托记录")
    return dict(base, order_type=kind, original_order_seq=index, remain_order_volume=shares,
                order_direction=side, business_seq=row["委托编号"])


def _wind_trade(row: Row, exchange: str) -> Row:
    kind = row["成交代码"]
    if exchange == "SZ" and kind not in ("0", "C"):
        raise ReplayError("未知深市逐笔成交记录")
    return dict(time_trade=_clock(row["时间"]), trade_channel=0, trade_index=row["成交编号"],
                trade_code="C" if kind == "C" else "F", trade_price=_yuan(row["成交价格"]),
                trade_volume=row["成交数量"], trade_buy_no=row["叫买序号"], trade_sell_no=row["叫卖序号"])


def _read_book(directory: Path, exchange: str) -> tuple:
    import pyarrow.parquet as pq

    def read(name: str, columns: list[str], lower: int, upper: int) -> list[Row]:
        return pq.read_table(directory / f"{name}.parquet", columns=columns,
                             filters=[("时间", ">=", lower), ("时间", "<", upper)]).to_pylist()

    orders = read("逐笔委托", ["时间", "委托编号", "交易所委托号", "委托类型", "委托代码", "委托价格", "委托数量"],
                  START, OPEN)
    trades = read("逐笔成交", ["时间", "成交编号", "成交代码", "成交价格", "成交数量", "叫买序号", "叫卖序号"],
                  START, OPEN + 1000)
    snapshots = read("行情", ["时间", "开盘价", "当日累计成交量", "前收盘"], OPEN, OPEN + 6000)
    quote = {(row["开盘价"], row["当日累计成交量"], row["前收盘"]) for row in snapshots
             if min(row["开盘价"], row["当日累计成交量"], row["前收盘"]) > 0}
    if len(quote) != 1:
        raise ReplayError("09:25 独立行情开盘价量或昨收缺失或不唯一")
    open_price, open_volume, previous = quote.pop()
    book, matches = _reconstruct(exchange, [entry for row in orders if (entry := _wind_order(row, exchange)) is not None],
                                 [_wind_trade(row, exchange) for row in trades])
    return book, matches, _ticks(_yuan(open_price)), int(open_volume), _ticks(_yuan(previous))


def _log_quotes(directory: Path, trader: str, day: str, ids: set[str]) -> dict[str, list[tuple]]:
    result = defaultdict(list)
    for path in sorted(directory.glob(f"{trader}_{day}_*.log")):
        with path.open(encoding="utf-8", errors="replace") as stream:
            for number, line in enumerate(stream, 1):
                if "Recorded order " not in line or "execution_phase=opening_auction," not in line:
                    continue
                match = RECORDED.search(line)
                if match is not None and match[4] in ids:
                    values = dict(LOG_VALUES.findall(line))
                    result[match[4]].append((match[1], match[2], int(match[3]), values, path.name, number))
    return result


def _prices(fields: dict[str, str], buy: bool) -> tuple[int, int, int]:
    reference, lower, upper, limit, offset = (Decimal(fields[field]) for field in
        ("reference_price", "price_limit_down", "price_limit_up", "limit_price", "auction_offset_bps"))
    if not all(value.is_finite() for value in (reference, lower, upper, limit, offset)):
        raise ReplayError("报单日志价格字段无效")
    if not 0 < lower <= upper or reference <= 0 or offset < 0:
        raise ReplayError("报单日志参考价、边界或加点无效")

    def strategy_price(bps: Decimal) -> int:
        price = auction_limit_price(float(reference), float(CENT), float(bps), buy=buy,
                                    lower=float(lower), upper=float(upper))
        return _ticks(round(price, 2))

    if strategy_price(offset) != _ticks(limit):
        raise ReplayError("原始加点公式未复现报单限价")
    return _ticks(limit), _ticks(round(float(min(upper, max(lower, reference))), 2)), strategy_price(Decimal(0))


def _run_order(order: Row, raw_root: Path, logs: list[tuple], *, remove_own: bool = False) -> list[Row]:
    day, code, side = order["trade_date"], order["stock_code"], order["side"]
    base = dict(交易日=day, 股票=code, 方向=side, 成交状态=order["status"], 客户委托编号=order["client_order_id"],
                委托股数=order["order_qty"], 我方实成交股数=order["auction_fill_qty"],
                我方实成交额=order["auction_fill_notional"], 原委托限价=order["limit_price"])
    scenarios = (REMOVE_OWN,) if remove_own else SCENARIOS
    output = [dict(base, 情景=scenario) for scenario in scenarios]

    def record(**values):
        for row in output:
            row.update(values)

    try:
        if side not in ("买", "卖") or code[-2:] not in ("SH", "SZ"):
            raise ReplayError("不支持的方向或交易所")
        if len(logs) != 1:
            raise ReplayError(f"关联到的竞价报单日志数={len(logs)}")
        symbol, log_side, log_qty, fields, filename, line = logs[0]
        buy = side == "买"
        if (symbol, log_side, log_qty) != (code, "buy" if buy else "sell", order["order_qty"]):
            raise ReplayError("报单日志标的、方向或数量与实盘委托不一致")
        record(日志文件=filename, 日志行号=line, 实盘加点_bp=Decimal(fields["auction_offset_bps"]),
               报单参考价=Decimal(fields["reference_price"]), 参考行情时间_ns=int(fields["reference_ts_event"]))
        limit, *new_limits = _prices(fields, buy)
        if limit != _ticks(order["limit_price"]):
            raise ReplayError("报单日志限价与实盘委托不一致")
        stamp = day.replace("-", "")
        exchange = code[-2:]
        book, matches, price, volume, previous = _read_book(raw_root / f"{stamp}.7z" / stamp / code, exchange)
        record(实际撮合价=price * CENT, 实际撮合量=volume)
        _validate_replay(book, matches, exchange, previous, price, volume)
        record(原样回放成交价=price * CENT, 原样回放成交量=volume, 原样回放结果="完全一致")
        if order["auction_fill_notional"] != price * CENT * order["auction_fill_qty"]:
            raise ReplayError("实盘成交均价与逐笔撮合价不一致")
        candidates = _own_candidates(book, matches, order)
        if len(candidates) != 1:
            raise ReplayError(f"交易所委托关联候选数={len(candidates)}")
        own = candidates[0]
        record(交易所委托号=own.key[1])
    except (KeyError, ArithmeticError, TypeError, ValueError, OSError) as exc:
        record(结果="无法验证", 原因=str(exc))
        return output

    for index, row in enumerate(output):
        modified = dict(book)
        if remove_own:
            del modified[own.key]
        else:
            new_limit = new_limits[index]
            row["新委托限价"] = new_limit * CENT
            if new_limit != own.price_ticks:
                modified[own.key] = replace(own, price_ticks=new_limit)
        try:
            result = uncross(list(modified.values()), exchange, previous)
        except ValueError as exc:
            row.update(结果="无法验证", 原因=str(exc))
            continue
        row.update(复算撮合量=result.shares, 复算我方成交股数=sum(result.fill_sizes(own.key)))
        if result.price_ticks is None:
            row["结果"] = "反事实无市场撮合"
            continue
        change = round(Decimal(result.price_ticks - price) * 10_000 / price, 6)
        row.update(复算撮合价=result.price_ticks * CENT, 复算价相对实际变化_bp=change,
                   加点有向冲击_bp=-change if buy else change, 结果="已复算")
    return output


def _summaries(rows: list[Row]) -> list[Row]:
    groups = defaultdict(list)
    for row in rows:
        for side in ("合计", row["方向"]):
            for offset in ("合计", row.get("实盘加点_bp", "未知")):
                groups[row["情景"], side, offset].append(row)
    output = []
    for group, sample in sorted(groups.items(), key=lambda item: tuple(map(str, item[0]))):
        valid = [row for row in sample if row["结果"] in ("已复算", "反事实无市场撮合")]
        priced = [row for row in valid if row["结果"] == "已复算"]
        base_qty = sum(row["我方实成交股数"] for row in valid)
        new_qty = sum(row["复算我方成交股数"] for row in valid)
        weights = sum(row["我方实成交额"] for row in priced)
        notional = sum(row["我方实成交额"] or 0 for row in sample)

        def weighted(field: str) -> Decimal | None:
            return round(sum(row["我方实成交额"] * row[field] for row in priced) / weights, 6) if weights else None

        output.append(dict(zip(SUMMARY, (
            *group, len(sample), len(valid), len(priced),
            sum(row["复算价相对实际变化_bp"] != 0 for row in priced), len(valid) - len(priced),
            sum(row["复算我方成交股数"] == 0 for row in valid),
            sum(row["复算我方成交股数"] < row["我方实成交股数"] for row in valid),
            base_qty, new_qty, round(Decimal(new_qty) * 100 / base_qty, 6) if base_qty else None,
            round(weights * 100 / notional, 6) if notional else None,
            weighted("复算价相对实际变化_bp"), weighted("加点有向冲击_bp"),
            max((abs(row["复算价相对实际变化_bp"]) for row in priced), default=None),
        ))))
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-root", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--account", default="8886569186")
    parser.add_argument("--trader", default="BIGQMT-PROD-001")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--remove-own", action="store_true", help="Remove the entire live order instead of repricing it")
    args = parser.parse_args()
    if args.end < args.start or not args.raw_root.is_dir() or not args.logs.is_dir():
        parser.error("supply an ordered date interval and existing input directories")
    mysql = DataAccess(load_config(args.config)).mysql("实盘")
    orders = [row for row in query_opening_auction_order_summary(
        mysql, account=args.account, trader=args.trader, start=args.start, end=args.end, fill_end=time(9, 26),
    ) if row["auction_fill_qty"] > 0]
    if not orders:
        raise ReplayError("没有实盘竞价成交样本")
    stock_days = {(row["trade_date"], row["stock_code"]) for row in orders}
    if len(stock_days) != len(orders):
        raise ReplayError("同一股票日有多笔成交委托；单笔改价和整组改价不能混为一谈")
    days = sorted({row["trade_date"] for row in orders})
    quotes = {day: _log_quotes(args.logs, args.trader, day,
                               {row["client_order_id"] for row in orders if row["trade_date"] == day}) for day in days}
    print(f"{len(days)} trading days; {len(orders)} live filled orders", flush=True)

    def replay(order: Row) -> list[Row]:
        return _run_order(order, args.raw_root, quotes[order["trade_date"]].get(order["client_order_id"], []),
                          remove_own=args.remove_own)

    with ThreadPoolExecutor(max_workers=4) as workers:
        output = [row for batch in workers.map(replay, orders) for row in batch]
    mode = "remove_own" if args.remove_own else "offset"
    stem = f"opening_auction_{mode}_impact_{args.start:%Y%m%d}_{args.end:%Y%m%d}"
    _write_rows(args.output / f"{stem}_detail.csv", output, DETAIL)
    _write_rows(args.output / f"{stem}_summary.csv", _summaries(output), SUMMARY)
    print(Counter((row["情景"], row["结果"], row.get("原因")) for row in output))


if __name__ == "__main__":
    main()
