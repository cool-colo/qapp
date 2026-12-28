"""Replay opening auctions with unchanged orders or hypothetical order reductions."""

from __future__ import annotations

import argparse
import csv
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from statistics import median

from backtests.target_model_predictions.opening_uncross import AuctionOrder, OrderKey, uncross
from scripts.export_opening_auction_buy_matches import _write_rows
from scripts.export_opening_auction_order_impact import (
    CENT, DETAIL, ORDER_COLUMNS, TRADE_COLUMNS, L2Reader, ReplayError, _independent_market,
    _reconstruct, _stream, _table_names, _ticks, _time_ms, _validate_replay,
)
from web.config import load_config
from web.db import ClickHouseClient, quote_literal
from web.opening_auction_report import Row

BASE_COLUMNS = DETAIL[:DETAIL.index("移除委托后成交价")]
COUNTERPARTY = (
    "目标延时_ms", "实际延时_ms", "对手委托键", "对手委托限价", "对手有效股数", "对手扣减股数",
    "对手剩余股数", "历史与我方直接配对股数", "我方移除股数", "复算成交价", "复算成交股数",
    "复算我方成交股数", "复算价格变化_pct", "复算价格变化_bps", "复算结果", "复算原因",
)
SUMMARY = (
    "阶段", "方向", "目标延时_ms", "样本委托数", "找到对手数", "对手曾与我方成交数", "可计算价格数",
    "复算无成交数", "撮合价变化数", "实际延时中位数_ms", "实际延时最大值_ms",
    "可计算成交额", "覆盖成交额_pct", "成交额加权复算价格变化_bps",
)
PARTICIPATION_SUMMARY = (*SUMMARY[:3], "委托占比档", *SUMMARY[3:])
UNCHANGED_DETAIL = (
    "交易日", "股票", "实盘成交委托数", "实盘竞价成交额", "有效委托数",
    "逐笔竞价成交价", "独立行情竞价成交价", "复算成交价", "复算价格变化_bps",
    "逐笔竞价成交股数", "独立行情竞价成交股数", "复算成交股数", "复算成交量差",
    "成交配对一致", "复算结果", "复算原因",
)
UNCHANGED_SUMMARY = (
    "股票日数", "实盘成交委托数", "完全一致股票日数", "可比较价格股票日数", "价格不一致股票日数",
    "成交量不一致股票日数", "实际成交额加权价格变化_bps", "最大绝对价格变化_bps",
)


def _key(row: Row) -> OrderKey:
    channel, index = row["交易所委托键"].split(":")
    return int(channel), int(index)


def _eligible(book: dict[OrderKey, AuctionOrder], own: AuctionOrder, known_own: set[OrderKey],
              price: int, quantity: int) -> list[AuctionOrder]:
    return sorted(
        (order for order in book.values()
         if order.key not in known_own and order.side != own.side and order.shares >= quantity
         and (order.price_ticks < price if order.side == "SELL" else order.price_ticks > price)
         and (order.time_ms > own.time_ms or (order.time_ms == own.time_ms
              and order.key[0] == own.key[0] and order.sequence > own.sequence))),
        key=lambda order: (order.time_ms, order.sequence, order.key),
    )


def _scenarios(row: Row, book: dict[OrderKey, AuctionOrder], known_own: set[OrderKey],
               pair_shares: Counter, exchange: str, close: int,
               delays: tuple[int, ...], max_extra_ms: int | None, *, remove_own: bool = False) -> list[Row]:
    own = book[_key(row)]
    quantity = int(row["我方竞价成交股数"])
    price = _ticks(row["逐笔竞价成交价"])
    if (own.side != {"买": "BUY", "卖": "SELL"}[row["方向"]] or own.shares != int(row["委托股数"])
            or own.price_ticks != _ticks(row["委托限价"]) or own.time_ms != _time_ms(row["交易所委托时间"])):
        raise ReplayError("我方委托与基线不一致")
    if not 0 < quantity <= own.shares:
        raise ReplayError("我方竞价成交股数不合法")
    eligible = _eligible(book, own, known_own, price, quantity)
    output = []
    for delay in delays:
        scenario = dict(row, 目标延时_ms=delay)
        output.append(scenario)
        counter = next((order for order in eligible if order.time_ms - own.time_ms >= delay), None)
        if counter is None or (max_extra_ms is not None and counter.time_ms - own.time_ms > delay + max_extra_ms):
            scenario.update(复算结果="没有合格对手")
            continue
        remaining_shares = counter.shares - quantity
        scenario.update(
            实际延时_ms=counter.time_ms - own.time_ms, 对手委托键=":".join(map(str, counter.key)),
            对手委托限价=counter.price_ticks * CENT, 对手有效股数=counter.shares, 对手扣减股数=quantity,
            对手剩余股数=remaining_shares, 我方移除股数=own.shares if remove_own else 0,
            历史与我方直接配对股数=pair_shares[(own.key, counter.key) if own.side == "BUY" else (counter.key, own.key)],
        )
        removed_keys = {counter.key, own.key} if remove_own else {counter.key}
        modified = [order for order in book.values() if order.key not in removed_keys]
        if remaining_shares:
            modified.append(replace(counter, shares=remaining_shares))
        try:
            result = uncross(modified, exchange, close)
        except ValueError as exc:
            scenario.update(复算结果="无法验证", 复算原因=str(exc))
            continue
        scenario["复算成交股数"] = result.shares
        scenario["复算我方成交股数"] = sum(result.fill_sizes(own.key))
        if result.price_ticks is None:
            scenario.update(复算结果="反事实无成交")
            continue
        change = Decimal(result.price_ticks - price) / price
        scenario.update(
            复算成交价=result.price_ticks * CENT,
            复算价格变化_pct=round(change * 100, 8),
            复算价格变化_bps=round(change * 10_000, 6),
            复算结果="已复算",
        )
    return output


def _replay(rows: list[Row], exchange: str, orders: list[Row], trades: list[Row],
            independent: tuple, delays: tuple[int, ...], max_extra_ms: int | None, *,
            remove_own: bool = False) -> list[Row]:
    def failed(row: Row, reason: str) -> list[Row]:
        return [dict(row, 目标延时_ms=delay, 复算结果="无法验证", 复算原因=reason) for delay in delays]

    try:
        previous, observed_price, observed_shares = independent
        price, shares = _ticks(observed_price), int(observed_shares)
        close = _ticks(previous) if exchange == "SZ" else price
        book, actual = _reconstruct(exchange, orders, trades)
        _validate_replay(book, actual, exchange, close, price, shares)
    except (KeyError, TypeError, ValueError) as exc:
        return [scenario for row in rows for scenario in failed(row, str(exc))]
    pair_shares: Counter = Counter()
    fill_sizes: Counter = Counter()
    for _, buy, sell, volume in actual:
        pair_shares[buy, sell] += volume
        fill_sizes[buy] += volume
        fill_sizes[sell] += volume
    known_own = {_key(row) for row in rows if row["交易所委托键"]}
    output = []
    for row in rows:
        try:
            if row["结果"] not in ("已验证", "反事实无成交"):
                raise ReplayError("前次单边回放未验证")
            if (_ticks(row["逐笔竞价成交价"]), int(row["逐笔竞价成交股数"])) != (price, shares):
                raise ReplayError("逐笔撮合价量与前次回放不一致")
            if fill_sizes[_key(row)] != int(row["我方竞价成交股数"]):
                raise ReplayError("逐笔成交股数与我方实成交量不一致")
            output.extend(_scenarios(row, book, known_own, pair_shares, exchange, close, delays, max_extra_ms,
                                     remove_own=remove_own))
        except (KeyError, TypeError, ValueError) as exc:
            output.extend(failed(row, str(exc)))
    return output


def _unchanged(rows: list[Row], exchange: str, orders: list[Row], trades: list[Row], independent: tuple) -> Row:
    previous, observed_price, observed_shares = independent
    output = {
        "交易日": rows[0]["交易日"], "股票": rows[0]["股票"], "实盘成交委托数": len(rows),
        "实盘竞价成交额": sum(Decimal(row["我方竞价成交额"] or 0) for row in rows),
        "独立行情竞价成交价": observed_price, "独立行情竞价成交股数": observed_shares,
    }
    try:
        book, actual = _reconstruct(exchange, orders, trades)
        output["有效委托数"] = len(book)
        close = _ticks(previous) if exchange == "SZ" else 0
        replay = uncross(list(book.values()), exchange, close)
        output.update(复算成交价=replay.price_ticks * CENT if replay.price_ticks is not None else None,
                      复算成交股数=replay.shares)
        prices = {price for price, *_ in actual}
        if len(prices) != 1:
            raise ReplayError("逐笔撮合价不唯一或缺失")
        price = next(iter(prices))
        shares = sum(volume for *_, volume in actual)
        same_pairs = Counter(replay.matches) == Counter((buy, sell, volume) for _, buy, sell, volume in actual)
        output.update(逐笔竞价成交价=price * CENT, 逐笔竞价成交股数=shares, 复算成交量差=replay.shares - shares,
                      成交配对一致=same_pairs)
        if replay.price_ticks is not None:
            output["复算价格变化_bps"] = round(Decimal(replay.price_ticks - price) * 10_000 / price, 6)
        if (replay.price_ticks, replay.shares) != (price, shares) or not same_pairs:
            raise ReplayError("复算与逐笔撮合价量或配对不一致")
        if (_ticks(observed_price), observed_shares) != (price, shares):
            raise ReplayError("逐笔撮合价量与独立行情不一致")
        output["复算结果"] = "完全一致"
    except (KeyError, TypeError, ValueError) as exc:
        output.update(复算结果="未通过核对", 复算原因=str(exc))
    return output


def _unchanged_summary(rows: list[Row]) -> Row:
    comparable = [row for row in rows if row.get("复算价格变化_bps") is not None]
    total = sum(row["实盘竞价成交额"] for row in comparable)
    weighted = sum(row["实盘竞价成交额"] * row["复算价格变化_bps"] for row in comparable)
    return dict(zip(UNCHANGED_SUMMARY, (
        len(rows), sum(row["实盘成交委托数"] for row in rows),
        sum(row["复算结果"] == "完全一致" for row in rows), len(comparable),
        sum("逐笔竞价成交价" in row and row["复算成交价"] != row["逐笔竞价成交价"] for row in rows),
        sum(row.get("复算成交量差", 0) != 0 for row in rows),
        round(weighted / total, 6) if total else None,
        max((abs(row["复算价格变化_bps"]) for row in comparable), default=None),
    )))


def _summarize_sample(phase: str, side: str, delay: int, sample: list[Row]) -> Row:
    found = [row for row in sample if "对手委托键" in row]
    valid = [row for row in found if row["复算结果"] == "已复算"]
    lags = [row["实际延时_ms"] for row in found]
    total = sum(Decimal(row["我方竞价成交额"]) for row in sample)
    amount = sum(Decimal(row["我方竞价成交额"]) for row in valid)
    change = sum(Decimal(row["我方竞价成交额"]) * row["复算价格变化_bps"] for row in valid)
    return dict(zip(SUMMARY, (
        phase, side, delay, len(sample), len(found), sum(row["历史与我方直接配对股数"] > 0 for row in found),
        len(valid), sum(row["复算结果"] == "反事实无成交" for row in found),
        sum(row["复算价格变化_bps"] != 0 for row in valid),
        median(lags) if lags else None, max(lags, default=None),
        amount, round(amount * 100 / total, 6) if total else None,
        round(change / amount, 6) if amount else None,
    )))


def _summaries(rows: list[Row], delays: tuple[int, ...], split: date,
               bands: tuple[Decimal, ...] | None = None) -> list[Row]:
    stats = []
    for phase in ("全区间", "变更前", "变更后"):
        period = [row for row in rows if phase == "全区间" or
                  (row["交易日"] < split.isoformat()) == (phase == "变更前")]
        for side in ("买", "卖"):
            for delay in delays:
                sample = [row for row in period if row["方向"] == side and row["目标延时_ms"] == delay]
                if not sample:
                    continue
                if bands is None:
                    stats.append(_summarize_sample(phase, side, delay, sample))
                    continue
                by_band = defaultdict(list)
                for row in sample:
                    volume = Decimal(row["逐笔竞价成交股数"] or 0)
                    band = None
                    if volume > 0:
                        order_percent = Decimal(row["委托股数"]) * 100
                        band = next((index for index, upper in enumerate(bands) if order_percent <= upper * volume), len(bands))
                    by_band[band].append(row)
                labels = [f"≤{bands[0]:f}%"]
                labels.extend(f">{lower:f}%–{upper:f}%" for lower, upper in zip(bands, bands[1:]))
                labels.append(f">{bands[-1]:f}%")
                stats.extend(dict(_summarize_sample(phase, side, delay, by_band[index]), 委托占比档=label)
                             for index, label in enumerate(labels))
                if by_band[None]:
                    stats.append(dict(_summarize_sample(phase, side, delay, by_band[None]), 委托占比档="不可计算"))
    return stats


def run(args: argparse.Namespace) -> None:
    with args.baseline.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows or not set(DETAIL) <= rows[0].keys():
        raise ReplayError("基线 CSV 为空或缺少单边逐笔回放字段")
    groups: dict[tuple[date, str], list[Row]] = defaultdict(list)
    for row in rows:
        groups[date.fromisoformat(row["交易日"]), row["股票"][-2:]].append(row)
    l2 = L2Reader(args.l2_config)
    tables = l2.tables()
    market_client = ClickHouseClient(load_config(args.config).clickhouse)
    delays = tuple(sorted(set(args.delay_ms)))

    def replay(item: tuple) -> list[Row]:
        (day, exchange), day_rows = item
        codes = {row["股票"] for row in day_rows}
        joined = ", ".join(quote_literal(code) for code in sorted(codes))
        order_table, trade_table = _table_names(day, exchange)
        market = _independent_market(market_client, day, codes)
        orders = _stream(l2, order_table, ORDER_COLUMNS[exchange], day, joined, "09:25:00") if order_table in tables else {}
        trades = _stream(l2, trade_table, TRADE_COLUMNS, day, joined, "09:25:01") if trade_table in tables else {}
        result = []
        for code in sorted(codes):
            data = ([row for row in day_rows if row["股票"] == code], exchange,
                    orders.get(code, []), trades.get(code, []), market[code])
            if args.unchanged:
                result.append(_unchanged(*data))
            else:
                result.extend(_replay(*data, delays, args.max_extra_ms, remove_own=args.remove_own))
        return result

    with ThreadPoolExecutor(max_workers=4) as workers:
        output = [row for batch in workers.map(replay, sorted(groups.items())) for row in batch]
    start, end = min(groups)[0], max(groups)[0]
    if args.unchanged:
        stem = f"opening_auction_unchanged_replay_{start:%Y%m%d}_{end:%Y%m%d}"
        _write_rows(args.output / f"{stem}_detail.csv", output, UNCHANGED_DETAIL)
        summary = _unchanged_summary(output)
        _write_rows(args.output / f"{stem}_summary.csv", [summary], UNCHANGED_SUMMARY)
        print(summary)
        return
    mode = "both" if args.remove_own else "only"
    stem = f"opening_auction_counterparty_{mode}_strict_impact_{start:%Y%m%d}_{end:%Y%m%d}"
    columns = (*BASE_COLUMNS, *COUNTERPARTY)
    _write_rows(args.output / f"{stem}_detail.csv", [{column: row.get(column) for column in columns} for row in output], columns)
    _write_rows(args.output / f"{stem}_summary.csv", _summaries(output, delays, args.split), SUMMARY)
    _write_rows(args.output / f"{stem}_by_delay_participation_summary.csv",
                _summaries(output, delays, args.split, args.participation_bands_pct), PARTICIPATION_SUMMARY)
    print(Counter((row["目标延时_ms"], row["方向"], row["复算结果"]) for row in output))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True, help="Detail CSV from the single-order replay")
    parser.add_argument("--l2-config", type=Path, required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--delay-ms", type=int, nargs="+", default=(0, 100, 200, 500))
    parser.add_argument("--max-extra-ms", type=int, help="Reject candidates later than target plus this tolerance")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--remove-own", action="store_true", help="Remove the full live order as well as the response shares")
    mode.add_argument("--unchanged", action="store_true", help="Replay the original book without selecting or removing orders")
    parser.add_argument("--participation-bands-pct", nargs="+", default=("1", "5", "10", "20", "100"),
                        help="Increasing upper bounds for own order shares as a percentage of the original auction volume")
    parser.add_argument("--split", type=date.fromisoformat, default=date(2026, 12, 9))
    parser.add_argument("--output", type=Path, default=Path("output"))
    args = parser.parse_args()
    if min(args.delay_ms) < 0 or (args.max_extra_ms is not None and args.max_extra_ms < 0):
        parser.error("delays and tolerance must be nonnegative")
    try:
        args.participation_bands_pct = tuple(Decimal(bound) for bound in args.participation_bands_pct)
    except InvalidOperation:
        parser.error("participation bounds must be numbers")
    bounds = args.participation_bands_pct
    if any(not bound.is_finite() or bound <= 0 for bound in bounds) or tuple(sorted(set(bounds))) != bounds:
        parser.error("participation bounds must be finite, positive, and strictly increasing")
    run(args)


if __name__ == "__main__":
    main()
