"""Export fully filled opening-auction buys and sells with same-day matched stocks."""

from __future__ import annotations

import argparse
import csv
from bisect import bisect_left
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, time
from decimal import Decimal, InvalidOperation
from operator import itemgetter
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import pandas as pd

from backtests.data_providers.clickhouse_model_predictions import (
    normalize_prediction_frame,
    normalize_stock_code,
    rank_daily_predictions,
)
from web.config import load_config
from web.db import ClickHouseClient, DataAccess, quote_literal, quote_qualified_table, ricequant_order_book_id
from web.opening_auction_report import (
    OPEN,
    MarketKey,
    NS_PER_SECOND,
    Row,
    _clock,
    _epoch_ns,
    _opening_market,
    _ricequant_indicative,
    query_opening_auction_order_summary,
)

FILL_END = time(9, 26)
TICK_START = time(9, 15)
TICK_END = time(9, 25, 5)
DEFAULT_TICK_CUTOFFS = tuple(time(9, 24, second) for second in range(45, 60))
RETURN_CUTOFFS = tuple(time(9, 24, second) for second in (55, 57, 59))
RETURN_LABELS = (*(f"{cutoff}前" for cutoff in RETURN_CUTOFFS), "撮合前最后有效")
ROLES = ("实成交股", "对照股")
SIDES = {"买": "买入", "卖": "卖出"}
METRICS = ("总市值", "平均换手率", "排名", "分数")
BASE_COLUMNS = (
    "交易日", "方向", "信号日期", "委托笔数", "委托股数", "实成交股数", "账户成交均价", "账户成交额",
    *(f"{role}_{metric}" for role in ROLES for metric in ("代码", *METRICS)),
    "总市值差_pct", "总市值绝对差_pct", "平均换手率差_pct", "平均换手率绝对差_pct", "排名差", "排名绝对差",
    "匹配状态",
)
FIXED_FIELDS = {"虚拟成交价": "rq_price", "虚拟成交量": "rq_qty"}
INDICATIVE_FIELDS = {"时间": "rq_time", **FIXED_FIELDS}
OPEN_FIELDS = {"时间": "rq_time", "成交价": "rq_price", "成交量": "rq_qty"}
WINDOW_PRIOR_LABEL = "窗口前最近有效"
OPEN_LABEL = "09:25撮合"


@dataclass(frozen=True)
class SignalSource:
    start: date
    end: date
    table: str


def parse_signal_source(value: str) -> SignalSource:
    try:
        interval, qualified = value.split("=", 1)
        start_text, end_text = interval.split("..", 1)
        database, table = qualified.split(".")
        start, end = date.fromisoformat(start_text), date.fromisoformat(end_text)
        if start > end or not database or not table:
            raise ValueError(value)
        return SignalSource(start, end, quote_qualified_table(database, table))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected START..END=DATABASE.TABLE with an ordered date range") from exc


def parse_threshold(value: str) -> Decimal:
    try:
        threshold = Decimal(value)
        if threshold.is_finite() and threshold >= 0:
            return threshold
    except InvalidOperation:
        pass
    raise argparse.ArgumentTypeError("expected a finite, nonnegative percentage")


def parse_tick_cutoff(value: str) -> time:
    try:
        cutoff = time.fromisoformat(value)
        if cutoff.tzinfo is None and cutoff.isoformat(timespec="seconds") == value and TICK_START < cutoff < OPEN:
            return cutoff
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected a Shanghai HH:MM:SS strictly between 09:15:00 and 09:25:00")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First trade date, inclusive.")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="Last trade date, inclusive.")
    parser.add_argument("--source", required=True, help="MySQL source name in the dashboard config.")
    parser.add_argument("--account", required=True)
    parser.add_argument("--trader", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summary-output", type=Path, help="Optional trade-notional-weighted summary CSV.")
    parser.add_argument("--submitted", action="store_true", help="Include submitted orders with partial or zero auction fills.")
    parser.add_argument("--order-weighted-summary-output", type=Path,
                        help="Optional limit-price × order-quantity weighted summary for --submitted.")
    parser.add_argument("--config", type=Path, help="Dashboard connection config (default: web/config.yaml).")
    parser.add_argument("--signal-source", action="append", type=parse_signal_source, required=True,
                        metavar="START..END=DATABASE.TABLE", help="Signal table active on these trade dates. Repeat for switches.")
    parser.add_argument("--excluded-stock-code", action="append", default=[], type=normalize_stock_code,
                        help="Stock excluded before ranking by the strategy. Repeat as needed.")
    parser.add_argument("--max-market-cap-diff-pct", type=parse_threshold, default=Decimal(20))
    parser.add_argument("--max-liquidity-diff-pct", type=parse_threshold, default=Decimal(20))
    parser.add_argument("--max-rank-diff", type=int, default=50)
    parser.add_argument("--turnover-days", type=int, default=5)
    parser.add_argument("--tick-cutoff", action="append", type=parse_tick_cutoff, metavar="HH:MM:SS",
                        help="Repeat for each fixed tick second (default: every second from 09:24:45 to 09:24:59).")
    return parser


def collect_samples(
    orders: list[Row], *, include_submitted: bool = False,
) -> tuple[dict[date, dict[str, list[Row]]], set[MarketKey]]:
    by_side: dict[tuple[date, str, str], list[Row]] = defaultdict(list)
    submitted = set()
    for order in orders:
        code = normalize_stock_code(order["stock_code"])
        if not code:
            continue
        key = date.fromisoformat(order["trade_date"]), code
        if order["auction_submitted"]:
            submitted.add(key)
        if order["side"] in SIDES and (not include_submitted or order["auction_submitted"]):
            by_side[*key, order["side"]].append(order)
    samples: dict[date, dict[str, list[Row]]] = defaultdict(lambda: defaultdict(list))
    for (day, code, side), stock_orders in by_side.items():
        full = all(order["order_qty"] and order["auction_fill_qty"] == order["order_qty"] for order in stock_orders)
        if not include_submitted and not full:
            continue
        filled = sum(order["auction_fill_qty"] for order in stock_orders)
        notionals = [order["auction_fill_notional"] for order in stock_orders]
        notional = sum(notionals) if all(value is not None for value in notionals) else None
        sample = {
            "方向": SIDES[side], "委托笔数": len(stock_orders),
            "委托股数": sum(order["order_qty"] or 0 for order in stock_orders), "实成交股数": filled,
            "账户成交均价": notional / filled if notional is not None and filled else None,
            "账户成交额": notional,
        }
        if include_submitted:
            order_amounts = [Decimal(str(order["limit_price"])) * order["order_qty"]
                             for order in stock_orders if order["limit_price"] and order["order_qty"]]
            sample.update(
                竞价成交状态="全成" if full else "部成" if filled else "未成",
                账户委托额=sum(order_amounts) if len(order_amounts) == len(stock_orders) else None,
            )
        samples[day][code].append(sample)
    return samples, submitted


def _calendar(clickhouse: ClickHouseClient, first: date, last: date, lookback: int) -> list[date]:
    rows = clickhouse.query(f"""
        SELECT DISTINCT toString(cal_date) AS trade_day
        FROM dwd_trade_calendar
        WHERE exchange = 'SSE' AND is_open = 1 AND cal_date BETWEEN toDate('{first}') AND toDate('{last}')
        UNION ALL
        SELECT trade_day FROM (
            SELECT DISTINCT toString(cal_date) AS trade_day
            FROM dwd_trade_calendar
            WHERE exchange = 'SSE' AND is_open = 1 AND cal_date < toDate('{first}')
            ORDER BY trade_day DESC LIMIT {lookback}
        )
    """)
    return sorted(date.fromisoformat(row["trade_day"]) for row in rows)


def _signal_tables(days: list[date], sources: list[SignalSource]) -> dict[date, str]:
    result = {}
    for day in days:
        matches = [source.table for source in sources if source.start <= day <= source.end]
        if len(matches) != 1:
            raise ValueError(f"{day} requires exactly one --signal-source interval")
        result[day] = matches[0]
    return result


def _predictions(
    clickhouse: ClickHouseClient, tables: dict[date, str], prior: dict[date, list[date]], excluded: list[str],
) -> dict[date, dict[str, Row]]:
    batches: dict[str, dict[date, date]] = defaultdict(dict)
    result: dict[date, dict[str, Row]] = {day: {} for day in tables}
    for day, table in tables.items():
        if prior[day]:
            batches[table][prior[day][-1]] = day
    for table, signal_days in batches.items():
        dates = ", ".join(f"toDate('{day}')" for day in sorted(signal_days))
        rows = clickhouse.query(f"""
            SELECT stock_code, toString(pred_date) AS date, score
            FROM {table} WHERE pred_date IN ({dates})
        """)
        frame = normalize_prediction_frame(pd.DataFrame(rows))
        ranked = rank_daily_predictions(frame.loc[~frame["stock_code"].isin(excluded)])
        for prediction in ranked.itertuples(index=False):
            result[signal_days[prediction.date.date()]][prediction.stock_code] = {
                "排名": prediction.rank, "分数": prediction.score,
            }
    return result


def _metric_value(raw) -> Decimal | None:
    if raw is None:
        return None
    value = Decimal(str(raw))
    return value if value.is_finite() and value >= 0 else None


def _daily_metrics(
    clickhouse: ClickHouseClient, day: date, prior: list[date], codes: set[str], lookback: int,
) -> dict[str, Row]:
    dates = ", ".join(f"toDate('{session}')" for session in [*prior, day])
    symbols = ", ".join(quote_literal(code) for code in sorted(codes))
    daily = {}
    for row in clickhouse.query(f"""
        SELECT toString(trade_date) AS trade_day, source_code, total_mv, turn_over
        FROM dws_stock_factor_wide WHERE trade_date IN ({dates}) AND source_code IN ({symbols})
    """):
        key = date.fromisoformat(row["trade_day"]), row["source_code"]
        if key in daily:
            raise ValueError(f"duplicate market factor row for {key}")
        daily[key] = row
    result = {}
    for code in codes:
        cap = _metric_value(daily.get((day, code), {}).get("total_mv"))
        rates = [_metric_value(daily.get((session, code), {}).get("turn_over")) for session in prior]
        turnover_sum = sum(rates) if len(rates) == lookback and all(rate is not None for rate in rates) else None
        result[code] = {
            "总市值": cap * 10_000 if cap else None,
            "平均换手率": turnover_sum / lookback / 100 if turnover_sum is not None else None,
            "turnover_sum": turnover_sum,
        }
    return result


def _match_rows(
    day: date, signal_date: date | None, samples: dict[str, list[Row]], submitted: set[MarketKey],
    predictions: dict[str, Row], metrics: dict[str, Row], args: argparse.Namespace,
) -> list[tuple[Row, str, str | None]]:
    rows = []
    candidates = [(code, values | metrics[code]) for code, values in predictions.items()
                  if code in metrics and (day, code) not in submitted]
    for code, stock_samples in sorted(samples.items()):
        base = predictions.get(code, {}) | metrics[code]
        row = {
            "交易日": day, "信号日期": signal_date, f"{ROLES[0]}_代码": code,
            **{f"{ROLES[0]}_{metric}": base.get(metric) for metric in METRICS},
        }
        missing = []
        if "排名" not in base:
            missing.append("缺信号排名")
        if not base["总市值"]:
            missing.append("缺总市值")
        if not base["平均换手率"]:
            missing.append("缺有效换手率")
        if missing:
            rows.extend((row | sample | {"匹配状态": "、".join(missing)}, code, None) for sample in stock_samples)
            continue
        found = False
        for peer, comparison in candidates:
            if peer == code or comparison["总市值"] is None or comparison["平均换手率"] is None:
                continue
            rank_gap = comparison["排名"] - base["排名"]
            cap_gap = (comparison["总市值"] - base["总市值"]) * 100
            liquidity_gap = (comparison["turnover_sum"] - base["turnover_sum"]) * 100
            if (abs(rank_gap) > args.max_rank_diff
                    or abs(cap_gap) > base["总市值"] * args.max_market_cap_diff_pct
                    or abs(liquidity_gap) > base["turnover_sum"] * args.max_liquidity_diff_pct):
                continue
            found = True
            cap_pct = cap_gap / base["总市值"]
            liquidity_pct = liquidity_gap / base["turnover_sum"]
            matched = row | {
                "对照股_代码": peer,
                **{f"对照股_{metric}": comparison[metric] for metric in METRICS},
                "总市值差_pct": cap_pct, "总市值绝对差_pct": abs(cap_pct),
                "平均换手率差_pct": liquidity_pct, "平均换手率绝对差_pct": abs(liquidity_pct),
                "排名差": rank_gap, "排名绝对差": abs(rank_gap), "匹配状态": "已匹配",
            }
            rows.extend((matched | sample, code, peer) for sample in stock_samples)
        if not found:
            rows.extend((row | sample | {"匹配状态": "无匹配"}, code, None) for sample in stock_samples)
    return rows


def _market_ticks(clickhouse: ClickHouseClient, day: date, codes: set[str]) -> dict[str, list[Row]]:
    by_rq = {ricequant_order_book_id(code): code for code in codes}
    symbols = ", ".join(quote_literal(code) for code in sorted(by_rq))
    ticks: dict[str, list[Row]] = defaultdict(list)
    rows = clickhouse.query(f"""
        SELECT order_book_id, toUnixTimestamp64Nano(datetime) AS event_ns,
               open, volume, b1, a1, b1_v, a1_v
        FROM ricequant_stock_tick
        WHERE trading_date = toDate('{day}') AND order_book_id IN ({symbols})
          AND datetime >= toDateTime64('{day} {TICK_START}', 9, 'Asia/Shanghai')
          AND datetime <= toDateTime64('{day} {TICK_END}', 9, 'Asia/Shanghai')
        ORDER BY order_book_id, datetime, tick_sequence, _ingest_time DESC
        LIMIT 1 BY order_book_id, datetime, tick_sequence
    """)
    for row in rows:
        row["event_ns"] = int(row["event_ns"])
        ticks[by_rq[row["order_book_id"]]].append(row)
    return ticks


def _tick_snapshots(day: date, ticks: list[Row], cutoffs: tuple[time, ...]) -> dict[str, Row]:
    opening_ns = _epoch_ns(day, OPEN)
    indicative = [(tick["event_ns"], _ricequant_indicative(tick)) for tick in ticks if tick["event_ns"] < opening_ns]
    event_time = itemgetter(0)
    snapshots = {}
    window_start_ns = _epoch_ns(day, cutoffs[0])
    prior = next((quote for event_ns, quote in reversed(indicative)
                  if event_ns < window_start_ns and "rq_price" in quote), None)
    if prior is not None:
        snapshots[WINDOW_PRIOR_LABEL] = prior
    for cutoff in cutoffs:
        cutoff_ns = _epoch_ns(day, cutoff)
        slot_index = bisect_left(indicative, cutoff_ns + NS_PER_SECOND, key=event_time) - 1
        if slot_index >= 0 and indicative[slot_index][0] >= cutoff_ns:
            snapshots[str(cutoff)] = indicative[slot_index][1]
    opening_price, opening_qty = _opening_market(day, ticks)
    if opening_price is not None:
        opening = next(tick for tick in ticks
                       if tick["event_ns"] >= opening_ns and tick["open"] == opening_price and tick["volume"] == opening_qty)
        snapshots[OPEN_LABEL] = {"rq_time": _clock(opening["event_ns"]), "rq_price": opening_price, "rq_qty": opening_qty}
    return snapshots


def _tick_layout(cutoffs: tuple[time, ...]) -> dict[str, dict[str, str]]:
    return {
        WINDOW_PRIOR_LABEL: INDICATIVE_FIELDS,
        **{str(cutoff): FIXED_FIELDS for cutoff in cutoffs},
        OPEN_LABEL: OPEN_FIELDS,
    }


def _append_ticks(row: Row, role: str, snapshots: dict[str, Row], layout: dict[str, dict[str, str]]) -> None:
    for label, quote in snapshots.items():
        row.update({f"{label}_{role}_{field}": quote.get(key) for field, key in layout[label].items()})


def _append_returns(row: Row, role: str, snapshots: dict[str, Row], *, market_close: bool = False) -> None:
    closing = (row.get("账户成交均价") if role == ROLES[0] and not market_close
               else snapshots.get(OPEN_LABEL, {}).get("rq_price"))
    if closing is None:
        return
    closing = Decimal(str(closing))
    reference = snapshots.get(WINDOW_PRIOR_LABEL, {}).get("rq_price")
    for slot in DEFAULT_TICK_CUTOFFS:
        if slot in RETURN_CUTOFFS and reference is not None:
            change = (closing / Decimal(str(reference)) - 1) * 10_000
            row[f"{slot}前_{role}_涨幅_bps"] = round(change, 6)
        reference = snapshots.get(str(slot), {}).get("rq_price", reference)
    if reference is not None:
        row[f"{RETURN_LABELS[-1]}_{role}_涨幅_bps"] = round((closing / Decimal(str(reference)) - 1) * 10_000, 6)


def _write_rows(output: Path, rows: list[Row], columns: tuple[str, ...]) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8-sig", newline="", dir=output.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            writer = csv.DictWriter(stream, columns)
            writer.writeheader()
            writer.writerows(rows)
            stream.close()
            temp.replace(output)
        finally:
            temp.unlink(missing_ok=True)


def _write_csv(output: Path, rows: list[Row], layout: dict[str, dict[str, str]], *, submitted: bool = False) -> None:
    columns = (
        *BASE_COLUMNS,
        *(("竞价成交状态", "账户委托额") if submitted else ()),
        *(f"{label}_{role}_涨幅_bps" for label in RETURN_LABELS for role in ROLES),
        *(f"{label}_{role}_{field}" for label, fields in layout.items() for role in ROLES for field in fields),
    )
    _write_rows(output, rows, columns)


SUMMARY_COLUMNS = (
    "方向", "参考时点", "全成股日", "无对照股日", "缺匹配数据股日", "匹配股日", "匹配对数", "有效股日", "有效配对",
    "有效账户成交额", "实成交股加权涨幅_bps", "对照股加权涨幅_bps", "加权差值_bps", "95%区间下限_bps", "95%区间上限_bps",
)


def _weighted_summary(
    rows: list[Row], stats: Counter[str], *, weight_column: str = "账户成交额",
    columns: tuple[str, ...] = SUMMARY_COLUMNS,
) -> list[Row]:
    summary = []
    for side in SIDES.values():
        side_rows = [row for row in rows if row["方向"] == side]
        for label in RETURN_LABELS:
            groups: dict[MarketKey, list[Row]] = defaultdict(list)
            actual_col, peer_col = (f"{label}_{role}_涨幅_bps" for role in ROLES)
            for row in side_rows:
                if row.get(weight_column) and row.get(actual_col) is not None and row.get(peer_col) is not None:
                    groups[row["交易日"], row[f"{ROLES[0]}_代码"]].append(row)
            by_day: dict[date, list[tuple[Decimal, Decimal, Decimal]]] = defaultdict(list)
            for (day, _), pairs in groups.items():
                first = pairs[0]
                weight = first[weight_column]
                peer_mean = sum(pair[peer_col] for pair in pairs) / len(pairs)
                by_day[day].append((weight, first[actual_col] * weight, peer_mean * weight))
            totals = [tuple(map(sum, zip(*by_day[day]))) for day in sorted(by_day)]
            result = {
                "方向": side, "参考时点": label,
                **{metric: stats[f"{side}{metric}"] for metric in columns[2:7]},
                "有效股日": len(groups), "有效配对": sum(map(len, groups.values())), f"有效{weight_column}": 0,
            }
            if totals:
                volume, actual, peer = map(sum, zip(*totals))
                result.update(
                    {f"有效{weight_column}": volume}, 实成交股加权涨幅_bps=round(actual / volume, 6),
                    对照股加权涨幅_bps=round(peer / volume, 6), 加权差值_bps=round((actual - peer) / volume, 6),
                )
            if len(totals) > 1:
                daily = np.asarray(totals, dtype=float)
                picks = np.random.default_rng(20261223).integers(len(daily), size=(30_000, len(daily)))
                draws = daily[picks].sum(axis=1)
                low, high = np.quantile((draws[:, 1] - draws[:, 2]) / draws[:, 0], (0.025, 0.975))
                result.update({"95%区间下限_bps": round(low, 6), "95%区间上限_bps": round(high, 6)})
            summary.append(result)
    return summary


def export(access: DataAccess, args: argparse.Namespace) -> Counter[str]:
    orders = query_opening_auction_order_summary(
        access.mysql(args.source), account=args.account, trader=args.trader, start=args.start, end=args.end,
        fill_end=FILL_END,
    )
    by_day, submitted = collect_samples(orders, include_submitted=args.submitted)
    rows: list[Row] = []
    cutoffs = tuple(sorted(set(args.tick_cutoff or DEFAULT_TICK_CUTOFFS)))
    layout = _tick_layout(cutoffs)
    stats: Counter[str] = Counter(tick缺失股日=0)
    sample_label = "委托股日" if args.submitted else "全成股日"
    for side in SIDES.values():
        stats.update({f"{side}{label}": 0 for label in (sample_label, "匹配股日", "匹配对数", "无匹配股日", "缺匹配数据股日")})
    stats.update(f"{sample['方向']}{sample_label}"
                 for stocks in by_day.values() for samples in stocks.values() for sample in samples)
    if by_day:
        days = sorted(by_day)
        tables = _signal_tables(days, args.signal_source)
        clickhouse = access.clickhouse
        sessions = _calendar(clickhouse, days[0], days[-1], args.turnover_days)
        prior = {}
        for day in days:
            stop = bisect_left(sessions, day)
            prior[day] = sessions[max(0, stop - args.turnover_days):stop]
        ranks = _predictions(clickhouse, tables, prior, args.excluded_stock_code)
        for day in days:
            base_ranks = {ranks[day][code]["排名"] for code in by_day[day] if code in ranks[day]}
            eligible_ranks = {
                rank for base_rank in base_ranks for rank in range(
                    max(1, base_rank - args.max_rank_diff), min(len(ranks[day]), base_rank + args.max_rank_diff) + 1,
                )
            }
            codes = by_day[day].keys() | {code for code, signal in ranks[day].items() if signal["排名"] in eligible_ranks}
            metrics = _daily_metrics(clickhouse, day, prior[day], codes, args.turnover_days)
            matches = _match_rows(
                day, prior[day][-1] if prior[day] else None, by_day[day], submitted, ranks[day], metrics, args,
            )
            pairs = []
            for row, base, peer in matches:
                if peer is None:
                    status = "无匹配股日" if row["匹配状态"] == "无匹配" else "缺匹配数据股日"
                    stats[f"{row['方向']}{status}"] += 1
                else:
                    pairs.append((row, base, peer))
            if not pairs:
                continue
            tick_codes = {code for _, base, peer in pairs for code in (base, peer)}
            ticks = _market_ticks(clickhouse, day, tick_codes)
            snapshots = {code: _tick_snapshots(day, ticks.get(code, []), cutoffs) for code in tick_codes}
            return_snapshots = snapshots if cutoffs == DEFAULT_TICK_CUTOFFS else {
                code: _tick_snapshots(day, ticks.get(code, []), DEFAULT_TICK_CUTOFFS) for code in tick_codes
            }
            stats["tick缺失股日"] += sum(
                OPEN_LABEL not in quotes or not any(
                    "rq_price" in quote for label, quote in quotes.items() if label != OPEN_LABEL
                )
                for quotes in snapshots.values()
            )
            for row, base, peer in pairs:
                for role, code in zip(ROLES, (base, peer)):
                    _append_ticks(row, role, snapshots[code], layout)
                    _append_returns(row, role, return_snapshots[code], market_close=args.submitted)
                rows.append(row)
            stats.update(f"{row['方向']}匹配对数" for row, _, _ in pairs)
            stats.update(f"{side}匹配股日" for side, _ in {(row["方向"], code) for row, code, _ in pairs})
    _write_csv(args.output, rows, layout, submitted=args.submitted)
    summary_columns = tuple(sample_label if column == "全成股日" else column for column in SUMMARY_COLUMNS)
    if args.summary_output is not None:
        _write_rows(args.summary_output, _weighted_summary(rows, stats, columns=summary_columns), summary_columns)
    if args.order_weighted_summary_output is not None:
        columns = tuple("有效账户委托额" if column == "有效账户成交额" else column for column in summary_columns)
        summary = _weighted_summary(rows, stats, weight_column="账户委托额", columns=columns)
        _write_rows(args.order_weighted_summary_output, summary, columns)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.start > args.end:
        parser.error("--start must be on or before --end")
    if args.max_rank_diff < 0 or args.turnover_days < 1:
        parser.error("--max-rank-diff must be nonnegative; --turnover-days must be positive")
    if args.order_weighted_summary_output is not None and not args.submitted:
        parser.error("--order-weighted-summary-output requires --submitted")
    destinations = [path.resolve() for path in (args.output, args.summary_output, args.order_weighted_summary_output)
                    if path is not None]
    if len(set(destinations)) != len(destinations):
        parser.error("Output paths must differ")
    intervals = sorted(args.signal_source, key=lambda item: item.start)
    if any(earlier.end >= later.start for earlier, later in zip(intervals, intervals[1:])):
        parser.error("--signal-source date intervals must not overlap")
    try:
        stats = export(DataAccess(load_config(args.config)), args)
    except (KeyError, ValueError) as exc:
        parser.error(str(exc))
    print(f"{args.output} ({', '.join(f'{key}={value}' for key, value in stats.items())})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
