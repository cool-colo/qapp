"""Read-only opening auction order report backed by persisted live data."""

from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import json
from math import isfinite
from typing import Any
from zoneinfo import ZoneInfo

from web.db import ClickHouseClient, MySqlSource, actual_local_fill_filter
from web.db import quote_literal, ricequant_order_book_id

SHANGHAI = ZoneInfo("Asia/Shanghai")
AUCTION_START = time(9, 15)
OPEN = time(9, 25)
CONTINUOUS_START = time(9, 30)
NS_PER_SECOND = 1_000_000_000
TICK_QUERY_BATCH_SIZE = 100
DAILY_METRIC_BATCH_SIZE = 100
TURNOVER_SESSIONS = 5
SCOPE = """account_id = %(account)s AND trader_id = %(trader)s
           AND trade_date BETWEEN %(start)s AND %(end)s"""

Row = dict[str, Any]
OrderKey = tuple[date, str]
MarketKey = tuple[date, str]


def _epoch_ns(day: date, clock: time) -> int:
    return int(datetime.combine(day, clock, SHANGHAI).timestamp()) * NS_PER_SECOND


def _clock(ns: int) -> str:
    seconds, remainder = divmod(ns, NS_PER_SECOND)
    return f"{datetime.fromtimestamp(seconds, SHANGHAI):%H:%M:%S}.{remainder:09d}"


def _number(value: Any) -> float | None:
    if value is None:
        return None
    number = float(value)
    return number if isfinite(number) else None


def _positive(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number > 0 else None


def _ratio(numerator: int | None, denominator: int | None) -> float | None:
    return numerator / denominator if numerator is not None and denominator else None


def _bps(price: float | None, base: float | None, *, absolute: bool = False) -> float | None:
    if price is None or base is None:
        return None
    distance = (price - base) / base * 10_000
    return abs(distance) if absolute else distance


def _key(row: Row) -> OrderKey:
    return row["trade_date"], row["client_order_id"]


def _auction_time(value: datetime | None) -> bool:
    return value is not None and AUCTION_START <= value.time() < OPEN


def _identity_source(decision: Row, initialized: Row, order: Row) -> str | None:
    phase = decision.get("phase")
    if phase == "opening_auction":
        return "decision"
    if phase and phase != "null":
        return None
    if _auction_time(initialized.get("local_received_time")) or _auction_time(order.get("initialized_at")):
        return "initialized"
    if _auction_time(order.get("order_time")):
        return "broker_time"
    return None


def _indicative_book(initialized: Row, day: date, decision_ns: int | None) -> tuple:
    raw = initialized.get("book_snapshot")
    book = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if not isinstance(book, dict):
        return None, None, None, None
    bids, asks = book.get("bids"), book.get("asks")
    if not isinstance(bids, list) or len(bids) != 1 or bids != asks or not isinstance(bids[0], dict):
        return None, None, None, None
    event, received = book.get("ts_event"), book.get("ts_init")
    if not (isinstance(event, int) and isinstance(received, int)
            and _epoch_ns(day, AUCTION_START) <= event < _epoch_ns(day, OPEN)
            and event <= received
            and (decision_ns is None or received <= decision_ns)):
        return None, None, None, None
    price = _positive(bids[0].get("price"))
    lots = _positive(bids[0].get("size"))
    if price is None or lots is None:
        return None, None, None, None
    return (
        price, round(lots * 100), (received - event) / 1_000_000,
        (decision_ns - event) / 1_000_000 if decision_ns is not None else None,
    )


def _ricequant_indicative(tick: Row) -> Row:
    result: Row = {"rq_time": _clock(tick["event_ns"])}
    bid, ask = _positive(tick.get("b1")), _positive(tick.get("a1"))
    if bid is None or bid != ask or _positive(tick.get("open")):
        return result
    bid_qty, ask_qty = _positive(tick.get("b1_v")), _positive(tick.get("a1_v"))
    if bid_qty is not None and bid_qty == ask_qty:
        result.update(rq_price=bid, rq_qty=int(bid_qty))
    buy, sell = _number(tick.get("b2_v")), _number(tick.get("a2_v"))
    if buy == sell == 0:
        result["rq_unmatched_qty"] = 0
    elif buy is not None and buy > 0 and sell == 0:
        result.update(rq_unmatched_qty=int(buy), rq_unmatched_side="买")
    elif sell is not None and sell > 0 and buy == 0:
        result.update(rq_unmatched_qty=int(sell), rq_unmatched_side="卖")
    return result


def _market_ticks(clickhouse: ClickHouseClient, cutoffs: dict[MarketKey, set[int]]) -> dict[MarketKey, list[Row]]:
    by_rq = {
        (day, ricequant_order_book_id(code)): (day, code)
        for day, code in cutoffs
        if code.endswith((".SH", ".SZ", ".BJ"))
    }
    pairs = sorted(by_rq)
    data: dict[MarketKey, dict[int, Row]] = defaultdict(dict)
    for start in range(0, len(pairs), TICK_QUERY_BATCH_SIZE):
        batch = pairs[start:start + TICK_QUERY_BATCH_SIZE]
        values = ", ".join(f"(toDate('{day}'), {quote_literal(ticker)})" for day, ticker in batch)
        requests = ", ".join(
            f"('{day}', {quote_literal(ticker)}, {_epoch_ns(day, OPEN)}, {cutoff})"
            for day, ticker in batch
            for cutoff in sorted(cutoffs[by_rq[day, ticker]] or {0})
        )
        # Keep the latest raw tick for each cutoff and every distinct opening
        # timestamp so conflicting opening results remain detectable.
        rows = clickhouse.query(f"""
            SELECT toString(trading_date) AS trade_day, order_book_id,
                   toUnixTimestamp64Nano(datetime) AS event_ns,
                   open, volume, b1, a1, b1_v, a1_v, b2_v, a2_v
            FROM ricequant_stock_tick AS tick
            INNER JOIN values('lookup_day Date, lookup_ticker String, opening_ns Int64, cutoff_ns Int64',
                              {requests}) AS requested
              ON tick.trading_date = requested.lookup_day AND tick.order_book_id = requested.lookup_ticker
            WHERE trading_date BETWEEN toDate('{batch[0][0]}') AND toDate('{batch[-1][0]}')
              AND (trading_date, order_book_id) IN ({values})
              AND datetime >= toDateTime64(concat(toString(trading_date), ' 09:15:00'), 9, 'Asia/Shanghai')
              AND datetime <= toDateTime64(concat(toString(trading_date), ' 09:25:05'), 9, 'Asia/Shanghai')
              AND (event_ns >= opening_ns OR event_ns < cutoff_ns)
            ORDER BY trading_date, order_book_id, datetime DESC, tick_sequence DESC, _ingest_time DESC
            LIMIT 1 BY trading_date, order_book_id,
                       if(event_ns >= opening_ns, 0, cutoff_ns),
                       if(event_ns >= opening_ns, event_ns, 0)
        """)
        for row in rows:
            key = by_rq[date.fromisoformat(row["trade_day"]), row["order_book_id"]]
            ns = int(row["event_ns"])
            data[key][ns] = {**row, "event_ns": ns}
    return {key: [ticks[ns] for ns in sorted(ticks)] for key, ticks in data.items()}


def _opening_market(day: date, ticks: list[Row]) -> tuple[float | None, int | None]:
    opening_ns = _epoch_ns(day, OPEN)
    pairs = {
        (price, int(volume)) for tick in ticks if opening_ns <= tick["event_ns"] <= opening_ns + 5 * NS_PER_SECOND
        if (price := _positive(tick.get("open"))) is not None
        and (volume := _positive(tick.get("volume"))) is not None
    }
    return next(iter(pairs)) if len(pairs) == 1 else (None, None)


def _prior_daily_metrics(
    clickhouse: ClickHouseClient, keys: set[MarketKey],
) -> dict[MarketKey, Row]:
    """Use prior full sessions so the auction-day close cannot enter the tooltip."""
    if not keys:
        return {}

    days = sorted({day for day, _ in keys})
    calendar = clickhouse.query(f"""
        SELECT DISTINCT toString(cal_date) AS trade_day
        FROM dwd_trade_calendar
        WHERE exchange = 'SSE' AND is_open = 1
          AND cal_date >= toDate('{days[0]}') AND cal_date < toDate('{days[-1]}')
        UNION ALL
        SELECT trade_day FROM (
            SELECT DISTINCT toString(cal_date) AS trade_day
            FROM dwd_trade_calendar
            WHERE exchange = 'SSE' AND is_open = 1 AND cal_date < toDate('{days[0]}')
            ORDER BY trade_day DESC
            LIMIT {TURNOVER_SESSIONS}
        )
    """)
    sessions = sorted(date.fromisoformat(row["trade_day"]) for row in calendar)
    windows: dict[date, list[date]] = {}
    for day in days:
        stop = bisect_left(sessions, day)
        windows[day] = sessions[max(0, stop - TURNOVER_SESSIONS):stop]

    ordered_keys = sorted(keys)
    result: dict[MarketKey, Row] = {}
    for start in range(0, len(ordered_keys), DAILY_METRIC_BATCH_SIZE):
        batch = ordered_keys[start:start + DAILY_METRIC_BATCH_SIZE]
        pairs = sorted({(session, code) for day, code in batch for session in windows[day]})
        if not pairs:
            continue
        values = ", ".join(f"(toDate('{day}'), {quote_literal(code)})" for day, code in pairs)
        rows = clickhouse.query(f"""
            SELECT toString(trade_date) AS trade_day, source_code,
                   circ_mv * 10000.0 AS circulating_market_cap,
                   total_mv * 10000.0 AS total_market_cap,
                   turn_over / 100.0 AS turnover_rate
            FROM dws_stock_factor_wide
            WHERE trade_date BETWEEN toDate('{pairs[0][0]}') AND toDate('{pairs[-1][0]}')
              AND (trade_date, source_code) IN ({values})
        """)
        daily = {(date.fromisoformat(row["trade_day"]), row["source_code"]): row for row in rows}
        for day, code in batch:
            window = [daily.get((session, code), {}) for session in windows[day]]
            previous = window[-1] if window else {}
            rates = [_number(row.get("turnover_rate")) for row in window]
            valid_rates = [rate for rate in rates if rate is not None]
            result[day, code] = {
                "circulating_market_cap": _positive(previous.get("circulating_market_cap")),
                "total_market_cap": _positive(previous.get("total_market_cap")),
                "average_turnover_rate_5d": (
                    sum(valid_rates) / TURNOVER_SESSIONS if len(valid_rates) == TURNOVER_SESSIONS else None
                ),
            }
    return result


def _ods_opening_market(clickhouse: ClickHouseClient, day: date, codes: set[str]) -> dict[str, Row]:
    if not codes:
        return {}
    symbols = ", ".join(quote_literal(code) for code in sorted(codes))
    open_ms = _epoch_ns(day, OPEN) // 1_000_000
    # The collector inserts Shanghai wall-clock strings into a UTC DateTime.
    # time_ms is the actual exchange epoch in milliseconds.
    rows = clickhouse.query(f"""
        SELECT symbol, open, pvolume, toString(ingest_time, 'UTC') AS capture_time
        FROM ods_stock_full_tick_snapshot
        WHERE trade_date = toDate('{day}') AND symbol IN ({symbols})
          AND ingest_time >= toDateTime('{day} 09:25:00', 'UTC')
          AND ingest_time < toDateTime('{day + timedelta(days=1)} 00:00:00', 'UTC')
          AND time_ms BETWEEN {open_ms} AND {open_ms + 5000}
          AND open > 0 AND pvolume > 0
        ORDER BY symbol, ingest_time, time_ms
        LIMIT 1 BY symbol
    """)
    return {row["symbol"]: row for row in rows}


def _auction_status(fill_qty: int, order_qty: int | None) -> tuple[str, str]:
    if order_qty is not None and order_qty > 0 and fill_qty >= order_qty:
        return "全成", "filled"
    if fill_qty > 0:
        return "部成", "partial"
    return "未成", "unfilled"


def _mysql_inputs(
    mysql: MySqlSource, params: Row, *, all_trade_times: bool = False,
) -> tuple[list[Row], ...]:
    orders = f"""
        SELECT trade_date, client_order_id, venue_order_id, stock_code, side, quantity,
               limit_price, order_time, NULL AS initialized_at, NULL AS submitted_at, NULL AS accepted_at, 'broker' AS origin
        FROM live_order WHERE {SCOPE}
        UNION ALL
        SELECT trade_date, client_order_id, venue_order_id, stock_code, side, quantity,
               limit_price, order_time, initialized_at, submitted_at, accepted_at, 'local' AS origin
        FROM live_order_realtime o WHERE {SCOPE}
          AND NOT EXISTS (
            SELECT 1 FROM live_order_event e
            WHERE e.account_id = o.account_id AND e.trader_id = o.trader_id
              AND e.trade_date = o.trade_date AND e.client_order_id = o.client_order_id
              AND e.reconciliation = TRUE
              AND NOT EXISTS (
                SELECT 1 FROM live_order_event actual
                WHERE actual.account_id = o.account_id AND actual.trader_id = o.trader_id
                  AND actual.trade_date = o.trade_date AND actual.client_order_id = o.client_order_id
                  AND actual.reconciliation = FALSE
              )
          )
    """
    decisions = f"""
        SELECT trade_date, client_order_id, decision_ns,
               JSON_UNQUOTE(JSON_EXTRACT(context, '$.execution_phase')) AS phase
        FROM live_order_decision WHERE {SCOPE}
          AND decision_type IN ('SUBMIT_REQUESTED', 'REPLACEMENT_SUBMIT') AND client_order_id IS NOT NULL
        ORDER BY decision_ns, id
    """
    events = f"""
        SELECT trade_date, client_order_id, venue_order_id, stock_code, side, quantity,
               limit_price, local_received_time, book_snapshot
        FROM live_order_event WHERE {SCOPE}
          AND event_type = 'OrderInitialized' AND reconciliation = FALSE
        ORDER BY local_received_time, id
    """
    trade_window = "" if all_trade_times else "AND TIME(t.trade_time) >= '09:25:00' AND TIME(t.trade_time) < '09:30:00'"
    trades = f"""
        SELECT t.trade_date, t.trade_id, t.client_order_id, t.venue_order_id, t.quantity,
               t.price, t.trade_time, 'broker' AS origin
        FROM live_trade t
        WHERE {SCOPE} {trade_window} AND t.quantity > 0
        UNION ALL
        SELECT t.trade_date, t.trade_id, t.client_order_id, t.venue_order_id, t.quantity,
               t.price, t.trade_time, 'local' AS origin
        FROM live_trade_realtime t
        WHERE {SCOPE} {trade_window} AND t.quantity > 0 AND {actual_local_fill_filter("t")}
    """
    # MySqlSource opens a separate connection per query.
    with ThreadPoolExecutor(max_workers=4) as pool:
        queries = (orders, decisions, events, trades)
        futures = [pool.submit(mysql.query, sql, params) for sql in queries]
        return tuple(future.result() for future in futures)


def _first_by_order(rows: list[Row]) -> dict[OrderKey, Row]:
    result: dict[OrderKey, Row] = {}
    for row in rows:
        result.setdefault(_key(row), row)
    return result


def _build_rows(
    orders: list[Row], decisions: list[Row], events: list[Row], trades: list[Row],
    *, fill_end: time | None = None,
) -> list[Row]:
    decision_by_order = _first_by_order(decisions)
    event_by_order = _first_by_order(events)
    merged_orders = {key: dict(row) for key, row in event_by_order.items()}
    venue_orders: dict[tuple[date, str], set[OrderKey]] = defaultdict(set)
    # Broker snapshots take precedence when both archives have an order.
    for row in sorted(orders, key=lambda item: item["origin"] == "broker"):
        key = _key(row)
        order = merged_orders.setdefault(key, {})
        if row.get("venue_order_id"):
            venue_orders[key[0], row["venue_order_id"]].add(key)
        order.update({name: value for name, value in row.items() if value is not None})
    fill_by_order: dict[OrderKey, int] = defaultdict(int)
    notional_by_order: dict[OrderKey, Decimal] = defaultdict(Decimal)
    fill_sizes_by_order: dict[OrderKey, list[int]] = defaultdict(list)
    missing_fill_prices: set[OrderKey] = set()
    seen_trades = set()
    for trade in sorted(trades, key=lambda item: item["origin"] != "broker"):
        key = _key(trade)
        if key not in merged_orders:
            matches = venue_orders.get((key[0], trade.get("venue_order_id")), set())
            if len(matches) != 1:
                continue
            key = next(iter(matches))
        trade_key = key[0], trade["trade_id"]
        if trade_key in seen_trades:
            continue
        seen_trades.add(trade_key)
        if fill_end is not None:
            trade_time = trade["trade_time"]
            if trade_time is None or not OPEN <= trade_time.time() < fill_end:
                continue
            fill_sizes_by_order[key].append(int(trade["quantity"]))
            price = trade["price"]
            if _positive(price) is None:
                missing_fill_prices.add(key)
            else:
                notional_by_order[key] += Decimal(str(price)) * int(trade["quantity"])
        fill_by_order[key] += int(trade["quantity"])

    rows = []
    for key, order in merged_orders.items():
        day, client_order_id = key
        decision = decision_by_order.get(key, {})
        initialized = event_by_order.get(key, {})
        source = _identity_source(decision, initialized, order)
        if source is None:
            continue
        decision_ns = int(decision["decision_ns"]) if decision.get("decision_ns") else None
        virtual_price, virtual_qty, transfer_ms, to_decision_ms = _indicative_book(initialized, day, decision_ns)
        auction_fill_qty = fill_by_order[key]
        order_qty = int(order["quantity"]) if order.get("quantity") is not None else None
        status, tone = _auction_status(auction_fill_qty, order_qty)
        side = str(order.get("side", "")).lower()
        initialized_at = initialized.get("local_received_time") or order.get("initialized_at")
        order_time = order.get("order_time")
        rows.append(dict(
            trade_date=day.isoformat(), client_order_id=client_order_id,
            venue_order_id=order.get("venue_order_id"),
            initialized_at=initialized_at.isoformat() if initialized_at else None,
            order_time=order_time.isoformat() if order_time else None,
            decision_ns=decision_ns, decision_time=_clock(decision_ns) if decision_ns else None,
            identity_source=source, stock_code=order.get("stock_code"),
            side={"buy": "买", "sell": "卖"}.get(side), status=status, tone=tone,
            virtual_price=virtual_price, limit_price=_positive(order.get("limit_price")),
            virtual_qty=virtual_qty, order_qty=order_qty, auction_fill_qty=auction_fill_qty,
            order_virtual_rate=_ratio(order_qty, virtual_qty),
            auction_fill_rate=_ratio(auction_fill_qty, order_qty),
            transfer_ms=transfer_ms, to_decision_ms=to_decision_ms,
        ))
        if fill_end is not None:
            rows[-1]["auction_fill_notional"] = None if key in missing_fill_prices else notional_by_order[key]
            rows[-1]["auction_fill_sizes"] = tuple(sorted(fill_sizes_by_order[key]))
            rows[-1]["submitted_at"] = order.get("submitted_at")
            rows[-1]["accepted_at"] = order.get("accepted_at")
            rows[-1]["auction_submitted"] = bool(
                order.get("origin") == "broker" or order.get("submitted_at")
                or order.get("venue_order_id") or auction_fill_qty
            )
    rows.sort(key=lambda r: (r["trade_date"], r["decision_ns"] or 0, r["client_order_id"]), reverse=True)
    return rows


def query_opening_auction_order_summary(
    mysql: MySqlSource, *, account: str, trader: str, start: date, end: date,
    fill_end: time | None = None,
) -> list[Row]:
    params = dict(account=account, trader=trader, start=start, end=end)
    return _build_rows(*_mysql_inputs(mysql, params, all_trade_times=fill_end is not None), fill_end=fill_end)


def query_opening_auction_orders(
    mysql: MySqlSource,
    clickhouse: ClickHouseClient,
    *,
    account: str,
    trader: str,
    start: date | None,
    end: date | None,
) -> list[Row]:
    today = datetime.now(SHANGHAI).date()
    end = end or today
    start = start or end - timedelta(days=29)
    if start > end:
        raise ValueError("开始日期不能晚于结束日期")
    rows = query_opening_auction_order_summary(mysql, account=account, trader=trader, start=start, end=end)
    cutoffs: dict[MarketKey, set[int]] = defaultdict(set)
    for row in rows:
        if code := row["stock_code"]:
            day = date.fromisoformat(row["trade_date"])
            times = cutoffs[day, code]
            if row["decision_ns"] is not None:
                times.add(min(row["decision_ns"], _epoch_ns(day, OPEN)))
    markets = _market_ticks(clickhouse, cutoffs)
    openings = {key: _opening_market(key[0], markets.get(key, [])) for key in cutoffs}
    ods = _ods_opening_market(clickhouse, today, {
        code for (day, code), (price, _) in openings.items() if day == today and price is None
    })
    daily_metrics = _prior_daily_metrics(clickhouse, set(cutoffs))
    for row in rows:
        day = date.fromisoformat(row["trade_date"])
        code = row["stock_code"]
        ticks = markets.get((day, code), [])
        opening_price, opening_qty = openings.get((day, code), (None, None))
        opening_source = "ricequant" if opening_price is not None else None
        capture_time = None
        if day == today and opening_price is None and code in ods:
            archive = ods[code]
            opening_price, opening_qty = float(archive["open"]), int(archive["pvolume"])
            opening_source = "ods"
            capture_time = archive["capture_time"]
        decision_ns = row.pop("decision_ns")
        rq = dict.fromkeys(("rq_time", "rq_price", "rq_qty", "rq_unmatched_qty", "rq_unmatched_side"))
        if decision_ns is not None:
            # The last raw observation is selected before validating its fields.
            # An empty book must not cause a rewind to an older tick.
            cutoff = min(decision_ns, _epoch_ns(day, OPEN))
            index = bisect_left(ticks, cutoff, key=lambda tick: tick["event_ns"])
            if index:
                rq.update(_ricequant_indicative(ticks[index - 1]))
        row.update(
            open_price=opening_price, open_qty=opening_qty,
            open_source=opening_source, open_capture_time=capture_time,
            open_virtual_bps=_bps(opening_price, row["virtual_price"]),
            limit_virtual_bps=_bps(row["limit_price"], row["virtual_price"], absolute=True),
            limit_open_bps=_bps(row["limit_price"], opening_price, absolute=True),
            fill_open_rate=_ratio(row["auction_fill_qty"], opening_qty),
            **daily_metrics.get((day, code), {}),
            **rq,
        )
    return rows
