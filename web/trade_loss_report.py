"""Minute execution-loss estimates for archived planning requests."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from math import fsum
from typing import Any
from zoneinfo import ZoneInfo

from web.db import ClickHouseClient, MySqlSource, actual_local_fill_filter, quote_literal, ricequant_order_book_id
from web.opening_auction_report import AUCTION_START, CONTINUOUS_START, OPEN, SHANGHAI


_PREOPEN_SNAPSHOT = "status = 'ok' AND snapshot_type = 'before_auction'"


@dataclass(frozen=True)
class ExecutionFill:
    stock_code: str
    trade_time: datetime
    signed_qty: int
    price: Decimal | None


@dataclass(frozen=True)
class PlanExecution:
    start: datetime
    end: datetime | None
    fills: list[ExecutionFill]
    incomplete_count: int
    incomplete_from: datetime | None


@dataclass(frozen=True)
class AuctionLegs:
    quantities: dict[str, dict[str, int]]
    incomplete_orders: bool
    incomplete_fills: bool


def _shanghai_time(value: Any, source_timezone: ZoneInfo = SHANGHAI) -> datetime:
    timestamp = datetime.fromisoformat(str(value))
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=source_timezone)
    return timestamp.astimezone(SHANGHAI).replace(tzinfo=None)


def _quantity(value: Any, label: str) -> int:
    try:
        quantity = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"invalid {label}: {value!r}") from exc
    if not quantity.is_finite() or quantity < 0 or quantity != quantity.to_integral_value():
        raise ValueError(f"invalid {label}: {value!r}")
    return int(quantity)


def build_trade_book(
    targets: list[dict[str, Any]],
    positions: list[dict[str, Any]],
    *,
    position_qty_key: str = "preopen_qty",
) -> list[dict[str, Any]]:
    """Include exits absent from the target portfolio, with target quantity zero."""
    target_qty: dict[str, int] = {}
    position_qty: dict[str, int] = {}
    for rows, field, book in (
        (targets, "target_qty", target_qty),
        (positions, "volume", position_qty),
    ):
        for row in rows:
            code = str(row["stock_code"])
            if code in book:
                raise ValueError(f"duplicate {field} for {code}")
            book[code] = _quantity(row[field], f"{code} {field}")

    trades = []
    for code in sorted(target_qty.keys() | position_qty.keys()):
        held = position_qty.get(code, 0)
        target = target_qty.get(code, 0)
        delta = target - held
        if delta:
            trades.append({
                "stock_code": code,
                "side": "BUY" if delta > 0 else "SELL",
                position_qty_key: held,
                "target_qty": target,
                "trade_qty": abs(delta),
            })
    return trades


def minute_loss_query(stock_codes: list[str], trading_date: str, *, historical: bool = False) -> str:
    day = date.fromisoformat(trading_date).isoformat()
    symbols = ", ".join(quote_literal(ricequant_order_book_id(code)) for code in stock_codes)
    sessions = f"""(
        datetime BETWEEN toDateTime64('{day} 09:30:00', 3, 'Asia/Shanghai')
                     AND toDateTime64('{day} 11:30:00', 3, 'Asia/Shanghai')
        OR datetime BETWEEN toDateTime64('{day} 13:00:00', 3, 'Asia/Shanghai')
                        AND toDateTime64('{day} 15:00:00', 3, 'Asia/Shanghai')
    )"""
    if historical:
        return f"""
        SELECT order_book_id, toString(datetime, 'Asia/Shanghai') AS ts, open, close
        FROM ricequant_stock_minute
        WHERE trading_date = toDate32({quote_literal(day)})
          AND order_book_id IN ({symbols})
          AND {sessions}
        ORDER BY datetime, order_book_id
        """
    # Take the entire latest observation, including NULLs, from this append-only
    # stream. Separate argMax(open) / argMax(close) would mix observation versions.
    return f"""
    SELECT order_book_id, toString(datetime, 'Asia/Shanghai') AS ts,
           tupleElement(latest, 1) AS open,
           tupleElement(latest, 2) AS close
    FROM (
        SELECT order_book_id, datetime,
               argMax(tuple(open, close), tuple(received_at, event_id)) AS latest
        FROM ricequant_stock_minute_realtime
        WHERE trade_date = toDate({quote_literal(day)})
          AND order_book_id IN ({symbols})
          AND {sessions}
          AND datetime <= now64(3, 'Asia/Shanghai')
          AND received_at <= now64(6, 'Asia/Shanghai')
        GROUP BY order_book_id, datetime
    )
    ORDER BY datetime, order_book_id
    """


def _price(value: Any) -> Decimal | None:
    try:
        price = Decimal(str(value))
    except InvalidOperation:
        return None
    return price if price.is_finite() and price > 0 else None


def _load_next_open(
    clickhouse: ClickHouseClient, stock_codes: list[str], day: str,
) -> tuple[str, dict[str, Decimal]] | None:
    calendar = clickhouse.query(f"""
        SELECT toString(cal_date) AS trade_date
        FROM dwd_trade_calendar
        WHERE exchange = 'SSE' AND is_open = 1 AND cal_date > toDate({quote_literal(day)})
        ORDER BY cal_date
        LIMIT 1
    """)
    if not calendar:
        return None
    return _load_opening_prices(clickhouse, stock_codes, calendar[0]["trade_date"])


def _load_opening_prices(
    clickhouse: ClickHouseClient, stock_codes: list[str], trading_date: str,
) -> tuple[str, dict[str, Decimal]]:
    next_day = date.fromisoformat(trading_date).isoformat()
    symbols = ", ".join(quote_literal(ricequant_order_book_id(code)) for code in stock_codes)
    rows = clickhouse.query(f"""
        SELECT order_book_id, open
        FROM ricequant_stock_minute
        WHERE trading_date = toDate32({quote_literal(next_day)})
          AND order_book_id IN ({symbols})
          AND datetime BETWEEN toDateTime64('{next_day} 09:30:00', 3, 'Asia/Shanghai')
                           AND toDateTime64('{next_day} 09:31:00', 3, 'Asia/Shanghai')
        ORDER BY datetime, order_book_id
        LIMIT 1 BY order_book_id
    """)
    prices = {str(row["order_book_id"]): price for row in rows if (price := _price(row["open"])) is not None}
    return f"{next_day} 09:30:00.000", prices


def _load_plan_execution(
    mysql: MySqlSource,
    params: dict[str, Any],
    stock_codes: list[str],
    start: datetime,
    end: datetime | None,
    source_timezone: ZoneInfo,
) -> PlanExecution:
    stock_code = "COALESCE(NULLIF(t.stock_code, ''), SUBSTRING_INDEX(t.instrument_id, '.', 2))"
    scope = f"""
        t.account_id = %(account_id)s AND t.trader_id = %(trader_id)s
        AND t.trade_date = %(trade_date)s AND {stock_code} IN %(stock_codes)s
    """
    rows = mysql.query(
        f"""
        SELECT 'realtime' AS origin, t.trade_id, {stock_code} AS stock_code,
               UPPER(t.side) AS side, t.quantity, t.price,
               COALESCE((
                   SELECT MIN(e.broker_event_time)
                   FROM live_order_event e
                   WHERE e.account_id = t.account_id AND e.trader_id = t.trader_id
                     AND e.trade_date = t.trade_date AND e.client_order_id = t.client_order_id
                     AND e.trade_id = t.trade_id AND e.event_type = 'OrderFilled'
                     AND e.reconciliation = FALSE AND e.broker_time_kind = 'trade_time'
               ), t.trade_time) AS trade_time
        FROM live_trade_realtime t WHERE {scope} AND {actual_local_fill_filter("t")}
        UNION ALL
        SELECT 'broker', t.trade_id, {stock_code}, UPPER(t.side), t.quantity, t.price, t.trade_time
        FROM live_trade t WHERE {scope}
        """,
        {**params, "stock_codes": tuple(stock_codes)},
    )
    grouped: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for row in rows:
        grouped[str(row["trade_id"])][row["origin"]] = row

    fills = []
    incomplete_times = []
    for sources in grouped.values():
        realtime = sources.get("realtime", {})
        broker = sources.get("broker", {})
        raw_time = realtime.get("trade_time") or broker.get("trade_time")
        try:
            trade_time = _shanghai_time(raw_time, source_timezone)
        except ValueError:
            incomplete_times.append(start)
            continue
        if trade_time < start or (end is not None and trade_time >= end):
            continue

        codes = {row["stock_code"] for row in sources.values()}
        sides = {row["side"] for row in sources.values() if row["side"] is not None}
        try:
            quantities = {_quantity(row["quantity"], "fill quantity")
                          for row in sources.values() if row["quantity"] is not None}
        except ValueError:
            quantities = set()
        if (len(codes) != 1 or sides not in ({"BUY"}, {"SELL"})
                or len(quantities) != 1 or 0 in quantities):
            incomplete_times.append(trade_time)
            continue
        prices = {_price(row["price"]) for row in sources.values()} - {None}
        direction = 1 if "BUY" in sides else -1
        fills.append(ExecutionFill(
            codes.pop(), trade_time, direction * quantities.pop(),
            prices.pop() if len(prices) == 1 else None,
        ))
    return PlanExecution(
        start, end, sorted(fills, key=lambda fill: fill.trade_time),
        len(incomplete_times), min(incomplete_times, default=None),
    )


def _signed_plan(symbols: dict[str, dict[str, Any]]) -> dict[str, int]:
    return {
        symbol: trade["trade_qty"] if trade["side"] == "BUY" else -trade["trade_qty"]
        for symbol, trade in symbols.items()
    }


def _load_auction_legs(
    mysql: MySqlSource,
    params: dict[str, Any],
    trades: list[dict[str, Any]],
    execution: PlanExecution,
    version: str | None,
    source_timezone: ZoneInfo,
) -> AuctionLegs:
    auction_start = max(execution.start, datetime.combine(execution.start.date(), AUCTION_START))
    order_end = datetime.combine(execution.start.date(), OPEN)
    fill_end = datetime.combine(execution.start.date(), CONTINUOUS_START)
    if execution.end is not None:
        order_end = min(order_end, execution.end)
        fill_end = min(fill_end, execution.end)

    stock_code = "COALESCE(NULLIF(o.stock_code, ''), SUBSTRING_INDEX(o.instrument_id, '.', 2))"
    scope = f"""
        o.account_id = %(account_id)s AND o.trader_id = %(trader_id)s
        AND o.trade_date = %(trade_date)s AND {stock_code} IN %(stock_codes)s
    """
    order_key = """
        e.account_id = o.account_id AND e.trader_id = o.trader_id
        AND e.trade_date = o.trade_date AND e.client_order_id = o.client_order_id
    """
    rows = mysql.query(
        f"""
        SELECT 'local' AS origin, o.client_order_id, o.venue_order_id, {stock_code} AS stock_code,
               UPPER(o.side) AS side, o.quantity, o.target_version,
               COALESCE((
                   SELECT MIN(e.decision_time) FROM live_order_decision e
                   WHERE {order_key}
                     AND e.decision_type IN ('SUBMIT_REQUESTED', 'REPLACEMENT_SUBMIT')
                     AND JSON_UNQUOTE(JSON_EXTRACT(e.context, '$.execution_phase')) = 'opening_auction'
               ), o.order_time, o.submitted_at) AS sent_at
        FROM live_order_realtime o WHERE {scope}
          AND (EXISTS (
              SELECT 1 FROM live_order_event e WHERE {order_key}
                AND e.event_type = 'OrderSubmitted' AND e.reconciliation = FALSE
          ) OR (o.order_time IS NOT NULL AND EXISTS (
              SELECT 1 FROM live_order_event e WHERE {order_key}
                AND e.event_type IN ('OrderAccepted', 'OrderRejected', 'OrderCanceled', 'OrderFilled')
                AND e.reconciliation = FALSE
          )))
        UNION ALL
        SELECT 'broker', o.client_order_id, o.venue_order_id, {stock_code},
               UPPER(o.side), o.quantity, o.target_version, o.order_time
        FROM live_order o WHERE {scope}
        """,
        {**params, "stock_codes": tuple(row["stock_code"] for row in trades)},
    )
    plan = _signed_plan({row["stock_code"]: row for row in trades})
    local_ids = {row["client_order_id"]: row for row in rows if row["origin"] == "local" and row["client_order_id"]}
    local_venues = {row["venue_order_id"]: row for row in rows if row["origin"] == "local" and row["venue_order_id"]}
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    incomplete_orders = False
    for row in rows:
        local = local_venues.get(row["venue_order_id"]) or local_ids.get(row["client_order_id"])
        canonical = local or row
        venue_id = canonical["venue_order_id"]
        client_id = canonical["client_order_id"]
        identity = ("venue", venue_id) if venue_id else ("client", client_id)
        if not identity[1]:
            incomplete_orders = True
            continue
        groups[identity].append(row)

    submitted: dict[str, int] = defaultdict(int)
    for group in groups.values():
        local = next((row for row in group if row["origin"] == "local"), None)
        versions = {row["target_version"] for row in group if row["target_version"]}
        if versions and version is not None and version not in versions:
            continue
        raw_time = (local or {}).get("sent_at") or next((row["sent_at"] for row in group if row["sent_at"]), None)
        if raw_time is None:
            incomplete_orders = True
            continue
        try:
            sent_at = _shanghai_time(raw_time, source_timezone)
        except ValueError:
            incomplete_orders = True
            continue
        if not auction_start <= sent_at < order_end:
            continue
        codes = {row["stock_code"] for row in group}
        sides = {row["side"] for row in group if row["side"]}
        try:
            quantities = {_quantity(row["quantity"], "auction order quantity")
                          for row in group if row["quantity"] is not None}
        except ValueError:
            quantities = set()
        if len(codes) != 1 or len(sides) != 1 or len(quantities) != 1 or 0 in quantities or len(versions) > 1:
            incomplete_orders = True
            continue
        code = codes.pop()
        if sides.pop() != ("BUY" if plan[code] > 0 else "SELL"):
            incomplete_orders = True
            continue
        submitted[code] += quantities.pop()

    filled: dict[str, int] = defaultdict(int)
    incomplete_fills = execution.incomplete_from is not None and execution.incomplete_from < fill_end
    for fill in execution.fills:
        if datetime.combine(fill.trade_time.date(), OPEN) <= fill.trade_time < fill_end:
            if fill.signed_qty * plan[fill.stock_code] <= 0:
                incomplete_fills = True
                continue
            filled[fill.stock_code] += abs(fill.signed_qty)

    quantities: dict[str, dict[str, int]] = {
        field: {} for field in ("submitted", "not_submitted", "filled", "remaining")
    }
    for code, planned in plan.items():
        total = abs(planned)
        direction = 1 if planned > 0 else -1
        sent = min(total, submitted[code])
        matched = filled[code]
        if matched > total:
            incomplete_fills = True
        if matched > sent:
            incomplete_orders = True
        symbol = ricequant_order_book_id(code)
        for field, qty in (("submitted", sent), ("not_submitted", total - sent),
                           ("filled", matched), ("remaining", total - matched)):
            quantities[field][symbol] = direction * qty
    return AuctionLegs(quantities, incomplete_orders, incomplete_fills)


def _leg_values(
    quantities: Iterable[tuple[str, int]],
    changes: dict[str, Decimal | None],
    openings: dict[str, Decimal],
) -> tuple[Decimal | None, Decimal | None]:
    amount: Decimal | None = Decimal(0)
    notional: Decimal | None = Decimal(0)
    for symbol, qty in quantities:
        if not qty:
            continue
        change, opening = changes.get(symbol), openings.get(symbol)
        amount = amount + change * qty if amount is not None and change is not None else None
        notional = notional + opening * abs(qty) if notional is not None and opening is not None else None
    return amount, notional


def loss_bps_denominator(gross: Decimal | None) -> Decimal | None:
    return gross / 2 if gross is not None else None


def _loss_fields(name: str, amount: Decimal | None, opening: Decimal | None) -> dict[str, float | None]:
    denominator = loss_bps_denominator(opening)
    return {
        f"{name}_amount": float(amount) if amount is not None else None,
        f"{name}_open_amount": float(opening) if opening is not None else None,
        f"{name}_bps_denominator": float(denominator) if denominator is not None else None,
        f"{name}_bps": float(amount / denominator * 10_000) if amount is not None and denominator else None,
    }


def _latest_trade_table(
    point: dict[str, Any],
    quantities: Iterable[tuple[str, int]],
    symbols: dict[str, dict[str, Any]],
    bars: dict[str, dict[str, dict[str, Any]]],
    openings: dict[str, Decimal],
    *,
    incomplete: bool = False,
    pending: bool = False,
) -> dict[str, Any]:
    rows = []
    open_total = current_total = loss = None
    if not incomplete:
        open_total = current_total = loss = Decimal(0)
        for symbol, qty in quantities:
            if not qty:
                continue
            trade = symbols[symbol]
            bar = bars[symbol].get(point["ts"])
            opening = openings.get(symbol)
            current = _price(bar["close"]) if bar else None
            open_amount = opening * abs(qty) if opening is not None else None
            current_amount = current * abs(qty) if current is not None else None
            amount = (current - opening) * qty if current is not None and opening is not None else None
            row = {
                "stock_code": trade["stock_code"], "side": "BUY" if qty > 0 else "SELL",
                "trade_qty": abs(qty), "open_price": float(opening) if opening is not None else None,
                "current_price": float(current) if current is not None else None,
                "current_amount": float(current_amount) if current_amount is not None else None,
                "loss_amount": float(amount) if amount is not None else None,
                "open_amount": float(open_amount) if open_amount is not None else None,
            }
            if pending:
                row["target_qty"] = trade["target_qty"]
                row["current_qty"] = trade["target_qty"] - qty
            rows.append(row)
            open_total = open_total + open_amount if open_total is not None and open_amount is not None else None
            current_total = current_total + current_amount if current_total is not None and current_amount is not None else None
            loss = loss + amount if loss is not None and amount is not None else None
    return {
        "ts": point["ts"], "rows": rows, "incomplete": incomplete,
        "summary": {
            "open_amount": float(open_total) if open_total is not None else None,
            "current_amount": float(current_total) if current_total is not None else None,
            **_loss_fields("loss", loss, open_total),
        },
    }


def _add_execution_points(
    points: list[dict[str, Any]],
    symbols: dict[str, dict[str, Any]],
    bars: dict[str, dict[str, dict[str, Any]]],
    opening_prices: dict[str, Decimal],
    execution: PlanExecution,
    auction: AuctionLegs | None,
    latest_tables: dict[str, Any] | None,
    *,
    next_open_prices: dict[str, Decimal] | None = None,
) -> None:
    signed_plan = _signed_plan(symbols)
    filled_qty: dict[str, int] = defaultdict(int)
    fills_by_side: dict[tuple[str, bool], int] = defaultdict(int)
    actual_loss: Decimal | None = Decimal(0)
    filled_notional: Decimal | None = Decimal(0)
    fills = iter(execution.fills)
    fill = next(fills, None)
    minute_points = points[:-1] if next_open_prices is not None else points
    latest = next((point for point in reversed(minute_points)
                   if execution.end is None or datetime.fromisoformat(point["ts"]) < execution.end), None)
    for point in points:
        is_next_open = next_open_prices is not None and point.get("kind") == "next_open"
        if is_next_open:
            if not minute_points:
                continue
            trading_day = datetime.fromisoformat(minute_points[-1]["ts"]).date()
            timestamp = datetime.combine(trading_day, time(15))
        else:
            timestamp = datetime.fromisoformat(point["ts"])
        if timestamp < execution.start:
            continue
        if not is_next_open and execution.end is not None and timestamp >= execution.end:
            continue
        changes = {}
        for symbol, opening in opening_prices.items():
            if is_next_open:
                price = next_open_prices.get(symbol)
            else:
                bar = bars[symbol].get(point["ts"])
                price = _price(bar["close"]) if bar is not None else None
            changes[symbol] = price - opening if price is not None else None
        if auction is not None:
            point["auction"] = {}
            for field, quantities in auction.quantities.items():
                incomplete = auction.incomplete_orders if field in ("submitted", "not_submitted") else auction.incomplete_fills
                amount, notional = (None, None) if incomplete else _leg_values(quantities.items(), changes, opening_prices)
                point["auction"].update(_loss_fields(field, amount, notional))
                if latest_tables is not None and point is latest:
                    latest_tables[field] = _latest_trade_table(
                        point, quantities.items(), symbols, bars, opening_prices, incomplete=incomplete,
                    )
        if execution.incomplete_from is not None and timestamp >= execution.incomplete_from:
            if latest_tables is not None and point is latest:
                for field in ("delayed_loss", "pending_loss"):
                    latest_tables[field] = _latest_trade_table(
                        point, (), symbols, bars, opening_prices, incomplete=True,
                    )
            continue
        while (fill is not None and fill.trade_time <= timestamp
               and (execution.end is None or fill.trade_time < execution.end)):
            symbol = ricequant_order_book_id(fill.stock_code)
            filled_qty[symbol] += fill.signed_qty
            fills_by_side[symbol, fill.signed_qty > 0] += fill.signed_qty
            opening = opening_prices.get(symbol)
            filled_notional = (
                filled_notional + opening * abs(fill.signed_qty)
                if filled_notional is not None and opening is not None else None
            )
            if actual_loss is not None and opening is not None and fill.price is not None:
                actual_loss += (fill.price - opening) * fill.signed_qty
            else:
                actual_loss = None
            fill = next(fills, None)

        executed = [(symbol, qty) for (symbol, _), qty in fills_by_side.items()]
        delayed_loss, delayed_notional = _leg_values(executed, changes, opening_prices)
        pending = {symbol: qty - filled_qty.get(symbol, 0) for symbol, qty in signed_plan.items()}
        pending_loss, pending_notional = _leg_values(pending.items(), changes, opening_prices)
        delay_cost = delayed_loss - actual_loss if delayed_loss is not None and actual_loss is not None else None
        point["execution"] = {
            **_loss_fields("delayed_loss", delayed_loss, delayed_notional),
            **_loss_fields("pending_loss", pending_loss, pending_notional),
            **_loss_fields("actual_loss", actual_loss, filled_notional),
            **_loss_fields("delay_cost", delay_cost, delayed_notional),
        }
        if latest_tables is not None and point is latest:
            latest_tables["delayed_loss"] = _latest_trade_table(point, executed, symbols, bars, opening_prices)
            latest_tables["pending_loss"] = _latest_trade_table(
                point, pending.items(), symbols, bars, opening_prices, pending=True,
            )


def build_minute_trade_loss(
    trades: list[dict[str, Any]],
    minutes: list[dict[str, Any]],
    *,
    include_stock_series: bool = True,
    execution: PlanExecution | None = None,
    auction: AuctionLegs | None = None,
    include_latest_tables: bool = False,
    next_open: tuple[str, dict[str, Decimal]] | None = None,
) -> dict[str, Any]:
    """Use a constant gross opening notional; incomplete minutes remain gaps."""
    symbols = {ricequant_order_book_id(row["stock_code"]): row for row in trades}
    bars: dict[str, dict[str, dict[str, Any]]] = {symbol: {} for symbol in symbols}
    for row in minutes:
        symbol = str(row["order_book_id"])
        if symbol not in bars:
            raise ValueError(f"unexpected minute symbol: {symbol}")
        ts = _shanghai_time(row["ts"]).isoformat(sep=" ", timespec="milliseconds")
        if ts in bars[symbol]:
            raise ValueError(f"duplicate minute for {symbol} at {ts}")
        bars[symbol][ts] = row

    opening_prices: dict[str, Decimal] = {}
    book = []
    for symbol, trade in symbols.items():
        opening = None
        if bars[symbol]:
            first = min(bars[symbol])
            # A later minute's open is not the day's opening price. Accept the
            # opening bar's source label (09:30 or 09:31), without moving it.
            if datetime.fromisoformat(first).time() <= time(9, 31):
                opening = _price(bars[symbol][first]["open"])
        if opening is not None:
            opening_prices[symbol] = opening
        book.append({**trade, "open_price": float(opening) if opening is not None else None})

    missing_open = [row["stock_code"] for row in book if row["open_price"] is None]
    missing_minutes = [trade["stock_code"] for symbol, trade in symbols.items() if not bars[symbol]]
    opening_notional = sum(
        (opening_prices[symbol] * trade["trade_qty"]
         for symbol, trade in symbols.items() if symbol in opening_prices),
        Decimal(0),
    ) if not missing_open else None
    denominator = loss_bps_denominator(opening_notional) if execution is not None else opening_notional
    stock_series = {}
    if include_stock_series:
        for symbol, trade in symbols.items():
            opening = opening_prices.get(symbol)
            amount = opening * trade["trade_qty"] if opening is not None else None
            weight = amount / opening_notional if amount is not None and opening_notional else None
            stock_series[symbol] = {
                **trade,
                "open_price": float(opening) if opening is not None else None,
                "open_amount": float(amount) if amount is not None else None,
                "weight": float(weight) if weight is not None else None,
                "points": [],
            }
    timestamps = sorted({ts for rows in bars.values() for ts in rows})
    timeline = []
    if timestamps:
        cursor = datetime.fromisoformat(timestamps[0])
        end = datetime.fromisoformat(timestamps[-1])
        while cursor <= end:
            if time(9, 30) <= cursor.time() <= time(11, 30) or time(13) <= cursor.time() <= time(15):
                timeline.append(cursor.isoformat(sep=" ", timespec="milliseconds"))
            cursor += timedelta(minutes=1)
    if next_open is not None:
        next_open_ts, next_open_prices = next_open
        timeline.append(next_open_ts)
    else:
        next_open_ts, next_open_prices = None, {}
    points = []
    for ts in timeline:
        is_next_open = ts == next_open_ts
        buy_loss = Decimal(0)
        sell_loss = Decimal(0)
        priced_count = 0
        for symbol, trade in symbols.items():
            bar = bars[symbol].get(ts)
            price = next_open_prices.get(symbol) if is_next_open else _price(bar["close"]) if bar else None
            opening = opening_prices.get(symbol)
            priced = price is not None and opening is not None
            loss = (price - opening) * trade["trade_qty"] if priced else None
            if loss is not None and trade["side"] == "SELL":
                loss = -loss
            if include_stock_series:
                stock_series[symbol]["points"].append({
                    "ts": ts,
                    ("open" if is_next_open else "close"): float(price) if price is not None else None,
                    "price_change_bps": float((price / opening - 1) * 10_000) if priced else None,
                    "weighted_loss_bps": (
                        float(loss / denominator * 10_000)
                        if loss is not None and denominator else None
                    ),
                    "loss_amount": float(loss) if loss is not None else None,
                })
            if loss is None:
                continue
            if trade["side"] == "BUY":
                buy_loss += loss
            else:
                sell_loss += loss
            priced_count += 1
        complete = priced_count == len(trades) and bool(opening_notional)
        loss = buy_loss + sell_loss
        points.append({
            "ts": ts,
            "priced_count": priced_count,
            "loss_amount": float(loss) if complete else None,
            "buy_loss_amount": float(buy_loss) if complete else None,
            "sell_loss_amount": float(sell_loss) if complete else None,
            "loss_bps": float(loss / denominator * 10_000) if complete else None,
        })
    minute_points = points
    if next_open_ts is not None:
        minute_points = points[:-1]
        point = points[-1]
        close = minute_points[-1] if minute_points and minute_points[-1]["ts"][11:16] == "15:00" else None
        point["kind"] = "next_open"
        point["overnight_change_bps"] = (
            point["loss_bps"] - close["loss_bps"]
            if point["loss_bps"] is not None and close is not None and close["loss_bps"] is not None else None
        )
        point["missing_stock_codes"] = [
            trade["stock_code"] for symbol, trade in symbols.items() if symbol not in next_open_prices
        ]
    latest_tables = {} if include_latest_tables else None
    if execution is not None:
        _add_execution_points(
            points, symbols, bars, opening_prices, execution, auction, latest_tables,
            next_open_prices=next_open_prices if next_open_ts is not None else None,
        )
    if latest_tables is not None and minute_points:
        latest_tables["plan"] = _latest_trade_table(
            minute_points[-1], _signed_plan(symbols).items(), symbols, bars, opening_prices,
        )
    return {
        "trades": book,
        "stock_count": len(book),
        "buy_count": sum(row["side"] == "BUY" for row in book),
        "sell_count": sum(row["side"] == "SELL" for row in book),
        "open_amount": float(opening_notional) if opening_notional is not None else None,
        "loss_bps_denominator": float(denominator) if denominator is not None else None,
        "missing_open_stock_codes": missing_open,
        "missing_minute_stock_codes": missing_minutes,
        "points": points,
        "stock_series": list(stock_series.values()),
        **({"latest_tables": latest_tables} if latest_tables is not None else {}),
    }


def _plan_targets(quantities: dict[str, Any], version: str | None) -> list[dict[str, Any]]:
    return [{"stock_code": instrument.rsplit(".", 1)[0], "target_qty": qty,
             "target_version": version} for instrument, qty in quantities.items()]


def _is_flat_asset(asset: dict[str, Any]) -> bool:
    return asset["market_value"] is not None and Decimal(str(asset["market_value"])) == 0


def load_target_plans(mysql: MySqlSource, *, account: str, trader: str, trading_date: str) -> list[dict[str, Any]]:
    rows = mysql.query(
        """SELECT request_id, target_version, updated_at, payload FROM live_target_plan
        WHERE account_id = %(account_id)s AND trader_id = %(trader_id)s
          AND trade_date = %(trade_date)s AND status = 'committed'
        ORDER BY updated_at DESC, id DESC""",
        {"account_id": account, "trader_id": trader, "trade_date": trading_date},
    )
    plans = []
    for row in rows:
        payload = json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
        inputs = payload.get("inputs") or {}
        plans.append({
            "request_id": row["request_id"], "target_version": row["target_version"],
            "planning_time": str(_shanghai_time(row["updated_at"])),
            "execution_timezone": payload.get("execution_timezone", SHANGHAI.key),
            "targets": _plan_targets(payload["quantities"], row["target_version"]),
            "stage": (inputs.get("context") or {}).get("stage"),
            "actual_holdings": inputs.get("actual_holdings"),
        })
    return plans


def query_minute_trade_loss(
    mysql: MySqlSource,
    clickhouse: ClickHouseClient,
    *,
    account: str,
    trader: str,
    trading_date: str,
    request_id: str | None = None,
    historical: bool = False,
    include_execution: bool = False,
    include_latest_tables: bool = False,
) -> dict[str, Any]:
    day = date.fromisoformat(trading_date).isoformat()
    params = {"account_id": account, "trader_id": trader, "trade_date": day}
    identity = """
        account_id = %(account_id)s AND trader_id = %(trader_id)s
        AND trade_date = %(trade_date)s
    """
    plans = load_target_plans(mysql, account=account, trader=trader, trading_date=day)
    if request_id:
        selected = next((plan for plan in plans if plan["request_id"] == request_id), None)
    else:
        selected = plans[0] if plans else None
    if request_id and selected is None:
        raise ValueError("selected target planning does not exist for this account and date")
    result: dict[str, Any] = {
        "trade_date": day,
        "status": "missing_preopen_target",
        "stock_count": 0,
        "trades": [],
        "points": [],
    }
    result["target_plans"] = [
        {key: plan[key] for key in ("request_id", "target_version", "planning_time")}
        for plan in plans
    ]
    result["selected_request_id"] = selected["request_id"] if selected else None
    result["planning_time"] = selected["planning_time"] if selected else None
    result["target_versions"] = [selected["target_version"]] if selected else []
    result["position_snapshot_type"] = None
    if selected is None:
        return result
    if selected["stage"] == "opening_auction":
        result["position_snapshot_type"] = "before_auction"
        preopen_identity = f"{identity} AND {_PREOPEN_SNAPSHOT}"
        positions = mysql.query(
            f"SELECT stock_code, volume FROM live_position_snapshot WHERE {preopen_identity}",
            params,
        )
        if not positions:
            assets = mysql.query(
                f"SELECT market_value FROM live_asset_snapshot WHERE {preopen_identity}", params,
            )
            if not assets or not _is_flat_asset(assets[0]):
                result["status"] = "missing_preopen_positions"
                return result
        trades = build_trade_book(selected["targets"], positions)
    else:
        result["position_snapshot_type"] = "planning_inputs"
        holdings = selected["actual_holdings"]
        if holdings is None:
            result["status"] = "missing_planning_positions"
            return result
        positions = [
            {"stock_code": instrument.rsplit(".", 1)[0], "volume": quantity}
            for instrument, quantity in holdings.items()
        ]
        trades = build_trade_book(selected["targets"], positions, position_qty_key="planning_qty")
    stock_codes = [row["stock_code"] for row in trades]
    minutes = clickhouse.query(minute_loss_query(stock_codes, day, historical=historical)) if trades else []
    execution = None
    auction = None
    if include_execution and trades:
        selected_index = plans.index(selected)
        end_time = plans[selected_index - 1]["planning_time"] if selected_index else None
        start = _shanghai_time(selected["planning_time"])
        end = _shanghai_time(end_time) if end_time is not None else None
        source_timezone = ZoneInfo(selected["execution_timezone"])
        execution = _load_plan_execution(mysql, params, stock_codes, start, end, source_timezone)
        result["execution"] = {
            "start": selected["planning_time"],
            "end": end_time,
            "incomplete_fill_count": execution.incomplete_count,
            "unpriced_fill_count": sum(fill.price is None for fill in execution.fills),
        }
        if selected["stage"] == "opening_auction":
            auction = _load_auction_legs(
                mysql, params, trades, execution, selected["target_version"], source_timezone,
            )
            result["auction"] = {
                "incomplete_orders": auction.incomplete_orders,
                "incomplete_fills": auction.incomplete_fills,
            }
    result.update(build_minute_trade_loss(
        trades, minutes, execution=execution, auction=auction, include_latest_tables=include_latest_tables,
        next_open=_load_next_open(clickhouse, stock_codes, day) if historical and minutes else None,
    ))
    result["status"] = "ok" if trades else "no_trades"
    return result


def query_auction_trade_loss(
    mysql: MySqlSource,
    clickhouse: ClickHouseClient,
    *,
    account: str,
    trader: str,
    start: date,
    end: date,
) -> dict[str, Any]:
    if start > end:
        raise ValueError("start must be on or before end")

    start_date = quote_literal(start.isoformat())
    end_date = quote_literal(end.isoformat())
    calendar = clickhouse.query(f"""
        SELECT trade_date FROM (
            SELECT DISTINCT toString(cal_date) AS trade_date
            FROM dwd_trade_calendar
            WHERE exchange = 'SSE' AND is_open = 1
              AND cal_date BETWEEN toDate({start_date}) AND toDate({end_date})
            UNION ALL
            SELECT trade_date FROM (
                SELECT toString(cal_date) AS trade_date
                FROM dwd_trade_calendar
                WHERE exchange = 'SSE' AND is_open = 1 AND cal_date > toDate({end_date})
                ORDER BY cal_date
                LIMIT 1
            )
        )
        ORDER BY trade_date
    """)
    sessions = [row["trade_date"] for row in calendar]
    next_sessions = dict(zip(sessions, sessions[1:]))
    days = {day: {"trade_date": day, "status": "missing_auction_plan", "valid_minutes": 0}
            for day in sessions if day <= end.isoformat()}
    result = {"start": start.isoformat(), "end": end.isoformat(), "days": list(days.values()), "points": []}
    if not days:
        return result

    params = {"account_id": account, "trader_id": trader, "start": start, "end": end}
    identity = """
        account_id = %(account_id)s AND trader_id = %(trader_id)s
        AND trade_date BETWEEN %(start)s AND %(end)s
    """
    rows = mysql.query(
        f"""SELECT trade_date, request_id, target_version, updated_at,
                   JSON_EXTRACT(payload, '$.quantities') AS quantities,
                   JSON_UNQUOTE(JSON_EXTRACT(payload, '$.execution_timezone')) AS execution_timezone,
                   JSON_UNQUOTE(JSON_EXTRACT(payload, '$.inputs.context.stage')) AS stage
        FROM live_target_plan
        WHERE {identity} AND status = 'committed'
        ORDER BY trade_date, updated_at DESC, id DESC""",
        params,
    )
    plans = {}
    newer_commit = {}
    for row in rows:
        day = str(row["trade_date"])
        if day not in days or day in plans:
            continue
        if row["stage"] == "opening_auction":
            plans[day] = row, newer_commit.get(day)
        else:
            newer_commit[day] = row["updated_at"]
    if not plans:
        return result

    snapshots = f"{identity} AND {_PREOPEN_SNAPSHOT}"
    positions = defaultdict(list)
    for row in mysql.query(
        f"SELECT trade_date, stock_code, volume FROM live_position_snapshot WHERE {snapshots}", params,
    ):
        positions[str(row["trade_date"])].append(row)
    flat_days = set()
    if plans.keys() - positions.keys():
        assets = mysql.query(
            f"SELECT trade_date, market_value FROM live_asset_snapshot WHERE {snapshots}", params,
        )
        flat_days = {str(row["trade_date"]) for row in assets if _is_flat_asset(row)}

    fields = {
        "execution": ("delayed_loss", "pending_loss"),
        "auction": ("submitted", "not_submitted", "filled", "remaining"),
    }
    samples = defaultdict(lambda: defaultdict(list))
    for day, (plan, end_time) in plans.items():
        coverage = days[day]
        coverage.update(request_id=plan["request_id"], target_version=plan["target_version"],
                        planning_time=str(plan["updated_at"]))
        if day not in positions and day not in flat_days:
            coverage["status"] = "missing_preopen_positions"
            continue
        quantities = plan["quantities"]
        if isinstance(quantities, str):
            quantities = json.loads(quantities)
        trades = build_trade_book(_plan_targets(quantities, plan["target_version"]), positions[day])
        if not trades:
            coverage["status"] = "no_trades"
            continue

        stock_codes = [row["stock_code"] for row in trades]
        minutes = clickhouse.query(minute_loss_query(stock_codes, day, historical=True))
        if not minutes:
            coverage.update(status="missing_minutes", open_amount=None)
            continue
        day_params = {"account_id": account, "trader_id": trader, "trade_date": day}
        plan_start = _shanghai_time(plan["updated_at"])
        plan_end = _shanghai_time(end_time) if end_time is not None else None
        source_timezone = ZoneInfo(plan["execution_timezone"] or SHANGHAI.key)
        execution = _load_plan_execution(mysql, day_params, stock_codes, plan_start, plan_end, source_timezone)
        auction = _load_auction_legs(mysql, day_params, trades, execution, plan["target_version"], source_timezone)
        next_day = next_sessions.get(day)
        daily = build_minute_trade_loss(
            trades, minutes, include_stock_series=False, execution=execution, auction=auction,
            next_open=_load_opening_prices(clickhouse, stock_codes, next_day) if next_day else None,
        )
        valid = [point for point in daily["points"] if point["loss_bps"] is not None and point.get("kind") != "next_open"]
        coverage.update(open_amount=daily["open_amount"], valid_minutes=len(valid))
        if daily["missing_open_stock_codes"]:
            coverage["status"] = "missing_open_prices"
        elif not valid:
            coverage["status"] = "missing_complete_minutes"
        else:
            coverage["status"] = "ok"
        for point in daily["points"]:
            minute = "next_open" if point.get("kind") == "next_open" else point["ts"][11:16]
            if point["loss_bps"] is not None:
                samples[minute]["plan"].append((point["loss_amount"], daily["loss_bps_denominator"]))
            for group, names in fields.items():
                values = point.get(group, {})
                for name in names:
                    if values.get(f"{name}_bps") is not None:
                        samples[minute][name].append((values[f"{name}_amount"], values[f"{name}_bps_denominator"]))

    if samples:
        labels = [f"{minute // 60:02d}:{minute % 60:02d}"
                  for minute in (*range(9 * 60 + 30, 11 * 60 + 31), *range(13 * 60, 15 * 60 + 1))]
        names = ("plan", *fields["execution"], *fields["auction"])
        for label in (*labels, "next_open"):
            series = {}
            bucket = samples.get(label, {})
            for name in names:
                observations = bucket.get(name, [])
                denominator = fsum(opening for _, opening in observations)
                series[name] = {
                    "loss_bps": fsum(loss for loss, _ in observations) / denominator * 10_000 if denominator else None,
                    "valid_days": len(observations),
                    "loss_bps_denominator": denominator,
                }
            result["points"].append({"minute": label, "series": series})
    return result
