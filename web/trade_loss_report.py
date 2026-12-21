"""Minute execution-loss estimates for archived planning requests."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from math import fsum
from typing import Any

from web.db import ClickHouseClient, MySqlSource, quote_literal, ricequant_order_book_id


_PREOPEN_SNAPSHOT = "status = 'ok' AND snapshot_type = 'before_auction'"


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
        SELECT order_book_id, toString(datetime) AS ts, open, close
        FROM ricequant_stock_minute
        WHERE trading_date = toDate32({quote_literal(day)})
          AND order_book_id IN ({symbols})
          AND {sessions}
        ORDER BY datetime, order_book_id
        """
    # Take the entire latest observation, including NULLs, from this append-only
    # stream. Separate argMax(open) / argMax(close) would mix observation versions.
    return f"""
    SELECT order_book_id, toString(datetime) AS ts,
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


def build_minute_trade_loss(
    trades: list[dict[str, Any]],
    minutes: list[dict[str, Any]],
    *,
    include_stock_series: bool = True,
) -> dict[str, Any]:
    """Use a constant gross opening notional; incomplete minutes remain gaps."""
    symbols = {ricequant_order_book_id(row["stock_code"]): row for row in trades}
    bars: dict[str, dict[str, dict[str, Any]]] = {symbol: {} for symbol in symbols}
    for row in minutes:
        symbol = str(row["order_book_id"])
        if symbol not in bars:
            raise ValueError(f"unexpected minute symbol: {symbol}")
        ts = datetime.fromisoformat(str(row["ts"])).isoformat(sep=" ", timespec="milliseconds")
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
    points = []
    for ts in timeline:
        buy_loss = Decimal(0)
        sell_loss = Decimal(0)
        priced_count = 0
        for symbol, trade in symbols.items():
            bar = bars[symbol].get(ts)
            close = _price(bar["close"]) if bar else None
            opening = opening_prices.get(symbol)
            priced = close is not None and opening is not None
            loss = (close - opening) * trade["trade_qty"] if priced else None
            if loss is not None and trade["side"] == "SELL":
                loss = -loss
            if include_stock_series:
                stock_series[symbol]["points"].append({
                    "ts": ts,
                    "close": float(close) if close is not None else None,
                    "price_change_bps": float((close / opening - 1) * 10_000) if priced else None,
                    "weighted_loss_bps": (
                        float(loss / opening_notional * 10_000)
                        if loss is not None and opening_notional else None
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
            "loss_bps": float(loss / opening_notional * 10_000) if complete else None,
        })
    return {
        "trades": book,
        "stock_count": len(book),
        "buy_count": sum(row["side"] == "BUY" for row in book),
        "sell_count": sum(row["side"] == "SELL" for row in book),
        "open_amount": float(opening_notional) if opening_notional is not None else None,
        "missing_open_stock_codes": missing_open,
        "missing_minute_stock_codes": missing_minutes,
        "points": points,
        "stock_series": list(stock_series.values()),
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
            "planning_time": str(row["updated_at"]),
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
    minutes = clickhouse.query(minute_loss_query(
        [row["stock_code"] for row in trades], day, historical=historical,
    )) if trades else []
    result.update(build_minute_trade_loss(trades, minutes))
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

    calendar = clickhouse.query(f"""
        SELECT DISTINCT toString(cal_date) AS trade_date
        FROM dwd_trade_calendar
        WHERE exchange = 'SSE' AND is_open = 1
          AND cal_date BETWEEN toDate({quote_literal(start.isoformat())})
                           AND toDate({quote_literal(end.isoformat())})
        ORDER BY trade_date
    """)
    days = {row["trade_date"]: {"trade_date": row["trade_date"], "status": "missing_auction_plan",
                                "valid_minutes": 0} for row in calendar}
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
                   JSON_EXTRACT(payload, '$.quantities') AS quantities
        FROM live_target_plan
        WHERE {identity} AND status = 'committed'
          AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.inputs.context.stage')) = 'opening_auction'
        ORDER BY trade_date, updated_at DESC, id DESC""",
        params,
    )
    plans = {}
    for row in rows:
        day = str(row["trade_date"])
        if day in days:
            plans.setdefault(day, row)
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

    samples = defaultdict(list)
    for day, plan in plans.items():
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

        minutes = clickhouse.query(minute_loss_query([row["stock_code"] for row in trades], day, historical=True))
        daily = build_minute_trade_loss(trades, minutes, include_stock_series=False)
        valid = [point for point in daily["points"] if point["loss_bps"] is not None]
        coverage.update(open_amount=daily["open_amount"], valid_minutes=len(valid))
        if not minutes:
            coverage["status"] = "missing_minutes"
        elif daily["missing_open_stock_codes"]:
            coverage["status"] = "missing_open_prices"
        elif not valid:
            coverage["status"] = "missing_complete_minutes"
        else:
            coverage["status"] = "ok"
        for point in valid:
            samples[point["ts"][11:16]].append((daily["open_amount"], point["loss_amount"], point["loss_bps"]))

    if samples:
        for first, last in ((9 * 60 + 30, 11 * 60 + 30), (13 * 60, 15 * 60)):
            for minute in range(first, last + 1):
                label = f"{minute // 60:02d}:{minute % 60:02d}"
                observations = samples.get(label, [])
                open_amount = fsum(amount for amount, _, _ in observations)
                result["points"].append({
                    "minute": label,
                    "valid_days": len(observations),
                    "open_amount": open_amount,
                    "amount_weighted_bps": (
                        fsum(loss for _, loss, _ in observations) / open_amount * 10_000 if observations else None
                    ),
                    "daily_mean_bps": (
                        fsum(bps for _, _, bps in observations) / len(observations) if observations else None
                    ),
                })
    return result
