#!/usr/bin/env python3
"""Calculate and persist daily realised/unrealised stock returns.

The calculation is intentionally an operations/reporting script.  It reads the
live MySQL snapshots and trades, uses the tick snapshot's previous close, and
writes one idempotent result table in MySQL.  It does not participate in any
strategy or order-routing decision.  Accounts are calculated and committed
independently so corrupt data in one account does not prevent valid accounts
from being persisted.

For each account/trader/stock/day the generated rows are:

* ``buy``: ``(close - fill_price) * bought_qty - commission``
* ``sell``: ``(fill_price - pre_close) * sold_qty - commission - stamp_tax``
* ``hold``: ``(close - pre_close) * unchanged_qty``
* ``all``: the sum of the above rows

``unchanged_qty`` is the portion of the closing position that was not bought
today (``after_trading volume - today's buy volume``).  The opening quantity is
reconstructed from today's snapshot: ``snapshot volume - buys at/before snapshot
time + sells at/before snapshot time``. This retains credited bonus shares while
removing opening-auction fills already included in a 09:27 snapshot. It is
reconciled with ``opening volume - today's sell volume``; a discrepancy fails
loudly so that a partial/missing snapshot is not silently reported as P&L.

By default, the portfolio ``summary`` uses the change in after-trading net value
from the previous trading day: ``net value = market_value + cash + frozen_cash``
from ``live_asset_snapshot``, less recorded cash deposits effective on or before
each snapshot date. The deposits for account 8886569186 are CNY 150,000 on
2026-11-19 and CNY 100,000 on 2026-12-18. Both affect the return-rate base.
Its return rate is the change divided by the previous adjusted net value.
If either day's asset snapshot is missing, the summary falls
back to the sum of the per-stock returns above. Pass
``--account-return-method positions-and-trades`` to always calculate the summary
from positions and trades instead.

Prices prefer the day's ``after_trading`` tick snapshot. Stocks absent from that
snapshot use the same day's ``whole_market`` snapshot, including auction exits.

Usage::

    python -m scripts.calculate_daily_returns --trade-date 2026-07-27
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections import defaultdict
from datetime import date
from datetime import datetime
from decimal import Decimal
from decimal import ROUND_HALF_UP
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from monitoring.dingtalk_alert import load_env  # noqa: E402

LOGGER = logging.getLogger("calculate_daily_returns")
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
ZERO = Decimal("0")
COMMISSION_RATE = Decimal("0.0001")  # 万 1
MIN_COMMISSION = Decimal("5")
STAMP_TAX_RATE = Decimal("0.00005")  # 万 5
MONEY_QUANTUM = Decimal("0.0001")
RATE_QUANTUM = Decimal("0.00000001")
TRADE_CALENDAR_TABLE = "trade_calendar"
ASSET_SNAPSHOT_METHOD = "asset-snapshot"
POSITIONS_AND_TRADES_METHOD = "positions-and-trades"
ACCOUNT_RETURN_METHODS = (ASSET_SNAPSHOT_METHOD, POSITIONS_AND_TRADES_METHOD)
# Keep deposit adjustments in sync with web/returns_report.py and
# scripts/weekly_slippage_return_report.sql. Positive amounts are cash inflows.
ACCOUNT_CASH_DEPOSITS = {
    "8886569186": (
        (date(2026, 11, 19), Decimal("150000")),
        (date(2026, 12, 18), Decimal("100000")),
    ),
}


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _decimal(value: Any, default: Decimal = ZERO) -> Decimal:
    if value is None or value == "":
        return default
    return Decimal(str(value))


def _money(value: Decimal) -> Decimal:
    return value.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)


def _rate(value: Decimal, base: Decimal) -> Decimal | None:
    if base <= ZERO:
        return None
    return (value / base).quantize(RATE_QUANTUM, rounding=ROUND_HALF_UP)


def _normalise_side(value: Any) -> str:
    text = str(value or "").strip().upper()
    if text in {"BUY", "B", "买入"}:
        return "buy"
    if text in {"SELL", "S", "卖出"}:
        return "sell"
    raise ValueError(f"unsupported live_trade side: {value!r}")


def _symbol_keys(*values: Any) -> set[str]:
    """Return exact and six-digit keys, tolerating source code formatting."""
    keys: set[str] = set()
    for value in values:
        if value is None:
            continue
        text = str(value).strip().upper()
        if not text:
            continue
        keys.add(text)
        digits = "".join(char for char in text if char.isdigit())
        if len(digits) >= 6:
            keys.add(digits[:6])
    return keys


def _row_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row["account_id"]),
        str(row["trader_id"]),
        str(row["instrument_id"]),
    )


def _price_lookup(rows: list[dict[str, Any]], column: str) -> dict[str, Decimal]:
    prices: dict[str, Decimal] = {}
    for row in rows:
        value = row.get(column)
        if value is None:
            continue
        for key in _symbol_keys(row.get("stock_code"), row.get("instrument_id"), row.get("symbol")):
            prices[key] = _decimal(value)
    return prices


def _find_price(prices: dict[str, Decimal], *symbols: Any) -> Decimal | None:
    for key in _symbol_keys(*symbols):
        if key in prices:
            return prices[key]
    return None


def _weighted_price(trades: list[dict[str, Any]]) -> tuple[int, Decimal, Decimal]:
    quantity = sum(int(row.get("quantity") or 0) for row in trades)
    if quantity <= 0:
        return 0, ZERO, ZERO
    amount = sum(
        _decimal(row.get("amount"))
        if row.get("amount") is not None
        else _decimal(row.get("price")) * int(row.get("quantity") or 0)
        for row in trades
    )
    return quantity, amount / Decimal(quantity), amount


def _asset_net_value(row: dict[str, Any]) -> Decimal:
    """Exclude cash deposits according to the asset snapshot's own date."""
    for column in ("market_value", "cash", "frozen_cash"):
        if row[column] is None:
            raise ValueError(
                f"missing {column} in after-trading asset snapshot for {row['account_id']}/{row['trader_id']}",
            )
    snapshot_date = date.fromisoformat(str(row["trade_date"]))
    deposits = sum(
        (amount for effective_date, amount in ACCOUNT_CASH_DEPOSITS.get(str(row["account_id"]), ())
         if effective_date <= snapshot_date),
        ZERO,
    )
    net_value = sum((_decimal(row[column]) for column in ("market_value", "cash", "frozen_cash")), ZERO)
    return net_value - deposits


def _local_datetime(value: Any, *, field: str) -> datetime:
    if value is None or value == "":
        raise ValueError(f"missing {field}")
    result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if result.tzinfo is not None:
        result = result.astimezone(SHANGHAI_TZ).replace(tzinfo=None)
    return result


def reconstruct_opening_quantity(
    trade_date: date | str,
    snapshot: dict[str, Any],
    trades: list[dict[str, Any]],
) -> int:
    """Undo same-day fills included in the position snapshot, without mutating it."""
    requested_date = date.fromisoformat(str(trade_date))
    snapshot_date = date.fromisoformat(str(snapshot["trade_date"]))
    quantity = int(snapshot["volume"] or 0)
    # Preserve the existing previous-trading-day baseline for accounts with no
    # current-day snapshot. Today's fills are not part of yesterday's snapshot.
    if snapshot_date < requested_date:
        return quantity
    if snapshot_date != requested_date:
        raise ValueError(f"position snapshot date {snapshot_date} is after {requested_date}")
    key = "/".join(_row_key(snapshot))
    snapshot_time = _local_datetime(snapshot["write_time"], field=f"snapshot write_time for {key}")
    if snapshot_time.date() != requested_date:
        raise ValueError(f"snapshot write_time is not on {requested_date} for {key}")
    for trade in trades:
        trade_time = _local_datetime(trade["trade_time"], field=f"trade_time for {key}")
        if trade_time.date() != requested_date:
            raise ValueError(f"trade_time is not on {requested_date} for {key}")
        if trade_time <= snapshot_time:
            trade_quantity = int(trade["quantity"])
            quantity += -trade_quantity if _normalise_side(trade["side"]) == "buy" else trade_quantity
    if quantity < 0:
        raise ValueError(f"negative reconstructed opening quantity for {key} on {requested_date}: {quantity}")
    return quantity


def calculate_records(
    trade_date: date | str,
    trades: list[dict[str, Any]],
    before_positions: list[dict[str, Any]],
    after_positions: list[dict[str, Any]],
    ticks: list[dict[str, Any]],
    *,
    current_asset: dict[str, Any] | None = None,
    previous_asset: dict[str, Any] | None = None,
    account_return_method: str = ASSET_SNAPSHOT_METHOD,
) -> list[dict[str, Any]]:
    """Build detail and summary rows without database side effects.

    This public, pure function is also the calculation boundary for tests and
    makes the financial convention explicit independently of the SQL readers.
    Asset snapshots include ``trade_date`` so each endpoint's cash deposits can
    be excluded independently. Before-position snapshots include ``trade_date``
    and ``write_time``; trades include ``trade_time`` to reconstruct day-start
    quantities without counting opening-auction fills twice.
    """
    if account_return_method not in ACCOUNT_RETURN_METHODS:
        raise ValueError(
            f"unsupported account return method: {account_return_method!r}; "
            f"expected one of {ACCOUNT_RETURN_METHODS}",
        )
    trade_date_text = str(trade_date)
    before_by_key = {_row_key(row): row for row in before_positions}
    after_by_key = {_row_key(row): row for row in after_positions}
    trades_by_key: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in trades:
        trades_by_key[_row_key(row)].append(row)

    close_prices = _price_lookup(ticks, "last_price")
    open_prices = _price_lookup(ticks, "open")
    pre_close_prices = _price_lookup(ticks, "last_close")
    all_keys = set(before_by_key) | set(after_by_key) | set(trades_by_key)
    details: list[dict[str, Any]] = []

    for key in sorted(all_keys):
        account_id, trader_id, instrument_id = key
        before = before_by_key.get(key)
        after = after_by_key.get(key)
        stock_code = str(
            (after or before or (trades_by_key[key][0] if trades_by_key[key] else {})).get("stock_code")
            or instrument_id
        )
        instrument_trades = trades_by_key.get(key, [])
        buys = [row for row in instrument_trades if _normalise_side(row.get("side")) == "buy"]
        sells = [row for row in instrument_trades if _normalise_side(row.get("side")) == "sell"]
        buy_qty, buy_price, buy_amount = _weighted_price(buys)
        sell_qty, sell_price, sell_amount = _weighted_price(sells)
        before_qty = reconstruct_opening_quantity(trade_date, before, instrument_trades) if before is not None else 0
        after_qty = int((after or {}).get("volume") or 0)
        # Some broker snapshots retain zero-volume rows after a position is
        # closed.  They are neither a holding nor a trade and must not require a
        # tick/price or produce a zero-return stock record.
        if before_qty == 0 and after_qty == 0 and buy_qty == 0 and sell_qty == 0:
            continue
        unchanged_from_after = max(0, after_qty - buy_qty)
        unchanged_from_before = max(0, before_qty - sell_qty)
        if before is not None and after is not None and unchanged_from_after != unchanged_from_before:
            raise ValueError(
                f"position reconciliation failed for {account_id}/{trader_id}/{instrument_id} on "
                f"{trade_date_text}: before={before_qty}, buy={buy_qty}, sell={sell_qty}, after={after_qty}",
            )
        unchanged_qty = unchanged_from_after if after is not None else unchanged_from_before
        close = _find_price(close_prices, stock_code, instrument_id)
        pre_close = _find_price(pre_close_prices, stock_code, instrument_id)
        open_price = _find_price(open_prices, stock_code, instrument_id)
        if (buy_qty or unchanged_qty) and close is None:
            raise ValueError(f"missing today close in live_stock_tick_snapshot for {instrument_id} on {trade_date_text}")
        if (sell_qty or unchanged_qty) and pre_close is None:
            raise ValueError(f"missing last_close in live_stock_tick_snapshot for {instrument_id} on {trade_date_text}")

        cost_price = _decimal((before or after or {}).get("avg_price"), default=ZERO) or None
        common = {
            "trade_date": trade_date_text,
            "account_id": account_id,
            "trader_id": trader_id,
            "instrument_id": instrument_id,
            "stock_code": stock_code,
            "cost_price": cost_price,
            "pre_close": pre_close,
            "close_price": close,
            "open_price": open_price,
        }
        rows: list[dict[str, Any]] = []
        if buy_qty:
            fee = max(_money(buy_amount * COMMISSION_RATE), MIN_COMMISSION)
            pnl = _money((close - buy_price) * buy_qty - fee)
            rows.append({
                **common, "calculation_type": "buy", "quantity": buy_qty, "trade_price": buy_price,
                "fee": fee, "tax": ZERO, "return_amount": pnl,
                "reference_amount": _money(buy_amount), "return_rate": _rate(pnl, buy_amount),
            })
        if sell_qty:
            fee = max(_money(sell_amount * COMMISSION_RATE), MIN_COMMISSION)
            tax = _money(sell_amount * STAMP_TAX_RATE)
            reference = pre_close * sell_qty  # guaranteed above
            pnl = _money((sell_price - pre_close) * sell_qty - fee - tax)  # type: ignore[operator]
            rows.append({
                **common, "calculation_type": "sell", "quantity": sell_qty, "trade_price": sell_price,
                "fee": fee, "tax": tax, "return_amount": pnl,
                "reference_amount": _money(reference), "return_rate": _rate(pnl, reference),
            })
        if unchanged_qty:
            reference = pre_close * unchanged_qty  # guaranteed above
            pnl = _money((close - pre_close) * unchanged_qty)  # type: ignore[operator]
            rows.append({
                **common, "calculation_type": "hold", "quantity": unchanged_qty, "trade_price": None,
                "fee": ZERO, "tax": ZERO, "return_amount": pnl,
                "reference_amount": _money(reference), "return_rate": _rate(pnl, reference),
            })
        if rows:
            total_reference = sum((_decimal(row["reference_amount"]) for row in rows), ZERO)
            total_return = sum((_decimal(row["return_amount"]) for row in rows), ZERO)
            rows.append({
                **common, "calculation_type": "all", "quantity": sum(int(row["quantity"]) for row in rows),
                "trade_price": None, "fee": _money(sum((_decimal(row["fee"]) for row in rows), ZERO)),
                "tax": _money(sum((_decimal(row["tax"]) for row in rows), ZERO)),
                "return_amount": _money(total_return), "reference_amount": _money(total_reference),
                "return_rate": _rate(total_return, total_reference),
            })
            details.extend(rows)

    summaries: list[dict[str, Any]] = []
    by_account: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in details:
        if row["calculation_type"] == "all":
            by_account[(row["account_id"], row["trader_id"])].append(row)
    summary_keys = set(by_account)
    asset_key = None
    if (
        account_return_method == ASSET_SNAPSHOT_METHOD
        and current_asset is not None
        and previous_asset is not None
    ):
        asset_key = (str(current_asset["account_id"]), str(current_asset["trader_id"]))
        previous_key = (str(previous_asset["account_id"]), str(previous_asset["trader_id"]))
        if asset_key != previous_key:
            raise ValueError("current and previous asset snapshots must belong to the same account/trader")
        current_net_value = _asset_net_value(current_asset)
        previous_net_value = _asset_net_value(previous_asset)
        summary_keys.add(asset_key)
    for account_id, trader_id in sorted(summary_keys):
        key = (account_id, trader_id)
        rows = by_account[key]
        reference = sum((_decimal(row["reference_amount"]) for row in rows), ZERO)
        pnl = sum((_decimal(row["return_amount"]) for row in rows), ZERO)
        if key == asset_key:
            reference = previous_net_value
            pnl = current_net_value - reference
        summaries.append({
            "trade_date": trade_date_text, "account_id": account_id, "trader_id": trader_id,
            # ``all`` keeps the type vocabulary identical to a per-stock total;
            # the stock/instrument value distinguishes the portfolio summary.
            "instrument_id": "summary", "stock_code": "summary", "calculation_type": "all",
            "quantity": sum(int(row["quantity"]) for row in rows), "cost_price": None,
            "trade_price": None, "pre_close": None, "close_price": None, "open_price": None,
            "fee": _money(sum((_decimal(row["fee"]) for row in rows), ZERO)),
            "tax": _money(sum((_decimal(row["tax"]) for row in rows), ZERO)),
            "return_amount": _money(pnl), "reference_amount": _money(reference),
            "return_rate": _rate(pnl, reference),
        })
    return details + summaries


def calculate_records_by_account(
    trade_date: date | str,
    trades: list[dict[str, Any]],
    before_positions: list[dict[str, Any]],
    after_positions: list[dict[str, Any]],
    ticks: list[dict[str, Any]],
    *,
    current_assets: list[dict[str, Any]] | None = None,
    previous_assets: list[dict[str, Any]] | None = None,
    account_return_method: str = ASSET_SNAPSHOT_METHOD,
) -> tuple[
    dict[tuple[str, str], list[dict[str, Any]]],
    dict[tuple[str, str], Exception],
]:
    """Calculate each account independently and retain account-local failures."""
    trades_by_account: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    before_by_account: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    after_by_account: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for source, grouped in (
        (trades, trades_by_account),
        (before_positions, before_by_account),
        (after_positions, after_by_account),
    ):
        for row in source:
            key = (str(row["account_id"]), str(row["trader_id"]))
            grouped[key].append(row)

    # Each account/trader has one snapshot per trade_date and snapshot_type.
    current_assets_by_account = {
        (str(row["account_id"]), str(row["trader_id"])): row for row in current_assets or []
    }
    previous_assets_by_account = {
        (str(row["account_id"]), str(row["trader_id"])): row for row in previous_assets or []
    }
    account_keys = (
        set(trades_by_account) | set(before_by_account) | set(after_by_account)
        | set(current_assets_by_account) | set(previous_assets_by_account)
    )
    records: dict[tuple[str, str], list[dict[str, Any]]] = {}
    failures: dict[tuple[str, str], Exception] = {}
    for key in sorted(account_keys):
        try:
            records[key] = calculate_records(
                trade_date,
                trades_by_account[key],
                before_by_account[key],
                after_by_account[key],
                ticks,
                current_asset=current_assets_by_account.get(key),
                previous_asset=previous_assets_by_account.get(key),
                account_return_method=account_return_method,
            )
        except Exception as exc:
            failures[key] = exc
    return records, failures


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", default=_env("QAPP_ENV_FILE"))
    parser.add_argument("--trade-date", default=_env("DAILY_RETURN_TRADE_DATE"), help="YYYY-MM-DD; defaults to today in Asia/Shanghai.")
    parser.add_argument("--account-id", default=_env("DAILY_RETURN_ACCOUNT_ID"))
    parser.add_argument("--trader-id", default=_env("DAILY_RETURN_TRADER_ID"))
    parser.add_argument("--mysql-host", default=_env("MYSQL_HOST", "localhost"))
    parser.add_argument("--mysql-port", type=int, default=int(_env("MYSQL_PORT", "3306") or "3306"))
    parser.add_argument("--mysql-user", default=_env("MYSQL_USER", "root"))
    parser.add_argument("--mysql-password", default=_env("MYSQL_PASSWORD", ""))
    parser.add_argument("--mysql-database", default=_env("MYSQL_DATABASE", "backtest"))
    parser.add_argument("--mysql-result-table", default=_env("DAILY_RETURN_MYSQL_TABLE", "live_daily_stock_return"))
    parser.add_argument(
        "--account-return-method",
        choices=ACCOUNT_RETURN_METHODS,
        default=_env("DAILY_RETURN_ACCOUNT_RETURN_METHOD", ASSET_SNAPSHOT_METHOD),
        help=(
            "Portfolio summary calculation: asset-snapshot (default, change in after-trading net value) "
            "or positions-and-trades (sum of per-stock position/trade returns)."
        ),
    )
    parser.add_argument("--no-create-table", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--log-level", default=_env("QMT_LOG_LEVEL", "INFO"))
    return parser


def _connect_mysql(args: argparse.Namespace):
    try:
        import pymysql
    except ImportError as exc:  # pragma: no cover - deployment dependency
        raise ImportError("pymysql is required to calculate daily returns") from exc
    return pymysql.connect(host=args.mysql_host, port=args.mysql_port, user=args.mysql_user,
                           password=args.mysql_password, database=args.mysql_database,
                           charset="utf8mb4", autocommit=False, cursorclass=pymysql.cursors.DictCursor)


def _filters(args: argparse.Namespace, prefix: str = "") -> tuple[str, list[Any]]:
    filters: list[str] = []
    params: list[Any] = []
    if args.account_id:
        filters.append(f"{prefix}`account_id` = %s")
        params.append(args.account_id)
    if args.trader_id:
        filters.append(f"{prefix}`trader_id` = %s")
        params.append(args.trader_id)
    return (" AND " + " AND ".join(filters)) if filters else "", params


def fetch_mysql_inputs(connection, args: argparse.Namespace, trade_date: str) -> tuple[list[dict[str, Any]], ...]:
    scope, scope_params = _filters(args)
    columns = "`account_id`, `trader_id`, `instrument_id`, `stock_code`, `volume`, `avg_price`, `trade_date`, `write_time`"
    with connection.cursor() as cursor:
        cursor.execute(
            f"SELECT {columns} FROM `live_position_snapshot` WHERE `trade_date` = %s "
            "AND `snapshot_type` = 'before_trading'" + scope,
            [trade_date, *scope_params],
        )
        before = list(cursor.fetchall())
        # Do not use the most recent snapshot before ``trade_date``: a gap in
        # snapshot recording must not turn an old position into today's opening
        # position.  The requested convention is precisely the *previous trading
        # day*, which is maintained by scripts.sync_trade_calendar.
        cursor.execute(
            f"SELECT MAX(`pretrade_date`) AS `pretrade_date` FROM `{TRADE_CALENDAR_TABLE}` "
            "WHERE `cal_date` = %s AND `is_open` = 1",
            (trade_date,),
        )
        calendar_row = cursor.fetchone()
        previous_trade_date = (calendar_row or {}).get("pretrade_date")
        if previous_trade_date is None:
            raise ValueError(
                f"no previous trading day found for {trade_date} in `{TRADE_CALENDAR_TABLE}`; "
                "run scripts.sync_trade_calendar first",
            )
        cursor.execute(
            f"SELECT {columns} FROM `live_position_snapshot` WHERE `snapshot_type` = 'after_trading' "
            "AND `trade_date` = %s" + scope,
            [previous_trade_date, *scope_params],
        )
        fallback = list(cursor.fetchall())
        cursor.execute(
            f"SELECT {columns} FROM `live_position_snapshot` WHERE `trade_date` = %s "
            "AND `snapshot_type` = 'after_trading'" + scope,
            [trade_date, *scope_params],
        )
        after = list(cursor.fetchall())
        cursor.execute(
            "SELECT `account_id`, `trader_id`, `instrument_id`, `stock_code`, `side`, `price`, `quantity`, `amount`, `trade_time` "
            "FROM `live_trade` WHERE `trade_date` = %s" + scope,
            [trade_date, *scope_params],
        )
        trades = list(cursor.fetchall())
        # Prefer one complete after-trading row per instrument. Auction exits may
        # only exist in the same day's whole-market snapshot.
        cursor.execute(
            "SELECT `instrument_id`, `stock_code`, `last_price`, `open`, `last_close` "
            "FROM `live_stock_tick_snapshot` "
            "WHERE `trade_date` = %s AND `snapshot_type` = 'after_trading' "
            "UNION ALL "
            "SELECT w.`instrument_id`, w.`stock_code`, w.`last_price`, w.`open`, w.`last_close` "
            "FROM `live_stock_tick_snapshot` w "
            "WHERE w.`trade_date` = %s AND w.`snapshot_type` = 'whole_market' "
            "AND NOT EXISTS (SELECT 1 FROM `live_stock_tick_snapshot` a "
            "WHERE a.`trade_date` = w.`trade_date` AND a.`instrument_id` = w.`instrument_id` "
            "AND a.`snapshot_type` = 'after_trading')",
            (trade_date, trade_date),
        )
        ticks = list(cursor.fetchall())
        asset_columns = "`account_id`, `trader_id`, `trade_date`, `market_value`, `cash`, `frozen_cash`"
        cursor.execute(
            f"SELECT {asset_columns} FROM `live_asset_snapshot` WHERE `trade_date` = %s "
            "AND `snapshot_type` = 'after_trading'" + scope,
            [trade_date, *scope_params],
        )
        current_assets = list(cursor.fetchall())
        cursor.execute(
            f"SELECT {asset_columns} FROM `live_asset_snapshot` WHERE `trade_date` = %s "
            "AND `snapshot_type` = 'after_trading'" + scope,
            [previous_trade_date, *scope_params],
        )
        previous_assets = list(cursor.fetchall())
        # The asset snapshot supplies a timestamp even when the account has no
        # positions left after the opening auction. Missing position rows in a
        # recorded snapshot represent zero volume, not yesterday's holdings.
        cursor.execute(
            "SELECT `account_id`, `trader_id`, `trade_date`, `write_time` FROM `live_asset_snapshot` "
            "WHERE `trade_date` = %s AND `snapshot_type` = 'before_trading'" + scope,
            [trade_date, *scope_params],
        )
        before_assets = {
            (str(row["account_id"]), str(row["trader_id"])): row for row in cursor.fetchall()
        }
    seen = {_row_key(row) for row in before}
    for rows, use_previous in ((fallback, True), (after, False), (trades, False)):
        for row in rows:
            key = _row_key(row)
            if key in seen:
                continue
            asset = before_assets.get(key[:2])
            if asset is not None:
                before.append({
                    **asset, "instrument_id": row["instrument_id"], "stock_code": row["stock_code"],
                    "volume": 0, "avg_price": None,
                })
            elif use_previous:
                before.append(row)
            else:
                continue
            seen.add(key)
    return trades, before, after, ticks, current_assets, previous_assets


def create_table(connection, table: str) -> None:
    sql = f"""CREATE TABLE IF NOT EXISTS `{table}` (
  `trade_date` DATE NOT NULL, `account_id` VARCHAR(64) NOT NULL, `trader_id` VARCHAR(64) NOT NULL,
  `instrument_id` VARCHAR(32) NOT NULL, `stock_code` VARCHAR(16) NOT NULL,
  `type` VARCHAR(16) NOT NULL, `quantity` BIGINT NOT NULL,
  `cost_price` DECIMAL(20,4) NULL, `trade_price` DECIMAL(20,4) NULL,
  `pre_close` DECIMAL(20,4) NULL, `close_price` DECIMAL(20,4) NULL, `open_price` DECIMAL(20,4) NULL,
  `fee` DECIMAL(20,4) NOT NULL, `tax` DECIMAL(20,4) NOT NULL,
  `return_amount` DECIMAL(20,4) NOT NULL, `reference_amount` DECIMAL(20,4) NOT NULL,
  `return_rate` DECIMAL(20,8) NULL, `created_at` DATETIME NOT NULL, `updated_at` DATETIME NOT NULL,
  PRIMARY KEY (`trade_date`, `account_id`, `trader_id`, `instrument_id`, `type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"""
    with connection.cursor() as cursor:
        cursor.execute(sql)
    connection.commit()


def upsert_records(connection, table: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    columns = ("trade_date", "account_id", "trader_id", "instrument_id", "stock_code", "type", "quantity",
               "cost_price", "trade_price", "pre_close", "close_price", "open_price", "fee", "tax", "return_amount",
               "reference_amount", "return_rate")
    names = ", ".join(f"`{column}`" for column in columns)
    values = ", ".join(["%s"] * len(columns))
    updates = ", ".join(f"`{column}` = VALUES(`{column}`)" for column in columns if column not in {"trade_date", "account_id", "trader_id", "instrument_id", "type"})
    sql = f"INSERT INTO `{table}` ({names}, `created_at`, `updated_at`) VALUES ({values}, %s, %s) ON DUPLICATE KEY UPDATE {updates}, `updated_at` = VALUES(`updated_at`)"
    now = datetime.now()
    params = [
        tuple(row["calculation_type"] if column == "type" else row[column] for column in columns) + (now, now)
        for row in rows
    ]
    with connection.cursor() as cursor:
        cursor.executemany(sql, params)
    connection.commit()


def _preparse_env_file(argv: list[str] | None) -> str | None:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--env-file", default=_env("QAPP_ENV_FILE"))
    known, _ = parser.parse_known_args(argv)
    return known.env_file


def main(argv: list[str] | None = None) -> int:
    load_env(_preparse_env_file(argv), script_dir=Path(__file__).resolve().parent)
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, str(args.log_level).upper(), logging.INFO), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    trade_date = args.trade_date or datetime.now(SHANGHAI_TZ).date().isoformat()
    try:
        date.fromisoformat(trade_date)
    except ValueError as exc:
        raise SystemExit(f"--trade-date must be YYYY-MM-DD: {trade_date!r}") from exc
    connection = _connect_mysql(args)
    try:
        trades, before, after, ticks, current_assets, previous_assets = fetch_mysql_inputs(connection, args, trade_date)
        if not args.dry_run and not args.no_create_table:
            create_table(connection, args.mysql_result_table)
        records_by_account, failures = calculate_records_by_account(
            trade_date,
            trades,
            before,
            after,
            ticks,
            current_assets=current_assets,
            previous_assets=previous_assets,
            account_return_method=args.account_return_method,
        )
        for (account_id, trader_id), exc in failures.items():
            LOGGER.error(
                "daily-return calculation failed for account_id=%s trader_id=%s: %s",
                account_id,
                trader_id,
                exc,
                exc_info=(type(exc), exc, exc.__traceback__),
            )

        successful_accounts = 0
        successful_rows = 0
        for (account_id, trader_id), rows in records_by_account.items():
            LOGGER.info(
                "calculated %d daily-return rows for account_id=%s trader_id=%s",
                len(rows),
                account_id,
                trader_id,
            )
            if args.dry_run:
                for row in rows:
                    LOGGER.info("%s", json.dumps(row, ensure_ascii=False, default=str, sort_keys=True))
            else:
                try:
                    upsert_records(connection, args.mysql_result_table, rows)
                except Exception as exc:
                    connection.rollback()
                    failures[(account_id, trader_id)] = exc
                    LOGGER.error(
                        "daily-return write failed for account_id=%s trader_id=%s: %s",
                        account_id,
                        trader_id,
                        exc,
                        exc_info=True,
                    )
                    continue
                LOGGER.info(
                    "upserted %d rows for account_id=%s trader_id=%s into %s",
                    len(rows),
                    account_id,
                    trader_id,
                    args.mysql_result_table,
                )
            successful_accounts += 1
            successful_rows += len(rows)

        if args.dry_run:
            LOGGER.info("--dry-run: skipped MySQL result writes")
        LOGGER.info(
            "daily-return run completed: %d successful accounts, %d rows, %d failed accounts "
            "from %d trades, %d before positions, %d after positions",
            successful_accounts,
            successful_rows,
            len(failures),
            len(trades),
            len(before),
            len(after),
        )
        return 1 if failures else 0
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
