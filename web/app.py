"""FastAPI backend for the live-trading dashboard.

Read-only JSON API over the live_* MySQL tables and ClickHouse daily bars, plus a
static ECharts frontend mounted at ``/``. Bind to 127.0.0.1 (see web/run.sh).
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from web import change_records, compare_presets
from web import opening_auction_report
from web import order_execution_report
from web import trade_loss_report
from web.scheduler_report import build_scheduler_report
from web.realtime_minute_report import build_realtime_position_ranks_sql, query_realtime_minutes
from web.config import AppConfig, load_config
from web.db import actual_local_fill_filter
from web.db import DataAccess, MySqlSource, NodeApiClient, jsonable, jsonable_rows, quote_literal
from web.returns_report import (
    RETURN_COLUMNS,
    build_return_summary,
    derive_instrument_suffix,
    query_returns,
)
from web.signal_quality_report import (
    ALLOWED_HOLDING_DAYS,
    SIGNAL_QUALITY_COLUMNS,
    query_signal_quality,
)
from web.signal_series_report import (
    build_signal_series_sql,
    build_snapshot_signals_sql,
    resolve_trade_signal_relations,
)
from web import dqc_report


class ComparePreset(BaseModel):
    name: str
    series: list[dict[str, Any]]


class ChangeRecordWrite(BaseModel):
    title: str
    details: str


class ChangeRecordDelete(BaseModel):
    pin: str


class SellRequest(BaseModel):
    account: str
    trader: str
    stock_code: str | None = None
    instrument_id: str | None = None
    pin: str | None = None


STATIC_DIR = Path(__file__).resolve().parent / "static"
SNAPSHOT_TYPES = {"before_auction", "before_trading", "continuous_trading", "after_trading", "all"}

# Per-account snapshot tables share these key columns.
_ACCOUNT_KEYS = "account_id = %(account_id)s AND trader_id = %(trader_id)s"


@lru_cache(maxsize=1)
def _config() -> AppConfig:
    return load_config()


@lru_cache(maxsize=1)
def _data() -> DataAccess:
    return DataAccess(_config())


def get_data() -> DataAccess:
    return _data()


app = FastAPI(title="Live Trading Dashboard", docs_url="/api/docs", openapi_url="/api/openapi.json")


def _mysql(data: DataAccess, source: str) -> MySqlSource:
    try:
        return data.mysql(source)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"unknown source: {source!r}") from None


def _node_api(data: DataAccess, account: str, trader: str) -> NodeApiClient:
    client = data.node_api(account, trader)
    if client is None:
        raise HTTPException(
            status_code=404,
            detail=f"account {account}/{trader} has no node_api configured",
        )
    return client


def _prediction_table(
    data: DataAccess,
    account: str,
    trader: str,
    table_override: str | None,
    database_override: str | None,
) -> tuple[str, str, NodeApiClient | None]:
    if table_override:
        if not database_override:
            raise HTTPException(
                status_code=400,
                detail="predictions_database is required when predictions_table is overridden",
            )
        return table_override, database_override, None

    client = _node_api(data, account, trader)
    try:
        info = client.get("/strategy/info")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    table = info.get("predictions_table")
    database = info.get("predictions_database")
    if not table:
        raise HTTPException(status_code=502, detail="live node did not report a predictions_table")
    if not database:
        raise HTTPException(status_code=502, detail="live node did not report a predictions_database")
    return table, database, client


def _fetch_realtime_ticks(client: NodeApiClient) -> dict[str, Any] | None:
    """Best-effort node whole-market snapshot for the signal-quality rule-2 fallback.

    Returns ``{"date": "YYYY-MM-DD", "rows": [(code, open, last_price), …]}`` with
    positive last prices and zero for missing opens, or ``None`` if there are no usable
    quotes. The ``t1_intraday``
    label's dividend/split adjustment is sourced from ClickHouse (``dwd_stock_adj_factor``,
    which carries today's factor intraday), so no ex-event data is needed from the node.
    """
    try:
        payload = client.get("/realtime/whole_market_ticks")
    except Exception:  # noqa: BLE001 — node fetch is non-fatal; report still renders
        return None
    trade_date = payload.get("trade_date")
    ticks = payload.get("ticks") or []
    if not trade_date or not ticks:
        return None
    rows: list[tuple[str, float, float]] = []
    for tick in ticks:
        code = tick.get("stock_code")
        open_price = tick.get("open")
        last_price = tick.get("last_price")
        if not code or not isinstance(last_price, (int, float)) or not math.isfinite(last_price) or last_price <= 0:
            continue
        if not isinstance(open_price, (int, float)) or not math.isfinite(open_price) or open_price <= 0:
            open_price = 0.0
        rows.append((str(code), float(open_price), float(last_price)))
    if not rows:
        return None
    return {"date": str(trade_date), "rows": rows}


def _check_snapshot_type(snapshot_type: str | None) -> None:
    if snapshot_type is not None and snapshot_type not in SNAPSHOT_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"snapshot_type must be one of {sorted(SNAPSHOT_TYPES)}",
        )


def _position_classifications(
    data: DataAccess,
    rows: list[dict[str, Any]],
    as_of: str,
) -> dict[str, dict[str, Any]]:
    """Best-effort bulk classifications; holdings remain usable if CH is down."""
    codes = [str(row["stock_code"]) for row in rows if row.get("stock_code")]
    try:
        return data.clickhouse.stock_classifications(codes, as_of)
    except RuntimeError:
        return {}


# ---- reference / discovery -------------------------------------------------


@app.get("/api/sources")
def list_sources(data: DataAccess = Depends(get_data)) -> dict[str, list[str]]:
    return {"sources": data.source_names}


@app.get("/api/config")
def ui_config() -> dict[str, bool]:
    """Server-side switches the UI reads to decide what it may offer. Add new knobs here."""
    cfg = _config()
    # pin_required is a boolean flag only — the PIN itself is validated server-side and
    # never sent to the browser.
    return {"sell_enabled": cfg.sell_enabled, "pin_required": cfg.control_pin is not None}


@app.get("/api/accounts")
def list_accounts(
    source: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    mysql = _mysql(data, source)
    rows = mysql.query(
        """
        SELECT DISTINCT account_id, trader_id
        FROM live_asset_snapshot
        ORDER BY account_id, trader_id
        """,
    )
    cfg = _config()
    today = date.today().isoformat()
    month_ago = (date.today() - timedelta(days=30)).isoformat()
    accounts = []
    for row in rows:
        account_id = str(row["account_id"])
        trader_id = str(row["trader_id"])
        if cfg.is_blocked(account_id, trader_id):
            continue
        report_start = cfg.report_start_for(account_id, trader_id) or month_ago
        accounts.append(
            {
                "account_id": account_id,
                "trader_id": trader_id,
                "instrument_suffix": derive_instrument_suffix(mysql, account_id, trader_id),
                "report_start": report_start,
                "report_end": today,
                # Whether this account has a live-node control API configured — the
                # frontend uses it to enable/disable the realtime/control tabs.
                "has_node_api": cfg.node_api_for(account_id, trader_id) is not None,
            },
        )
    return {"accounts": accounts}


@app.get("/api/dates")
def list_dates(
    source: str,
    account: str,
    trader: str,
    table: str = Query("live_asset_snapshot"),
    data: DataAccess = Depends(get_data),
) -> dict[str, list[str]]:
    allowed = {
        "live_asset_snapshot",
        "live_position_snapshot",
        "live_target_portfolio",
        "live_target_plan",
        "live_order",
        "live_trade",
    }
    if table not in allowed:
        raise HTTPException(status_code=400, detail=f"table must be one of {sorted(allowed)}")
    mysql = _mysql(data, source)
    status_filter = "AND status = 'committed'" if table == "live_target_plan" else ""
    rows = mysql.query(
        f"""
        SELECT DISTINCT trade_date
        FROM {table}
        WHERE {_ACCOUNT_KEYS} {status_filter}
        ORDER BY trade_date DESC
        """,
        {"account_id": account, "trader_id": trader},
    )
    return {"dates": [row["trade_date"] for row in jsonable_rows(rows)]}


# ---- per-date snapshot tables ---------------------------------------------


@app.get("/api/positions")
def get_positions(
    source: str,
    account: str,
    trader: str,
    date: str,
    snapshot_type: str | None = Query("after_trading"),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _check_snapshot_type(snapshot_type)
    mysql = _mysql(data, source)
    where = [_ACCOUNT_KEYS, "trade_date = %(date)s"]
    params: dict[str, Any] = {"account_id": account, "trader_id": trader, "date": date}
    if snapshot_type and snapshot_type != "all":
        where.append("snapshot_type = %(snapshot_type)s")
        params["snapshot_type"] = snapshot_type
    rows = mysql.query(
        f"""
        SELECT trade_date, snapshot_type, stock_code, volume, can_use_volume,
               avg_price, open_price, close_price, market_value,
               nt_net_qty, nt_avg_px_open, nt_market_value, nt_last_price, nt_unrealized_pnl,
               source, write_time
        FROM live_position_snapshot
        WHERE {" AND ".join(where)}
        ORDER BY market_value DESC
        """,
        params,
    )
    position_rows = data.attach_names(jsonable_rows(rows))
    return {
        "rows": position_rows,
        "classifications": _position_classifications(data, position_rows, date),
        "classification_date": date,
    }


@app.get("/api/target")
def get_target(
    source: str,
    account: str,
    trader: str,
    date: str,
    snapshot_type: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _check_snapshot_type(snapshot_type)
    mysql = _mysql(data, source)
    where = [_ACCOUNT_KEYS, "trade_date = %(date)s"]
    params: dict[str, Any] = {"account_id": account, "trader_id": trader, "date": date}
    if snapshot_type and snapshot_type != "all":
        where.append("snapshot_type = %(snapshot_type)s")
        params["snapshot_type"] = snapshot_type
    rows = mysql.query(
        f"""
        SELECT trade_date, snapshot_type, signal_date, stock_code,
               target_weight, target_qty, current_qty, open_price, price_source,
               score, expected_return, is_locked, reason, total_asset, investable_asset,
               target_version, write_time
        FROM live_target_portfolio
        WHERE {" AND ".join(where)}
        ORDER BY target_weight DESC
        """,
        params,
    )
    return {"rows": data.attach_names(jsonable_rows(rows))}


@app.get("/api/orders")
def get_orders(
    source: str,
    account: str,
    trader: str,
    date: str | None = Query(None),
    stock_code: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    mysql = _mysql(data, source)
    where = [_ACCOUNT_KEYS]
    params: dict[str, Any] = {"account_id": account, "trader_id": trader}
    if date:
        where.append("trade_date = %(date)s")
        params["date"] = date
    if stock_code:
        where.append("stock_code = %(stock_code)s")
        params["stock_code"] = stock_code
    rows = mysql.query(
        f"""
        SELECT trade_date, client_order_id, venue_order_id, stock_code,
               side, source, order_type, limit_price, quantity, filled_qty, avg_fill_price,
               status, target_qty, open_price, reason, order_time, write_time
        FROM live_order
        WHERE {" AND ".join(where)}
        ORDER BY order_time, write_time
        """,
        params,
    )
    return {"rows": data.attach_names(jsonable_rows(rows))}


@app.get("/api/trades")
def get_trades(
    source: str,
    account: str,
    trader: str,
    date: str | None = Query(None),
    stock_code: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    mysql = _mysql(data, source)
    where = [_ACCOUNT_KEYS]
    params: dict[str, Any] = {"account_id": account, "trader_id": trader}
    if date:
        where.append("trade_date = %(date)s")
        params["date"] = date
    if stock_code:
        where.append("stock_code = %(stock_code)s")
        params["stock_code"] = stock_code
    rows = mysql.query(
        f"""
        SELECT trade_date, trade_id, client_order_id, venue_order_id,
               stock_code, side, source, price, quantity, amount, commission,
               trade_time, write_time
        FROM live_trade
        WHERE {" AND ".join(where)}
        ORDER BY trade_time, write_time
        """,
        params,
    )
    return {"rows": data.attach_names(jsonable_rows(rows))}


@app.get("/api/opening-auction-orders")
def get_opening_auction_orders(
    source: str,
    account: str,
    trader: str,
    start: date | None = None,
    end: date | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    try:
        rows = opening_auction_report.query_opening_auction_orders(
            _mysql(data, source), data.clickhouse,
            account=account, trader=trader, start=start, end=end,
        )
        return {"rows": data.attach_names(rows)}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/api/order-execution")
def get_order_execution(
    source: str,
    account: str,
    trader: str,
    stock_code: str,
    trade_date: str,
    start: str | None = Query(None),
    end: str | None = Query(None),
    tick_limit: int = Query(order_execution_report.DEFAULT_TICK_LIMIT),
    data: DataAccess = Depends(get_data),
    client_order_id: str | None = None,
    venue_order_id: str | None = None,
) -> dict[str, Any]:
    """Broker/local order lifecycle over RiceQuant minute and tick prices."""
    try:
        payload = order_execution_report.query_order_execution(
            _mysql(data, source),
            data.clickhouse,
            account=account,
            trader=trader,
            stock_code=stock_code,
            trading_date=trade_date,
            start=start,
            end=end,
            tick_limit=tick_limit,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    payload["stock_name"] = data.resolve_names([stock_code]).get(stock_code, "")
    return payload


# ---- time series -----------------------------------------------------------


@app.get("/api/asset")
def get_asset_series(
    source: str,
    account: str,
    trader: str,
    start: str,
    end: str,
    snapshot_type: str = Query("after_trading"),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _check_snapshot_type(snapshot_type)
    mysql = _mysql(data, source)
    rows = mysql.query(
        f"""
        SELECT trade_date, snapshot_type,
               total_asset, market_value, cash, available_cash, frozen_cash,
               nt_equity, nt_market_value, nt_balance_total, nt_balance_free,
               nt_balance_locked, nt_unrealized_pnl, nt_realized_pnl
        FROM live_asset_snapshot
        WHERE {_ACCOUNT_KEYS}
          AND (%(snapshot_type)s = 'all' OR snapshot_type = %(snapshot_type)s)
          AND trade_date BETWEEN %(start)s AND %(end)s
        ORDER BY trade_date
        """,
        {
            "account_id": account,
            "trader_id": trader,
            "snapshot_type": snapshot_type,
            "start": start,
            "end": end,
        },
    )
    return {"rows": jsonable_rows(rows)}


@app.get("/api/returns")
def get_returns(
    source: str,
    account: str,
    trader: str,
    start: str,
    end: str,
    instrument_suffix: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    mysql = _mysql(data, source)
    try:
        rows = query_returns(
            mysql,
            data.clickhouse,
            source=source,
            account_id=account,
            trader_id=trader,
            start_date=start,
            end_date=end,
            instrument_suffix=instrument_suffix,
        )
    except Exception as exc:  # noqa: BLE001 — surface DB errors as 500 with a message
        raise HTTPException(status_code=500, detail=f"returns query failed: {exc}") from exc
    summary = build_return_summary(rows)
    return {
        "columns": RETURN_COLUMNS,
        "rows": jsonable_rows(rows),
        "summary": jsonable_rows([summary])[0] if summary is not None else None,
    }


@app.get("/api/signal_quality")
def get_signal_quality(
    account: str,
    trader: str,
    start: str,
    end: str,
    holding_days: int = Query(3),
    predictions_table: str | None = Query(None),
    predictions_database: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Per-day signal-quality metrics for an account's predictions table (ClickHouse).

    The predictions database and table are per-account: unless overridden, they are read
    from the account's live node (``/strategy/info`` → ``predictions_database`` /
    ``predictions_table``), the same source the 策略信息/策略 view uses.
    """
    if holding_days not in ALLOWED_HOLDING_DAYS:
        raise HTTPException(
            status_code=400,
            detail=f"holding_days must be one of {list(ALLOWED_HOLDING_DAYS)}",
        )
    table, database, node_client = _prediction_table(
        data,
        account,
        trader,
        predictions_table,
        predictions_database,
    )
    realtime_ticks: dict[str, Any] | None = None
    if node_client is not None:
        # Rule-2 fallback: best-effort fetch of the node's whole-market snapshot so
        # yesterday's/today's signal date (no offline T+1 row yet) gets an approximate
        # intraday label. Node errors are non-fatal — the report still renders normal
        # + T+1 rows. Skipped on the predictions_table override path (no node).
        realtime_ticks = _fetch_realtime_ticks(node_client)
    try:
        rows = query_signal_quality(
            data.clickhouse,
            database=database,
            table=table,
            start_date=start,
            end_date=end,
            holding_days=holding_days,
            realtime_ticks=realtime_ticks,
        )
    except Exception as exc:  # noqa: BLE001 — surface DB errors as 500 with a message
        raise HTTPException(status_code=500, detail=f"signal_quality query failed: {exc}") from exc
    return {
        "columns": SIGNAL_QUALITY_COLUMNS,
        "rows": rows,
        "predictions_database": database,
        "predictions_table": table,
        "holding_days": holding_days,
    }


# ---- ClickHouse k-line -----------------------------------------------------


@app.get("/api/stock_info")
def get_stock_info(
    stock_code: str = Query(..., pattern=r"^[0-9]{6}\.(SH|SZ|BJ)$"),
    as_of: date | None = Query(None, alias="date"),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Daily metrics for the stock-name hover panel; historical views stay as-of."""
    day = (as_of or date.today()).isoformat()
    sql = data.clickhouse.stock_info_query(stock_code, day)
    try:
        rows = data.clickhouse.query(sql)
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail="Stock information is unavailable") from exc
    if not rows:
        raise HTTPException(status_code=404, detail="Unknown stock")
    return {"stock_code": stock_code, "as_of": day, **jsonable_rows(rows)[0]}


def _todays_tick_bar(mysql: MySqlSource, stock_code: str, day: str) -> dict[str, Any] | None:
    """Build a daily bar for ``day`` from live_stock_tick_snapshot (MySQL).

    ClickHouse bars lag by a day; when the requested window reaches today and CH
    has no bar yet, the after-trading tick snapshot carries a full OHLC + volume
    for the current session. Returns a bar dict shaped like the CH bar_query rows.
    """
    rows = mysql.query(
        """
        SELECT `open`, high, low, last_price, volume
        FROM live_stock_tick_snapshot
        WHERE stock_code = %(stock_code)s AND trade_date = %(day)s
        ORDER BY FIELD(snapshot_type, 'after_trading', 'continuous_trading', 'before_trading'),
                 write_time DESC
        LIMIT 1
        """,
        {"stock_code": stock_code, "day": day},
    )
    if not rows:
        return None
    r = jsonable_rows(rows)[0]
    if r.get("open") is None or r.get("last_price") is None:
        return None
    return {
        "ts": day,
        "open": r["open"],
        "high": r["high"],
        "low": r["low"],
        "close": r["last_price"],
        "volume": r.get("volume"),
    }


def _supplement_today(
    bars: list[dict[str, Any]], mysql: MySqlSource, stock_code: str, end: str,
) -> list[dict[str, Any]]:
    """Append today's tick-snapshot bar when the CH series stops short of today."""
    today = date.today().isoformat()
    if end < today:
        return bars  # window doesn't reach today; nothing to supplement
    last_ts = str(bars[-1]["ts"])[:10] if bars else ""
    if last_ts >= today:
        return bars  # CH already has today's bar
    extra = _todays_tick_bar(mysql, stock_code, today)
    if extra is not None:
        bars = [*bars, extra]
    return bars


@app.get("/api/kline")
def get_kline(
    stock_code: str,
    start: str,
    end: str,
    source: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    sql = data.clickhouse.bar_query(stock_code, start, end)
    try:
        rows = data.clickhouse.query(sql)
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if source:
        rows = _supplement_today(rows, _mysql(data, source), stock_code, end)
    return {"rows": rows, "stock_name": data.resolve_names([stock_code]).get(stock_code, "")}


@app.get("/api/kline_with_trades")
def get_kline_with_trades(
    source: str,
    account: str,
    trader: str,
    stock_code: str,
    start: str,
    end: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    mysql = _mysql(data, source)
    sql = data.clickhouse.bar_query(stock_code, start, end)
    try:
        bars = data.clickhouse.query(sql)
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    bars = _supplement_today(bars, mysql, stock_code, end)

    trades = mysql.query(
        f"""
        SELECT trade_date, side, price, quantity, amount, trade_time
        FROM live_trade
        WHERE {_ACCOUNT_KEYS}
          AND stock_code = %(stock_code)s
          AND trade_date BETWEEN %(start)s AND %(end)s
        ORDER BY trade_time
        """,
        {
            "account_id": account,
            "trader_id": trader,
            "stock_code": stock_code,
            "start": start,
            "end": end,
        },
    )
    return {
        "bars": bars,
        "trades": jsonable_rows(trades),
        "stock_name": data.resolve_names([stock_code]).get(stock_code, ""),
    }


@app.get("/api/signal_series")
def get_signal_series(
    account: str,
    trader: str,
    stock_code: str,
    start: str,
    end: str,
    source: str | None = Query(None),
    predictions_table: str | None = Query(None),
    predictions_database: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """A stock's daily signal rank/score series (ClickHouse) + its buy/sell fills (MySQL).

    The predictions database and table are per-account: unless overridden, they are read
    from the account's live node (``/strategy/info`` → ``predictions_database`` /
    ``predictions_table``), the same source the 策略信息/信号质量 views use. ``rank`` is
    the per-day cross-section rank by score.
    Series rows are indexed by the next open trading date after each prediction
    (the date the signal takes effect) and retain ``signal_date`` separately. Buy/sell
    fills come from ``live_trade`` for the same account/stock/window (as 个股K线 does),
    so they overlay the effective-date line as markers. Each trade also carries its
    driving ``signal_date``/``effect_date`` when known: explicit order lineage is
    preferred, then an unambiguous persisted target mapping, then a clearly-labeled
    historical inference.
    """
    table, database, _ = _prediction_table(
        data,
        account,
        trader,
        predictions_table,
        predictions_database,
    )
    try:
        series = data.clickhouse.query(
            build_signal_series_sql(database, table, stock_code, start, end),
        )
    except Exception as exc:  # noqa: BLE001 — surface DB errors as 500 with a message
        raise HTTPException(status_code=500, detail=f"signal_series query failed: {exc}") from exc

    trades: list[dict[str, Any]] = []
    target_rows: list[dict[str, Any]] = []
    if source:
        mysql = _mysql(data, source)
        trades = mysql.query(
            f"""
            SELECT t.trade_date, t.stock_code, t.side, t.price, t.quantity,
                   t.amount, t.trade_time, o.signal_date AS order_signal_date,
                   o.target_version
            FROM live_trade t
            LEFT JOIN live_order o
              ON o.account_id = t.account_id
             AND o.trader_id = t.trader_id
             AND o.client_order_id = t.client_order_id
            WHERE t.account_id = %(account_id)s
              AND t.trader_id = %(trader_id)s
              AND t.stock_code = %(stock_code)s
              AND t.trade_date BETWEEN %(start)s AND %(end)s
            ORDER BY t.trade_time
            """,
            {
                "account_id": account,
                "trader_id": trader,
                "stock_code": stock_code,
                "start": start,
                "end": end,
            },
        )
        target_rows = mysql.query(
            f"""
            SELECT trade_date, stock_code, signal_date, target_version
            FROM live_target_portfolio
            WHERE {_ACCOUNT_KEYS}
              AND stock_code = %(stock_code)s
              AND trade_date BETWEEN %(start)s AND %(end)s
            """,
            {
                "account_id": account,
                "trader_id": trader,
                "stock_code": stock_code,
                "start": start,
                "end": end,
            },
        )
    trades = resolve_trade_signal_relations(
        jsonable_rows(trades),
        jsonable_rows(series),
        jsonable_rows(target_rows),
    )
    return {
        "series": jsonable_rows(series),
        "trades": jsonable_rows(trades),
        "stock_name": data.resolve_names([stock_code]).get(stock_code, ""),
        "predictions_database": database,
        "predictions_table": table,
    }


@app.get("/api/snapshot_signals")
def get_snapshot_signals(
    account: str,
    trader: str,
    date: str,
    predictions_table: str | None = Query(None),
    predictions_database: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Historical ranked signal cross-section for one date (ClickHouse warehouse).

    Backs 按日快照 → 信号. Unlike ``/api/strategy/signals`` (the live node's in-memory
    top-N), this reads the per-account predictions table by ``pred_date``, so it works for
    any past date. The database and table name come from the account's live node
    (``/strategy/info`` → ``predictions_database`` / ``predictions_table``) unless
    overridden.
    """
    table, database, _ = _prediction_table(
        data,
        account,
        trader,
        predictions_table,
        predictions_database,
    )
    try:
        rows = data.clickhouse.query(build_snapshot_signals_sql(database, table, date))
    except Exception as exc:  # noqa: BLE001 — surface DB errors as 500 with a message
        raise HTTPException(status_code=500, detail=f"snapshot_signals query failed: {exc}") from exc
    return {
        "signals": data.attach_names(jsonable_rows(rows)),
        "predictions_database": database,
        "predictions_table": table,
        "date": date,
    }


# ---- comparison presets ----------------------------------------------------


@app.get("/api/compare_presets")
def get_compare_presets() -> dict[str, Any]:
    return {"presets": compare_presets.list_presets()}


@app.post("/api/compare_presets")
def save_compare_preset(body: ComparePreset) -> dict[str, Any]:
    try:
        compare_presets.save_preset(body.name, body.series)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True}


@app.delete("/api/compare_presets")
def delete_compare_preset(name: str) -> dict[str, Any]:
    existed = compare_presets.delete_preset(name)
    if not existed:
        raise HTTPException(status_code=404, detail=f"no such preset: {name!r}")
    return {"ok": True}


# ---- manually recorded significant changes -------------------------------


@app.get("/api/change_records")
def get_change_records() -> dict[str, Any]:
    return {"records": change_records.list_records()}


@app.post("/api/change_records")
def add_change_record(body: ChangeRecordWrite) -> dict[str, Any]:
    try:
        record = change_records.add_record(body.title, body.details)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"record": record}


@app.put("/api/change_records/{record_id}")
def update_change_record(record_id: str, body: ChangeRecordWrite) -> dict[str, Any]:
    try:
        record = change_records.update_record(record_id, body.title, body.details)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if record is None:
        raise HTTPException(status_code=404, detail=f"no such change record: {record_id!r}")
    return {"record": record}


@app.delete("/api/change_records/{record_id}")
def delete_change_record(record_id: str, body: ChangeRecordDelete) -> dict[str, Any]:
    _require_change_record_delete_pin(body.pin)
    if not change_records.delete_record(record_id):
        raise HTTPException(status_code=404, detail=f"no such change record: {record_id!r}")
    return {"ok": True}


# ---- data quality (DQC) ----------------------------------------------------
# Read-only views over the tushare-integration DQC tables in the SHARED ClickHouse
# (dq_dqc_* systematic checks + dq_validation_* publish gates). These are GLOBAL data
# quality — NOT account-scoped — so no source/account/trader params. Every query dedups
# to the latest run per grouping (see web/dqc_report.py). Enum params are validated here
# against allow-lists before reaching SQL; date/name values are quoted in the report module.


def _validate_enum(name: str, value: str | None, allowed: set[str]) -> str | None:
    if value and value not in allowed:
        raise HTTPException(status_code=400, detail=f"invalid {name}: {value!r}")
    return value or None


def _dqc_query(data: DataAccess, sql: str, label: str) -> list[dict[str, Any]]:
    try:
        return data.clickhouse.query(sql)
    except Exception as exc:  # noqa: BLE001 — surface DB errors as 500 with a message
        raise HTTPException(status_code=500, detail=f"{label} query failed: {exc}") from exc


@app.get("/api/dqc/health")
def get_dqc_health(
    start: str,
    end: str,
    layer: str | None = Query(None),
    suite: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    sql = dqc_report.build_dqc_health_timeline_sql(start, end, layer, suite)
    rows = _dqc_query(data, sql, "dqc health")
    return {"columns": dqc_report.DQC_HEALTH_COLUMNS, "rows": jsonable_rows(rows)}


@app.get("/api/dqc/runs")
def get_dqc_runs(
    start: str,
    end: str,
    layer: str | None = Query(None),
    suite: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    sql = dqc_report.build_dqc_runs_sql(start, end, layer, suite)
    rows = _dqc_query(data, sql, "dqc runs")
    return {"columns": dqc_report.DQC_RUN_COLUMNS, "rows": jsonable_rows(rows)}


@app.get("/api/dqc/run_tables")
def get_dqc_run_tables(data: DataAccess = Depends(get_data)) -> dict[str, Any]:
    """DISTINCT table_name values in dq_dqc_run — populates the 最新运行检查 table dropdown."""
    rows = _dqc_query(data, dqc_report.build_dqc_run_tables_sql(), "dqc run tables")
    return {"tables": [r["table_name"] for r in rows if r.get("table_name")]}


@app.get("/api/dqc/checks")
def get_dqc_checks(
    as_of_date: str | None = Query(None),
    table: str | None = Query(None),
    layer: str | None = Query(None),
    suite: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    # Validate the chosen suite table against the live run-table list (guards the SQL literal
    # and rejects a bogus value with 400 rather than silently returning nothing).
    table_rows = _dqc_query(data, dqc_report.build_dqc_run_tables_sql(), "dqc run tables")
    valid_tables = {r["table_name"] for r in table_rows if r.get("table_name")}
    table_name = table or dqc_report.FACTOR_WIDE_TABLE
    if valid_tables and table_name not in valid_tables:
        raise HTTPException(status_code=400, detail=f"unknown table: {table_name}")
    resolved = as_of_date
    if not resolved:
        max_rows = _dqc_query(
            data,
            dqc_report.build_dqc_max_date_sql(table_name, layer, suite),
            "dqc max date",
        )
        resolved = (max_rows[0].get("as_of_date") if max_rows else None) or ""
    rows: list[dict[str, Any]] = []
    if resolved:
        sql = dqc_report.build_dqc_latest_checks_sql(resolved, table_name, layer, suite)
        rows = _dqc_query(data, sql, "dqc checks")
    return {
        "columns": dqc_report.DQC_CHECK_COLUMNS,
        "rows": jsonable_rows(rows),
        "as_of_date": resolved,
        "table": table_name,
    }


@app.get("/api/dqc/metric_options")
def get_dqc_metric_options(
    layer: str | None = Query(None),
    suite: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    sql = dqc_report.build_dqc_metric_options_sql(layer, suite)
    rows = _dqc_query(data, sql, "dqc metric options")
    return {"rows": jsonable_rows(rows)}


@app.get("/api/dqc/metric_trend")
def get_dqc_metric_trend(
    metric_name: str,
    entity_name: str,
    start: str,
    end: str,
    as_of_date: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    sql = dqc_report.build_dqc_metric_trend_sql(metric_name, entity_name, start, end)
    rows = _dqc_query(data, sql, "dqc metric trend")
    baseline: dict[str, Any] | None = None
    if as_of_date:
        b_rows = _dqc_query(
            data,
            dqc_report.build_dqc_drift_baseline_sql(entity_name, as_of_date),
            "dqc drift baseline",
        )
        if b_rows:
            baseline = jsonable_rows(b_rows)[0]
    return {
        "columns": dqc_report.DQC_METRIC_TREND_COLUMNS,
        "rows": jsonable_rows(rows),
        "baseline": baseline,
    }


@app.get("/api/dqc/samples")
def get_dqc_samples(
    rule_id: str,
    as_of_date: str,
    sample_type: str | None = Query(None),
    limit: int = Query(500),
    table: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    sample_type = _validate_enum("sample_type", sample_type, dqc_report.DQC_SAMPLE_TYPES)
    # A concrete table scopes the samples to that table (the 最新运行检查 selection carries
    # through); 'all' / omitted shows every table's samples. Validate a concrete value against
    # the live run-table list, mirroring /api/dqc/checks.
    if table and table != dqc_report.RUN_TABLE_ALL:
        table_rows = _dqc_query(data, dqc_report.build_dqc_run_tables_sql(), "dqc run tables")
        valid_tables = {r["table_name"] for r in table_rows if r.get("table_name")}
        if valid_tables and table not in valid_tables:
            raise HTTPException(status_code=400, detail=f"unknown table: {table}")
    sql = dqc_report.build_dqc_samples_sql(rule_id, as_of_date, sample_type, limit, table)
    rows = _dqc_query(data, sql, "dqc samples")
    return {"rows": [_flatten_sample(r) for r in jsonable_rows(rows)]}


def _flatten_sample(row: dict[str, Any]) -> dict[str, Any]:
    """Parse sample_json and hoist its fields to top-level (raw JSON retained).

    Both known shapes (factor_cross_check / spot_check) carry ``source_code`` + ``trade_date``,
    which the investigate SQL keys on. A parse failure marks the row and keeps the raw string.
    """
    raw = row.get("sample_json")
    parsed: dict[str, Any] = {}
    if isinstance(raw, str) and raw.strip():
        try:
            obj = json.loads(raw)
            if isinstance(obj, dict):
                parsed = obj
            else:
                row["sample_parse_error"] = "sample_json is not an object"
        except (ValueError, TypeError) as exc:
            row["sample_parse_error"] = str(exc)
    out: dict[str, Any] = {}
    # Prefer flattened fields first, keep DB columns (rule_id/entity_name/etc.) after.
    for k, v in parsed.items():
        out[k] = jsonable(v)
    for k, v in row.items():
        if k == "sample_json":
            continue
        out.setdefault(k, v)
    out["sample_json"] = raw
    return out


@app.get("/api/dqc/investigate_sql")
def get_dqc_investigate_sql(
    source_code: str,
    trade_date: str,
    history_start: str | None = Query(None),
    history_end: str | None = Query(None),
) -> dict[str, Any]:
    """Return copy-able ClickHouse SQL (strings, not executed) re-selecting the offending rows.

    A point query for the exact (source_code, trade_date) the sample flagged, and — when a
    history window is given (cross-check/drift) — a rolling-history query over that window.
    """
    point_sql = dqc_report.build_dqc_investigate_point_sql(source_code, trade_date)
    history_sql = None
    if history_start and history_end:
        history_sql = dqc_report.build_dqc_investigate_history_sql(
            source_code, history_start, history_end
        )
    return {"point_sql": point_sql, "history_sql": history_sql}


@app.get("/api/dqc/validation/runs")
def get_dqc_validation_runs(
    start: str,
    end: str,
    layer: str | None = Query(None),
    stage: str | None = Query(None),
    table: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    sql = dqc_report.build_validation_runs_sql(start, end, layer, stage, table)
    rows = _dqc_query(data, sql, "validation runs")
    return {"columns": dqc_report.VALIDATION_RUN_COLUMNS, "rows": jsonable_rows(rows)}


@app.get("/api/dqc/validation/results")
def get_dqc_validation_results(
    start: str,
    end: str,
    layer: str | None = Query(None),
    stage: str | None = Query(None),
    table: str | None = Query(None),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    layer = _validate_enum("layer", layer, dqc_report.DQC_LAYERS)
    sql = dqc_report.build_validation_results_sql(start, end, layer, stage, table)
    rows = _dqc_query(data, sql, "validation results")
    return {"columns": dqc_report.VALIDATION_RESULT_COLUMNS, "rows": jsonable_rows(rows)}


# ---- MySQL realtime summaries ----------------------------------------------


@app.get("/api/realtime/trade-summary")
def realtime_trade_summary(
    source: str,
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
    include_auction: bool = True,
) -> dict[str, Any]:
    """Today's observed live fills, turnover and open-price slippage."""
    mysql = _mysql(data, source)
    trading_date = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    params = {
        "account_id": account,
        "trader_id": trader,
        "trade_date": trading_date,
    }
    asset_rows = mysql.query(
        f"""
        SELECT total_asset
        FROM live_asset_snapshot
        WHERE {_ACCOUNT_KEYS}
          AND trade_date = %(trade_date)s
          AND snapshot_type = 'before_trading'
        LIMIT 1
        """,
        params,
    )
    trade_rows = mysql.query(
        f"""
        SELECT
            COALESCE(SUM(
                CASE WHEN UPPER(side) = 'BUY'
                     THEN COALESCE(amount, 0) ELSE 0 END
            ), 0) AS buy_amount,
            COALESCE(SUM(
                CASE WHEN UPPER(side) = 'SELL'
                     THEN COALESCE(amount, 0) ELSE 0 END
            ), 0) AS sell_amount
        FROM live_trade_realtime
        WHERE {_ACCOUNT_KEYS}
          AND trade_date = %(trade_date)s
          AND {actual_local_fill_filter("live_trade_realtime")}
        """,
        params,
    )
    auction_filter = "" if include_auction else "WHERE is_opening_auction = 0"
    slippage_rows = mysql.query(
        f"""
        WITH actual_trades AS (
            SELECT t.*,
                   CASE WHEN TIME(t.trade_time) >= '09:25:00'
                              AND TIME(t.trade_time) < '09:30:00'
                        THEN 1 ELSE 0 END AS is_opening_auction
            FROM live_trade_realtime t
            WHERE t.account_id = %(account_id)s
              AND t.trader_id = %(trader_id)s
              AND t.trade_date = %(trade_date)s
              AND t.price IS NOT NULL
              AND t.quantity IS NOT NULL
              AND t.quantity > 0
              AND UPPER(t.side) IN ('BUY', 'SELL')
              AND {actual_local_fill_filter("t")}
        ), auction_prices AS (
            SELECT stock_code, MIN(price) AS auction_open_price,
                   MAX(price) AS auction_max_price
            FROM actual_trades
            WHERE is_opening_auction = 1 AND price > 0
            GROUP BY stock_code
        ), priced_trades AS (
            SELECT t.*, COALESCE(t.stock_code, o.stock_code) AS display_stock_code,
                   a.auction_open_price, a.auction_max_price,
                   CASE WHEN a.auction_open_price > 0 THEN a.auction_open_price
                        WHEN o.open_price > 0 THEN o.open_price
                        ELSE NULL END AS reference_open_price
            FROM actual_trades t
            LEFT JOIN live_order_realtime o
              ON o.account_id = t.account_id
             AND o.trader_id = t.trader_id
             AND o.trade_date = t.trade_date
             AND o.client_order_id = t.client_order_id
            LEFT JOIN auction_prices a ON a.stock_code = t.stock_code
        )
        SELECT
            display_stock_code AS stock_code,
            UPPER(side) AS side,
            COUNT(DISTINCT client_order_id) AS order_count,
            COUNT(*) AS trade_count,
            MAX(auction_open_price) AS auction_open_price,
            MAX(auction_max_price) AS auction_max_price,
            SUM(CASE WHEN reference_open_price > 0 THEN 0 ELSE 1 END)
                AS unpriced_trade_count,
            SUM(quantity) AS traded_qty,
            SUM(price * quantity) AS traded_amount,
            SUM(reference_open_price * quantity) / NULLIF(SUM(quantity), 0)
                AS avg_open_price,
            SUM(price * quantity) / NULLIF(SUM(quantity), 0)
                AS avg_trade_price,
            SUM(
                CASE
                    WHEN UPPER(side) = 'BUY'
                        THEN (price - reference_open_price) * quantity
                    WHEN UPPER(side) = 'SELL'
                        THEN (reference_open_price - price) * quantity
                    ELSE 0
                END
            ) AS slippage_amount,
            SUM(
                CASE
                    WHEN UPPER(side) = 'BUY'
                        THEN (price - reference_open_price) * quantity
                    WHEN UPPER(side) = 'SELL'
                        THEN (reference_open_price - price) * quantity
                    ELSE 0
                END
            ) / NULLIF(SUM(price * quantity), 0) * 10000 AS slippage_bps
        FROM priced_trades
        {auction_filter}
        GROUP BY display_stock_code, UPPER(side)
        ORDER BY display_stock_code, UPPER(side)
        """,
        params,
    )
    # The opening auction establishes the day's open, including for later fills.
    # Conflicting auction prices are ambiguous market data, never a blended open.
    for row in slippage_rows:
        auction_open = row.pop("auction_open_price")
        auction_max = row.pop("auction_max_price")
        if auction_open != auction_max:
            row["unpriced_trade_count"] = row["trade_count"]
            row["pricing_error"] = "集合竞价成交价冲突，无法确定开盘价"
        if row["unpriced_trade_count"]:
            for column in ("avg_open_price", "slippage_amount", "slippage_bps"):
                row[column] = None
    order_rows = mysql.query(
        """
        SELECT o.stock_code, o.client_order_id, o.venue_order_id, UPPER(o.side) AS side,
               o.status, o.quantity, o.filled_qty, o.avg_fill_price,
               o.limit_price, o.order_time, o.created_at
        FROM live_order_realtime o
        WHERE o.account_id = %(account_id)s
          AND o.trader_id = %(trader_id)s
          AND o.trade_date = %(trade_date)s
          AND EXISTS (
              SELECT 1
              FROM live_order_event e
              WHERE e.account_id = o.account_id
                AND e.trader_id = o.trader_id
                AND e.trade_date = o.trade_date
                AND e.client_order_id = o.client_order_id
                AND e.reconciliation = FALSE
          )
        ORDER BY o.created_at, o.client_order_id
        """,
        params,
    )

    def as_decimal(value: Any) -> Decimal:
        return Decimal(str(value)) if value is not None else Decimal(0)

    asset_value = asset_rows[0].get("total_asset") if asset_rows else None
    total_asset = as_decimal(asset_value) if asset_value is not None else None
    trade_row = trade_rows[0] if trade_rows else {}
    buy_amount = as_decimal(trade_row.get("buy_amount"))
    sell_amount = as_decimal(trade_row.get("sell_amount"))
    total_amount = buy_amount + sell_amount
    usable_asset = total_asset is not None and total_asset > 0

    def slippage_summary(side: str | None = None) -> dict[str, Decimal | int | None]:
        rows = [row for row in slippage_rows if side is None or str(row.get("side", "")).upper() == side]
        unpriced_stock_count = sum(bool(row["unpriced_trade_count"]) for row in rows)
        if unpriced_stock_count:
            return {"amount": None, "bps": None, "unpriced_stock_count": unpriced_stock_count}
        amount = sum((as_decimal(row.get("slippage_amount")) for row in rows), Decimal(0))
        traded_amount = sum((as_decimal(row.get("traded_amount")) for row in rows), Decimal(0))
        return {
            "amount": amount,
            "bps": amount / traded_amount * Decimal(10000) if traded_amount else None,
            "unpriced_stock_count": 0,
        }

    summary = {
        "trade_date": trading_date,
        "total_asset": total_asset,
        "buy_amount": buy_amount,
        "buy_rate": buy_amount / total_asset if usable_asset else None,
        "sell_amount": sell_amount,
        "sell_rate": sell_amount / total_asset if usable_asset else None,
        "total_amount": total_amount,
        "total_rate": total_amount / total_asset if usable_asset else None,
        "orders": data.attach_names(jsonable_rows(order_rows)),
        "slippage": {
            "include_auction": include_auction,
            "total": {key: jsonable(value) for key, value in slippage_summary().items()},
            "buy": {
                key: jsonable(value) for key, value in slippage_summary("BUY").items()
            },
            "sell": {
                key: jsonable(value) for key, value in slippage_summary("SELL").items()
            },
            "stocks": data.attach_names(jsonable_rows(slippage_rows)),
        },
    }
    return {key: jsonable(value) for key, value in summary.items()}


# ---- live-node realtime + control proxy ------------------------------------
# These proxy to the per-account live node's control API (one node per account).
# The node's token (if any) stays server-side; the browser only ever talks to this
# dashboard. Endpoints key on account_id/trader_id, not source, because each account
# runs its own node.


@app.get("/api/realtime/positions")
def realtime_positions(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
    include_ranks: bool = False,
) -> dict[str, Any]:
    client = _node_api(data, account, trader)
    try:
        payload = client.get("/realtime/positions")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    positions = payload.get("positions") or []
    # Fill 证券名称 from ClickHouse when the node could not resolve a name.
    positions = data.attach_names(positions)
    for row in positions:
        if not row.get("name"):
            row["name"] = row.get("stock_name") or ""
    classification_date = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    if include_ranks:
        _attach_realtime_position_ranks(data, client, positions, classification_date)
    return {
        "positions": positions,
        "asset": payload.get("asset") or {},
        "classifications": _position_classifications(data, positions, classification_date),
        "classification_date": classification_date,
    }


def _attach_realtime_position_ranks(
    data: DataAccess,
    client: NodeApiClient,
    positions: list[dict[str, Any]],
    trading_date: str,
) -> None:
    """Rank positions against the live signal day's full prediction universe."""
    stock_codes = sorted({str(row["stock_code"]) for row in positions if row.get("stock_code")})
    if not stock_codes:
        return
    try:
        signal = client.get("/strategy/signals")
        signal_date = signal.get("signal_date")
        database = signal.get("predictions_database")
        table = signal.get("predictions_table")
        if not (signal_date and database and table):
            return
        ranks = data.clickhouse.query(
            build_realtime_position_ranks_sql(database, table, signal_date, trading_date, stock_codes),
        )
    except (RuntimeError, ValueError):
        return
    ranks_by_code = {row["stock_code"]: row for row in ranks}
    for row in positions:
        rank_row = ranks_by_code.get(row.get("stock_code"), {})
        for field in ("signal_rank", "actual_return_rank"):
            rank = rank_row.get(field)
            row[field] = int(rank) if rank is not None else None


@app.get("/api/strategy/info")
def strategy_info(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Key strategy config read from the live node's memory (策略 view)."""
    client = _node_api(data, account, trader)
    try:
        return client.get("/strategy/info")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/api/strategy/signals")
def strategy_signals(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Top-50 origin signals held in the live node's memory (信号 view)."""
    client = _node_api(data, account, trader)
    try:
        payload = client.get("/strategy/signals")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    # Fill 证券名称 from ClickHouse when the node could not resolve a name (mirrors
    # realtime_positions), keeping the node's own name if it set one.
    signals = data.attach_names(payload.get("signals") or [])
    for row in signals:
        if not row.get("name"):
            row["name"] = row.get("stock_name") or ""
    payload["signals"] = signals
    return payload


@app.get("/api/strategy/targets")
def strategy_targets(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """The live node's in-memory target book — target vs current qty per instrument.

    Backs 交易管理 → 当前目标. Reads the running strategy's ``_target_quantities`` /
    ``_target_version`` via the control API (node memory), never a snapshot table, so
    it reflects exactly what the node is converging toward right now.
    """
    client = _node_api(data, account, trader)
    try:
        payload = client.get("/strategy/targets")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    # Fill 证券名称 from ClickHouse when the node could not resolve a name (mirrors
    # strategy_signals), keeping the node's own name if it set one.
    targets = data.attach_names(payload.get("targets") or [])
    for row in targets:
        if not row.get("name"):
            row["name"] = row.get("stock_name") or ""
    payload["targets"] = targets
    return payload


def build_pending_trade_projection(
    target_payload: dict[str, Any],
    tick_payload: dict[str, Any],
) -> dict[str, Any]:
    """Value the unfinished target book at today's open and latest price.

    Positive ``loss_amount`` means executing now is worse than executing at the
    open: buys cost more, or sells receive less. Negative values mean the latest
    price is favorable. Gross buy + sell notional is used for both loss-rate
    denominators so buy and sell cash flows cannot cancel each other out.
    """

    def decimal_price(value: Any) -> Decimal | None:
        if value is None:
            return None
        try:
            price = Decimal(str(value))
        except (ValueError, TypeError):
            return None
        return price if price > 0 else None

    ticks = {
        str(row["stock_code"]): row
        for row in tick_payload.get("ticks") or []
        if row.get("stock_code")
    }
    trades: list[dict[str, Any]] = []
    for target in target_payload.get("targets") or []:
        stock_code = str(target["stock_code"])
        current_qty = int(target["current_qty"])
        target_qty = int(target["target_qty"])
        qty_delta = target_qty - current_qty
        if qty_delta == 0:
            continue

        side = "BUY" if qty_delta > 0 else "SELL"
        trade_qty = abs(qty_delta)
        tick = ticks.get(stock_code, {})
        open_price = decimal_price(tick.get("open"))
        current_price = decimal_price(tick.get("last_price"))
        last_close = decimal_price(tick.get("last_close"))
        day_change = (
            current_price / last_close - Decimal(1)
            if current_price is not None and last_close is not None
            else None
        )
        priced = open_price is not None and current_price is not None
        open_amount = open_price * trade_qty if priced else None
        current_amount = current_price * trade_qty if priced else None
        if priced:
            price_change = current_price / open_price - Decimal(1)
            loss_amount = (
                (current_price - open_price) * trade_qty
                if side == "BUY"
                else (open_price - current_price) * trade_qty
            )
        else:
            price_change = None
            loss_amount = None

        trades.append(
            {
                "stock_code": stock_code,
                "name": target.get("name") or target.get("stock_name") or "",
                "side": side,
                "current_qty": current_qty,
                "target_qty": target_qty,
                "trade_qty": trade_qty,
                "open_price": float(open_price) if open_price is not None else None,
                "current_price": float(current_price) if current_price is not None else None,
                "day_change": float(day_change) if day_change is not None else None,
                "price_change": float(price_change) if price_change is not None else None,
                "open_amount": float(open_amount) if open_amount is not None else None,
                "current_amount": float(current_amount) if current_amount is not None else None,
                "loss_amount": float(loss_amount) if loss_amount is not None else None,
                "frozen": bool(target.get("frozen")),
                "frozen_reason": target.get("frozen_reason"),
            }
        )

    def summarize(side: str | None = None) -> dict[str, Any]:
        rows = [row for row in trades if side is None or row["side"] == side]
        priced_rows = [row for row in rows if row["loss_amount"] is not None]
        open_amount = sum(
            (Decimal(str(row["open_amount"])) for row in priced_rows),
            Decimal(0),
        )
        current_amount = sum(
            (Decimal(str(row["current_amount"])) for row in priced_rows),
            Decimal(0),
        )
        loss_amount = sum(
            (Decimal(str(row["loss_amount"])) for row in priced_rows),
            Decimal(0),
        )
        open_denominator = trade_loss_report.loss_bps_denominator(open_amount)
        current_denominator = trade_loss_report.loss_bps_denominator(current_amount)
        return {
            "stock_count": len(rows),
            "priced_count": len(priced_rows),
            "open_amount": float(open_amount),
            "current_amount": float(current_amount),
            "loss_amount": float(loss_amount),
            "open_bps_denominator": float(open_denominator),
            "current_bps_denominator": float(current_denominator),
            "loss_bps_open": float(loss_amount / open_denominator * 10_000) if open_denominator else None,
            "loss_bps_current": float(loss_amount / current_denominator * 10_000) if current_denominator else None,
            "loss_rate_open": float(loss_amount / open_amount) if open_amount else None,
            "loss_rate_current": (
                float(loss_amount / current_amount) if current_amount else None
            ),
        }

    buy = summarize("BUY")
    sell = summarize("SELL")
    total = summarize()
    total["open_net_cash"] = buy["open_amount"] - sell["open_amount"]
    total["current_net_cash"] = buy["current_amount"] - sell["current_amount"]
    return {
        "trade_date": tick_payload.get("trade_date"),
        "snapshot_time": tick_payload.get("snapshot_time"),
        "refresh_interval_secs": tick_payload.get("refresh_interval_secs"),
        "missing_stock_codes": tick_payload.get("missing_stock_codes") or [],
        "target_date": target_payload.get("target_date"),
        "target_version": target_payload.get("target_version"),
        "count": len(trades),
        "unpriced_count": len(trades) - total["priced_count"],
        "trades": trades,
        "buy": buy,
        "sell": sell,
        "total": total,
    }


@app.get("/api/realtime/pending-trades")
def realtime_pending_trades(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Unfinished target trades valued at the open and current market price."""
    client = _node_api(data, account, trader)
    try:
        target_payload = client.get("/strategy/targets")
        pending_codes = [
            str(row["stock_code"])
            for row in target_payload.get("targets") or []
            if int(row["target_qty"]) != int(row["current_qty"])
        ]
        tick_payload = (
            client.get(
                "/realtime/ticks",
                {"stock_codes": ",".join(pending_codes)},
            )
            if pending_codes
            else {
                "trade_date": target_payload.get("target_date"),
                "ticks": [],
                "missing_stock_codes": [],
            }
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    targets = data.attach_names(target_payload.get("targets") or [])
    for row in targets:
        if not row.get("name"):
            row["name"] = row.get("stock_name") or ""
    target_payload["targets"] = targets
    return build_pending_trade_projection(target_payload, tick_payload)


@app.get("/api/realtime/trade-loss")
def realtime_trade_loss(
    source: str,
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
    request_id: str | None = None,
) -> dict[str, Any]:
    """Value the selected plan and its filled and pending legs at each minute close."""
    day = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    return _trade_loss(data, source, account, trader, day, request_id, historical=False)


@app.get("/api/snapshot/trade-loss")
def snapshot_trade_loss(
    source: str,
    account: str,
    trader: str,
    trade_date: date,
    data: DataAccess = Depends(get_data),
    request_id: str | None = None,
) -> dict[str, Any]:
    """Value a historical plan and its filled and pending legs at each minute close."""
    return _trade_loss(data, source, account, trader, trade_date.isoformat(), request_id, historical=True)


@app.get("/api/offline/auction-trade-loss")
def auction_trade_loss(
    source: str,
    account: str,
    trader: str,
    start: date,
    end: date,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    try:
        return trade_loss_report.query_auction_trade_loss(
            _mysql(data, source), data.clickhouse,
            account=account, trader=trader, start=start, end=end,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


def _trade_loss(
    data: DataAccess,
    source: str,
    account: str,
    trader: str,
    day: str,
    request_id: str | None,
    *,
    historical: bool,
) -> dict[str, Any]:
    try:
        payload = trade_loss_report.query_minute_trade_loss(
            _mysql(data, source),
            data.clickhouse,
            request_id=request_id,
            account=account,
            trader=trader,
            trading_date=day,
            historical=historical,
            include_execution=True,
            include_latest_tables=not historical,
        )
        payload["trades"] = data.attach_names(payload["trades"])
        return payload
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.get("/api/realtime/minutes")
def realtime_minutes(
    stock_code: str,
    trade_date: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    day = trade_date or datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    try:
        payload = query_realtime_minutes(data.clickhouse, stock_code, day)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    payload["stock_name"] = data.resolve_names([payload["stock_code"]]).get(payload["stock_code"], "")
    return payload


@app.get("/api/scheduler")
def scheduler_overview(
    account: str,
    trader: str,
    history_limit: int = Query(100, ge=1, le=500),
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    """Read a published node snapshot and bounded journal; aggregate off-node."""
    client = _node_api(data, account, trader)
    try:
        snapshot = client.get("/scheduler/state")
        if not snapshot.get("enabled", False):
            return {"enabled": False}
        actions = client.get("/scheduler/actions", {
            "after_sequence": max(0, int(snapshot["revision"]) - 1000), "limit": 1000,
        })
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return build_scheduler_report(snapshot, actions["actions"], history_limit=history_limit)


@app.get("/api/control/state")
def control_state(
    account: str,
    trader: str,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    client = _node_api(data, account, trader)
    try:
        return client.get("/control/state")
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@app.post("/api/control/suspend_today")
def control_suspend_today(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/suspend_today")


@app.post("/api/control/suspend")
def control_suspend(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/suspend")


@app.post("/api/control/resume")
def control_resume(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/resume")


@app.post("/api/control/pause_target_updates")
def control_pause_target_updates(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/pause_target_updates")


@app.post("/api/control/resume_target_updates")
def control_resume_target_updates(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/resume_target_updates")


@app.post("/api/control/replan")
def control_replan(
    account: str, trader: str, pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/replan")


@app.post("/api/control/active_execution/start", status_code=202)
def control_active_execution_start(
    account: str, trader: str, pin: str | None = None, data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/active_execution/start")


@app.post("/api/control/active_execution/stop", status_code=202)
def control_active_execution_stop(
    account: str, trader: str, session_id: str, pin: str | None = None, data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/active_execution/stop", {"session_id": session_id})


@app.post("/api/control/auto_replan")
def control_auto_replan(
    account: str, trader: str, enabled: bool, pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    return _control_post(data, account, trader, "/control/auto_replan", {"enabled": enabled})


def _require_sell_enabled() -> None:
    """Sells are opt-in through ``sell_enabled`` in the dashboard config. The UI grays
    the buttons out; this is what actually keeps them from doing anything."""
    if not _config().sell_enabled:
        raise HTTPException(
            status_code=403,
            detail="卖出功能未启用：请在 web/config.yaml 设置 sell_enabled: true",
        )


def _require_pin(pin: str | None) -> None:
    """Gate the 交易管理/控制 write actions behind ``control_pin``. A configured PIN must be
    matched exactly; when no PIN is configured the check is a no-op. The PIN is compared
    server-side so the value never has to reach the browser."""
    expected = _config().control_pin
    if expected is None:
        return
    if not pin or pin != expected:
        raise HTTPException(status_code=403, detail="PIN 码错误")


def _require_change_record_delete_pin(pin: str | None) -> None:
    """Significant-change history must never be deletable without a configured PIN."""
    expected = _config().control_pin
    if expected is None:
        raise HTTPException(status_code=403, detail="删除变更记录前必须配置 control_pin")
    if not pin or pin != expected:
        raise HTTPException(status_code=403, detail="PIN 码错误")


@app.post("/api/control/sell_all")
def control_sell_all(
    account: str,
    trader: str,
    pin: str | None = None,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(pin)
    _require_sell_enabled()
    return _control_post(data, account, trader, "/control/sell_all")


@app.post("/api/control/sell")
def control_sell(
    body: SellRequest,
    data: DataAccess = Depends(get_data),
) -> dict[str, Any]:
    _require_pin(body.pin)
    _require_sell_enabled()
    node_body: dict[str, Any] = {}
    if body.instrument_id:
        node_body["instrument_id"] = body.instrument_id
    if body.stock_code:
        node_body["stock_code"] = body.stock_code
    return _control_post(data, body.account, body.trader, "/control/sell", node_body)


def _control_post(
    data: DataAccess,
    account: str,
    trader: str,
    path: str,
    body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    client = _node_api(data, account, trader)
    try:
        return client.post(path, body)
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


# ---- static frontend -------------------------------------------------------


@app.get("/")
def index() -> HTMLResponse:
    # Inject a cache-busting ?v=<mtime> onto the local JS/CSS so a browser never
    # serves a stale bundle after a deploy (index.html itself is returned no-store).
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    for asset in ("app.js", "scheduler.js", "stock_hover.js", "style.css"):
        try:
            ver = int((STATIC_DIR / asset).stat().st_mtime)
        except OSError:
            continue
        html = html.replace(f'"/{asset}"', f'"/{asset}?v={ver}"')
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})


app.mount("/", StaticFiles(directory=str(STATIC_DIR)), name="static")
