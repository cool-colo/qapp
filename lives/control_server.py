"""
In-process HTTP control server for the live trading node.

Runs a stdlib :mod:`http.server` on its own daemon thread alongside the live
``TradingNode`` (like :mod:`lives.status_server`), holding direct handles to the
node, the running strategy, and the MySQL control writer. It exposes:

- a **real-time positions** view (资金账号/证券/持仓/盈亏 columns) assembled entirely
  from the Nautilus ``Cache``/``Portfolio`` plus the strategy's in-memory price
  state — never a direct QMT proxy poll, honoring the repo convention that
  business reads go through Nautilus first;
- a bounded **on-demand tick** view for explicitly requested stock codes, sourced
  from the strategy's per-second in-memory full-tick snapshot; and
- **trading control** — suspend/resume and manual sell (all-sellable or a single
  stock), manual replanning and an automatic-replanning switch.

Thread model: this server runs entirely on its own daemon thread and calls the
strategy/cache **directly**. It does NOT capture ``node.kernel.exec_engine._loop``
and never marshals onto the Nautilus event loop. Reads are lock-free best-effort
snapshots (GIL-safe per field; a monitor tolerates a momentary cross-field skew).
Manual sells go through ``TradingController`` and its convergence lock. Replanning
requests reserve the strategy's trading gate and schedule execution on the node
loop; the external optimizer runs in a worker thread after orders have settled.

Write endpoints require a shared-token ``X-Control-Token`` header. If no token is
configured, all writes are rejected (fail-safe). Reads are open.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Literal
from urllib.parse import parse_qs
from urllib.parse import urlsplit

from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.identifiers import InstrumentId

from strategies.execution_reconciliation import is_reconciliation_fill
from strategies.trading_control import SELL_ALL_REASON
from strategies.trading_control import SELL_REASON
from strategies.trading_control import TradingPause
from strategies.replanning import ReplanningBusyError


@dataclass
class ControlServerConfig:
    """Config for :class:`LiveControlServer`."""

    port: int = 9300
    addr: str = "0.0.0.0"
    token: str | None = None


def _float_or_none(value: Any) -> float | None:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _decimal_or_none(value: Any) -> Decimal | None:
    try:
        if value is None:
            return None
        return Decimal(str(value))
    except (TypeError, ValueError):
        return None


def _money_or_none(money: Any) -> float | None:
    """Nautilus ``Money`` (or None) → float via ``as_decimal`` (see ``_sum_money``)."""
    if money is None:
        return None
    try:
        return float(money.as_decimal())
    except (TypeError, ValueError, AttributeError):
        return None


class LiveControlServer:
    """Serves real-time positions + trading control over HTTP on a daemon thread.

    Parameters
    ----------
    node : TradingNode
        The live node; ``node.cache`` / ``node.portfolio`` are read directly.
    strategy_ref : Any
        The running strategy (its ``trading_controller`` and in-memory price dicts).
    control_writer : Any, optional
        ``LiveControlWriter`` for persisting pause settings and writing the audit log.
        With no writer, only the legacy in-memory pause controls are available.
    account_id, trader_id : str
        Identify this account for persistence and the 资金账号 column.
    config : ControlServerConfig, optional
        Bind address / port / write token.
    """

    def __init__(
        self,
        node: Any,
        strategy_ref: Any,
        control_writer: Any = None,
        account_id: str = "",
        trader_id: str = "",
        config: ControlServerConfig | None = None,
    ) -> None:
        self._node = node
        self._strategy = strategy_ref
        self._control_writer = control_writer
        self._account_id = str(account_id)
        self._trader_id = str(trader_id)
        self._config = config or ControlServerConfig()
        self._trading_pause_lock = threading.Lock()
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    # ---- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        if self._httpd is not None:
            return
        handler = self._make_handler()

        class _Server(ThreadingHTTPServer):
            # Reuse a socket left in TIME_WAIT by a just-restarted node so a quick
            # restart does not spuriously fail to bind. (A genuinely occupied port
            # still raises OSError, which the builder treats as best-effort.)
            allow_reuse_address = True
            daemon_threads = True

        self._httpd = _Server((self._config.addr, self._config.port), handler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="qapp-live-control-server",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Shut the server down and close the writer. Safe to call more than once."""
        httpd, self._httpd = self._httpd, None
        if httpd is not None:
            try:
                httpd.shutdown()
            except Exception:
                pass
            try:
                httpd.server_close()
            except Exception:
                pass
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=5.0)
        writer, self._control_writer = self._control_writer, None
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass

    @property
    def port(self) -> int:
        return self._config.port

    # ---- Nautilus access -----------------------------------------------------

    @property
    def _cache(self) -> Any:
        return self._node.cache

    def _open_long_positions(self) -> list[Any]:
        cache = self._cache
        try:
            positions = cache.positions_open()
        except Exception:
            positions = []
        result = []
        for position in positions:
            try:
                if position.is_long and Decimal(str(position.quantity)) > 0:
                    result.append(position)
            except Exception:
                continue
        return result

    def _closed_today_long_positions(self, open_iids: set[str]) -> list[Any]:
        # Names sold out today: closed long positions whose ts_closed falls on the
        # strategy's current trading date. Skip any instrument still open (its open
        # row is authoritative). Mirrors the broker screen, which keeps sold-out
        # rows for the session with their realized result.
        cache = self._cache
        try:
            positions = cache.positions_closed()
        except Exception:
            positions = []
        today = self._strategy.control_clock_date()
        result = []
        for position in positions:
            try:
                # A-shares are long-only; `entry` is unreliable here because the
                # QMT adapter reconciles from broker snapshots and often records the
                # sell as the entry order. Use peak_qty > 0 to confirm shares were
                # actually held (a real long that has since been sold out).
                if Decimal(str(position.peak_qty)) <= 0:
                    continue
                if not position.ts_closed:  # zero unless closed
                    continue
                if self._strategy.control_event_date(int(position.ts_closed)) != today:
                    continue
                if str(position.instrument_id) in open_iids:
                    continue
                result.append(position)
            except Exception:
                continue
        return result

    def _stock_code(self, instrument_id_text: str) -> str:
        mapping = getattr(self._strategy, "_stock_by_instrument", {})
        code = mapping.get(instrument_id_text) if isinstance(mapping, dict) else None
        if code:
            return str(code)
        try:
            return InstrumentId.from_str(instrument_id_text).symbol.value.upper()
        except (ValueError, TypeError):
            head, _, _ = instrument_id_text.strip().rpartition(".")
            return (head or instrument_id_text).upper()

    def _instrument_name(self, instrument_id_text: str) -> str | None:
        try:
            instrument = self._cache.instrument(InstrumentId.from_str(instrument_id_text))
        except (ValueError, TypeError):
            instrument = None
        if instrument is not None:
            info = getattr(instrument, "info", None)
            if isinstance(info, dict):
                name = info.get("name")
                if name:
                    return str(name)
        return None

    def _last_price(self, instrument_id_text: str) -> float | None:
        # Prefer the live full-tick last_price (the current traded price). The
        # strategy's `_last_close` dict is a fallback that, for full-tick-priced
        # names, actually holds the *previous* session close (see
        # target_quantities.py:603) — using it as the "latest" price would make
        # 当日涨幅/当日盈亏 collapse to zero (last_price == prev_close).
        snapshot = self._strategy._market_status.get(instrument_id_text)
        if snapshot is not None:
            live = _float_or_none(snapshot.last_price)
            if live is not None and live > 0:
                return live
        return _float_or_none(self._strategy._last_close.get(instrument_id_text))

    def _prev_close(self, instrument_id_text: str) -> float | None:
        snapshot = self._strategy._market_status.get(instrument_id_text)
        if snapshot is not None:
            return _float_or_none(snapshot.last_close)
        return None

    def _sellable(self, instrument_id_text: str) -> Decimal | None:
        try:
            return self._strategy.venue_sellable_quantity(instrument_id_text)
        except Exception:
            return None

    def _frozen_by_pending_sell(self, instrument_id_text: str) -> Decimal:
        """Shares locked in working SELL orders (i.e. currently being sold)."""
        try:
            orders = self._cache.orders_open(
                instrument_id=InstrumentId.from_str(instrument_id_text),
                side=OrderSide.SELL,
            )
        except Exception:
            return Decimal(0)
        total = Decimal(0)
        for order in orders:
            leaves = _decimal_or_none(order.leaves_qty)
            if leaves is not None and leaves > 0:
                total += leaves
        return total

    def _today_sells(self, instrument_id_text: str) -> dict[str, float]:
        """Aggregate today's SELL fills for an instrument from the Nautilus cache.

        Returns sold quantity and notional (Σ qty×price) from actual fill events.
        Reconciliation can generate synthetic BUY and SELL fills to align positions;
        these are excluded using the shared actual-fill predicate. Used for the
        realized leg of 当日盈亏 on a partially-sold position. A restart can remove
        actual cached fills, leaving no realized leg until those fills are restored.
        """
        sell_qty = sell_notional = 0.0
        try:
            orders = self._cache.orders(
                instrument_id=InstrumentId.from_str(instrument_id_text),
                side=OrderSide.SELL,
            )
        except Exception:
            return {"sell_qty": 0.0, "sell_notional": 0.0}
        today = self._strategy.control_clock_date()
        for order in orders:
            try:
                events = order.events
            except Exception:
                continue
            for event in events:
                if not isinstance(event, OrderFilled) or is_reconciliation_fill(event, order):
                    continue
                if event.order_side != OrderSide.SELL:
                    continue
                if self._strategy.control_event_date(int(event.ts_event)) != today:
                    continue
                qty = _float_or_none(event.last_qty)
                px = _float_or_none(event.last_px)
                if qty is None or px is None or qty <= 0:
                    continue
                sell_qty += qty
                sell_notional += qty * px
        return {"sell_qty": sell_qty, "sell_notional": sell_notional}

    # ---- payload assembly ----------------------------------------------------

    def _positions_payload(self) -> list[dict]:
        rows: list[dict] = []
        open_iids: set[str] = set()
        for position in self._open_long_positions():
            try:
                iid_text = str(position.instrument_id)
            except Exception:
                continue
            open_iids.add(iid_text)
            rows.append(self._open_row(position, iid_text))
        # Names sold out today (current volume 0) — appended after live holdings.
        for position in self._closed_today_long_positions(open_iids):
            try:
                iid_text = str(position.instrument_id)
            except Exception:
                continue
            rows.append(self._closed_row(position, iid_text))
        return rows

    def _closed_debug_payload(self) -> dict:
        """Diagnostic: what does the cache hold for closed positions today?"""
        cache = self._cache
        try:
            positions = cache.positions_closed()
        except Exception as exc:
            return {"error": repr(exc), "closed_count": 0, "positions": []}
        today = str(self._strategy.control_clock_date())
        out = []
        for position in positions:
            try:
                ts_closed = int(position.ts_closed)
                event_date = self._strategy.control_event_date(ts_closed)
                out.append(
                    {
                        "instrument_id": str(position.instrument_id),
                        "entry": str(position.entry),
                        "ts_closed": ts_closed,
                        "closed_date": None if event_date is None else str(event_date),
                        "peak_qty": str(position.peak_qty),
                        "avg_px_open": _float_or_none(position.avg_px_open),
                        "avg_px_close": _float_or_none(position.avg_px_close),
                        "realized_pnl": _money_or_none(position.realized_pnl),
                    }
                )
            except Exception as exc:
                out.append({"error": repr(exc)})
        return {"today": today, "closed_count": len(positions), "positions": out}

    def _fills_debug_payload(self) -> dict:
        """Diagnostic: dump every cached fill per open long position with its raw
        ts_event and the date control_event_date maps it to, so we can see whether
        reconciliation is mislabelling prior-day fills as 'today' (which would
        inflate 当日盈亏 after a restart)."""
        today = str(self._strategy.control_clock_date())
        out = []
        try:
            positions = self._open_long_positions()
        except Exception as exc:
            return {"today": today, "error": repr(exc), "positions": []}
        for position in positions:
            iid_text = str(position.instrument_id)
            fill_dump = []
            try:
                orders = self._cache.orders(
                    instrument_id=InstrumentId.from_str(iid_text),
                )
            except Exception as exc:
                out.append({"instrument_id": iid_text, "error": repr(exc)})
                continue
            for order in orders:
                try:
                    events = order.events
                except Exception:
                    continue
                for event in events:
                    if not isinstance(event, OrderFilled):
                        continue
                    ts_event = int(event.ts_event)
                    event_date = self._strategy.control_event_date(ts_event)
                    fill_dump.append(
                        {
                            "side": str(event.order_side),
                            "last_qty": _float_or_none(event.last_qty),
                            "last_px": _float_or_none(event.last_px),
                            "ts_event": ts_event,
                            "event_date": None if event_date is None else str(event_date),
                            "is_today": (event_date is not None and str(event_date) == today),
                        }
                    )
            agg = self._today_sells(iid_text)
            volume_f = float(_decimal_or_none(getattr(position, "quantity", None)) or Decimal(0))
            can_use = self._sellable(iid_text)
            frozen = self._frozen_by_pending_sell(iid_text)
            opening_qty = (float(can_use) if can_use is not None else 0.0) + float(frozen)
            opening_qty = max(0.0, min(opening_qty, volume_f))
            out.append(
                {
                    "instrument_id": iid_text,
                    "stock_code": self._stock_code(iid_text),
                    "current_volume": volume_f,
                    "can_use_volume": None if can_use is None else float(can_use),
                    "frozen_pending_sell": float(frozen),
                    "last_price": self._last_price(iid_text),
                    "prev_close": self._prev_close(iid_text),
                    "avg_px_open": _float_or_none(getattr(position, "avg_px_open", None)),
                    "today_sells": agg,
                    "opening_qty": opening_qty,
                    "today_buy_qty": volume_f - opening_qty,
                    "fills": fill_dump,
                }
            )
        return {"today": today, "open_count": len(positions), "positions": out}

    def _base_row(self, iid_text: str) -> dict:
        return {
            "account": self._account_id,  # 资金账号
            "stock_code": self._stock_code(iid_text),  # 证券代码
            "name": self._instrument_name(iid_text),  # 证券名称
            "instrument_id": iid_text,
        }

    def _open_row(self, position: Any, iid_text: str) -> dict:
        volume = _decimal_or_none(getattr(position, "quantity", None)) or Decimal(0)
        avg_price = _float_or_none(getattr(position, "avg_px_open", None))
        can_use = self._sellable(iid_text)
        # 冻结数量: shares locked in pending SELL orders (currently in selling),
        # not the T+1 unsettled portion. Derive from working sell orders.
        frozen = int(self._frozen_by_pending_sell(iid_text))
        last_price = self._last_price(iid_text)
        prev_close = self._prev_close(iid_text)
        volume_f = float(volume)

        market_value = None if last_price is None else volume_f * last_price
        position_cost = None if avg_price is None else volume_f * avg_price

        unrealized_pnl = None
        pnl_ratio = None
        if last_price is not None and avg_price is not None:
            unrealized_pnl = (last_price - avg_price) * volume_f
            if avg_price > 0:
                pnl_ratio = (last_price - avg_price) / avg_price

        day_change = None
        day_pnl = None
        if last_price is not None and prev_close is not None and prev_close > 0:
            # 当日涨幅 is a property of the stock: its move off 昨收.
            day_change = (last_price - prev_close) / prev_close
            # 当日盈亏 must account for shares bought TODAY, which were not held at 昨收
            # and so must be marked off their 买入均价, not 昨收. Reconciliation-rebuilt
            # fills can't be trusted for this (a restart seeds each carried position as
            # a single synthetic BUY @ cost stamped with today's timestamp — which would
            # make a purely carried holding look entirely bought-today). Instead use the
            # broker's T+1 ground truth: shares carried from before today are sellable
            # today (可用数量 can_use_volume) or locked in a pending sell (冻结); shares
            # bought today are neither. So:
            #     opening_qty (carried) = 可用数量 + 冻结
            #     today_buy_qty         = 当前拥股 − opening_qty
            #   day_pnl = (最新价 − 昨收) × opening_qty      # carried, off 昨收
            #           + (最新价 − 买入均价) × today_buy_qty # today's buys, off cost
            # A purely carried holding reduces to (最新价 − 昨收) × 当前拥股; a name
            # bought entirely today reduces to (最新价 − 买入均价) × 当前拥股.
            opening_qty = (float(can_use) if can_use is not None else 0.0) + float(frozen)
            opening_qty = max(0.0, min(opening_qty, volume_f))
            today_buy_qty = volume_f - opening_qty
            day_pnl = (last_price - prev_close) * opening_qty
            if today_buy_qty > 0 and avg_price is not None:
                # avg_price (成本价) is the today buy price when the holding is entirely
                # new; for a mixed carried+today name it is a blended cost — the best
                # broker-grounded proxy for the today portion absent a separate today VWAP.
                day_pnl += (last_price - avg_price) * today_buy_qty
            # Realized leg: shares SOLD today are gone from 当前拥股 (disjoint from the
            # held legs above), so add their realized result. Today's sells can only be
            # of carried shares (today's buys are T+1-locked, unsellable same day), so
            # the reference is always 昨收: (卖出金额 − 昨收 × 今卖量). Sell fills are
            # filtered to exclude synthetic reconciliation events. A restart can drop
            # actual cached sells, so this leg requires their history to be restored.
            sells = self._today_sells(iid_text)
            if sells["sell_qty"] > 0:
                day_pnl += sells["sell_notional"] - prev_close * sells["sell_qty"]

        row = self._base_row(iid_text)
        row.update(
            {
                "volume": int(volume),  # 当前拥股
                "can_use_volume": None if can_use is None else int(can_use),  # 可用数量
                "frozen": frozen,  # 冻结数量
                "avg_price": avg_price,  # 成本价
                "last_price": last_price,  # 最新价
                "unrealized_pnl": unrealized_pnl,  # 持仓盈亏
                "pnl_ratio": pnl_ratio,  # 盈亏比例
                "day_change": day_change,  # 当日涨幅
                "day_pnl": day_pnl,  # 当日盈亏
                "market_value": market_value,  # 市值
                "position_cost": position_cost,  # 持仓成本
                "closed_today": False,
            }
        )
        return row

    def _closed_row(self, position: Any, iid_text: str) -> dict:
        # A reconciled position's avg_px_close and peak_qty include synthetic
        # adjustments and historical position size. Only actual same-day sells
        # establish the proceeds and quantity for today's realized result.
        avg_price = _float_or_none(position.avg_px_open)
        last_price = self._last_price(iid_text)
        prev_close = self._prev_close(iid_text)
        sells = self._today_sells(iid_text)

        day_change = None  # 当日涨幅: stock's move off 昨收, from the live quote
        if last_price is not None and prev_close is not None and prev_close > 0:
            day_change = (last_price - prev_close) / prev_close

        day_pnl = None  # 当日盈亏: our result on sold shares, from the exit price
        if sells["sell_qty"] > 0 and prev_close is not None and prev_close > 0:
            day_pnl = sells["sell_notional"] - prev_close * sells["sell_qty"]

        row = self._base_row(iid_text)
        row.update(
            {
                "volume": 0,  # 当前拥股
                "can_use_volume": 0,  # 可用数量
                "frozen": 0,  # 冻结数量
                "avg_price": avg_price,  # 成本价
                "last_price": last_price,  # 最新价 (current live quote)
                "unrealized_pnl": None,  # 持仓盈亏 (已清仓 → 留空)
                "pnl_ratio": "-",  # 盈亏比例 (无法从对账数据可靠计算)
                "day_change": day_change,  # 当日涨幅 = (最新价 − 昨收) / 昨收
                "day_pnl": day_pnl,  # Actual same-day sell proceeds less previous-close value
                "market_value": 0.0,  # 市值
                "position_cost": 0.0,  # 持仓成本
                "closed_today": True,
            }
        )
        return row

    @staticmethod
    def _positions_market_value(positions: list[dict] | None) -> float:
        """Sum the (Nautilus-priced) 市值 across the open-position rows."""
        if not positions:
            return 0.0
        total = 0.0
        for row in positions:
            value = row.get("market_value")
            if isinstance(value, (int, float)):
                total += float(value)
        return total

    def _asset_payload(self, positions: list[dict] | None = None) -> dict:
        cache = self._cache
        try:
            accounts = cache.accounts()
        except Exception:
            accounts = []
        account = accounts[0] if accounts else None
        payload: dict[str, Any] = {
            "account": self._account_id,
            "nt_balance_free": None,
            "nt_balance_total": None,
            "total_asset": None,
            "market_value": None,
            "cash": None,
            "available_cash": None,
            "frozen_cash": None,
        }
        if account is None:
            return payload
        try:
            payload["nt_balance_free"] = self._sum_money(account.balances_free())
            payload["nt_balance_total"] = self._sum_money(account.balances_total())
        except Exception:
            pass
        info = self._account_info(account)
        for key in ("total_asset", "market_value", "cash", "available_cash", "frozen_cash"):
            payload[key] = _float_or_none(info.get(key))

        # 持仓市值 / 总资产: the broker's `market_value` field can arrive as ~0 for this
        # account (the RPC backend does not always populate m_dInstrumentValue), which
        # collapses total_asset (= cash + frozen_cash + market_value) down to just cash.
        # Prefer the market value we already computed per position from Nautilus + live
        # prices (repo convention: business reads go through Nautilus first), and rebuild
        # total_asset from the settled invariant so the two agree with the 持仓 view.
        nt_market_value = self._positions_market_value(positions)
        broker_mv = payload["market_value"]
        if positions is not None and (broker_mv is None or abs(broker_mv) < 1.0):
            payload["market_value"] = nt_market_value
            cash = payload["cash"]
            if cash is None:
                cash = payload["available_cash"]
            frozen = payload["frozen_cash"] or 0.0
            if cash is not None:
                payload["total_asset"] = float(cash) + float(frozen) + nt_market_value
        return payload

    @staticmethod
    def _account_info(account: Any) -> dict:
        try:
            event = account.last_event
        except Exception:
            return {}
        info = getattr(event, "info", None) if event is not None else None
        return info if isinstance(info, dict) else {}

    @staticmethod
    def _sum_money(money_map: Any) -> float:
        if not money_map:
            return 0.0
        total = 0.0
        for money in money_map.values():
            if money is None:
                continue
            try:
                total += float(money.as_decimal())
            except Exception:
                try:
                    total += float(money)
                except (TypeError, ValueError):
                    continue
        return total

    # ---- strategy-info reads (from node memory) ------------------------------
    # These read the running strategy's in-memory state directly (config + loaded
    # signals) — never a DB or QMT poll — so the dashboard's 策略信息 views reflect
    # exactly what this node is trading on. Shaped as flat, key-appendable payloads
    # so new fields can be added without reshaping the frontend.

    def _strategy_info_payload(self) -> dict:
        """Key strategy config for the 策略 view (risk-model / alpha-model ids, …)."""
        config = self._strategy.config
        snapshot = self._strategy.signal_snapshot
        return {
            "risk_model_id": config.risk_manager_risk_model_id,
            "alpha_model_id": config.alpha_model_id,
            "risk_manager_mode": config.risk_manager_mode,
            "predictions_database": config.predictions_database,
            "predictions_table": config.predictions_table,
            "max_positions": config.max_positions,
            **(snapshot.metadata() if snapshot is not None else {}),
        }

    def _day_change(self, instrument_id_text: str) -> float | None:
        """当日涨幅: the stock's live move off 昨收 — same prices the 持仓 view uses."""
        last_price = self._last_price(instrument_id_text)
        prev_close = self._prev_close(instrument_id_text)
        if last_price is None or prev_close is None or prev_close <= 0:
            return None
        return (last_price - prev_close) / prev_close

    def _day_change_open(self, instrument_id_text: str) -> float | None:
        """当日涨幅(开): the stock's live move off *today's open* (last_price/open − 1).

        This is the intraday, open-anchored return — the live proxy for the offline
        open-to-open forward label the 信号质量 report uses. Both legs come from the
        same live full-tick snapshot: the strategy's per-instrument ``_market_status``
        for traded names, falling back to the whole-market snapshot for signal names
        that are not in the traded universe.
        """
        snapshot = self._strategy._market_status.get(instrument_id_text)
        if snapshot is None or snapshot.open is None:
            snapshot = self._strategy.market_snapshots.latest_snapshot().get(instrument_id_text)
        if snapshot is None:
            return None
        open_price = _float_or_none(snapshot.open)
        last_price = _float_or_none(snapshot.last_price)
        if open_price is None or open_price <= 0 or last_price is None or last_price <= 0:
            return None
        return (last_price - open_price) / open_price

    def _held_stock_codes(self) -> set[str]:
        """Stock codes currently held (open long positions in the Nautilus cache).

        This is the authoritative in-position set the 持仓 view shows — a name in
        ``_active_positions`` may be a planned/rotating book entry that is not yet (or
        no longer) actually held, so we key the highlight off real open longs.
        """
        held: set[str] = set()
        for position in self._open_long_positions():
            try:
                held.add(self._stock_code(str(position.instrument_id)).upper())
            except Exception:
                continue
        return held

    def _strategy_signals_payload(self) -> dict:
        """The top-50 origin signals from the selected in-memory prediction source."""
        snapshot = self._strategy.signal_snapshot
        if snapshot is not None:
            metadata = snapshot.metadata()
            day_signals = snapshot.signals
        else:
            signals_by_date = self._strategy._signals_by_date
            signal_date = max(signals_by_date) if signals_by_date else None
            metadata = {
                "predictions_database": self._strategy.config.predictions_database,
                "predictions_table": self._strategy.config.predictions_table,
                "signal_date": None if signal_date is None else str(signal_date),
            }
            day_signals = signals_by_date.get(signal_date, [])
        rows: list[dict] = []
        if day_signals:
            ordered = sorted(
                day_signals,
                key=lambda s: (s.get("rank") if s.get("rank") is not None else 1_000_000),
            )
            held_codes = self._held_stock_codes()
            mapping = self._strategy._instrument_by_stock
            for signal in ordered[:50]:
                stock_code = str(signal.get("stock_code"))
                instrument_id = mapping.get(stock_code) if isinstance(mapping, dict) else None
                iid_text = None if instrument_id is None else str(instrument_id)
                rows.append(
                    {
                        "rank": signal.get("rank"),
                        "stock_code": stock_code,
                        "name": (None if iid_text is None else self._instrument_name(iid_text)),
                        "score": _float_or_none(signal.get("score")),
                        "pred_return_live": _float_or_none(signal.get("pred_return_live")),
                        "day_change": (None if iid_text is None else self._day_change(iid_text)),
                        "day_change_open": (None if iid_text is None else self._day_change_open(iid_text)),
                        "held": stock_code.upper() in held_codes,
                    },
                )
        return {
            **metadata,
            "count": len(rows),
            "signals": rows,
        }

    def _strategy_targets_payload(self) -> dict:
        """The strategy's in-memory target book for the current target version.

        One row per instrument the strategy is currently converging toward
        (``_target_quantities``, which includes ``target_qty == 0`` liquidation
        targets). ``current_qty`` is the live Nautilus net position, so ``achieved``
        (current == target) marks the names that have reached their fixed share count.
        ``frozen`` names hit a per-version limit (price cap / insufficient sellable)
        and the strategy stopped trading them for this version, so they may sit at
        ``achieved = false`` deliberately — surfaced as its own column, not folded
        into ``achieved``. Read straight from strategy memory + the Nautilus cache;
        never a DB or QMT poll.
        """
        strategy = self._strategy
        targets = dict(strategy._target_quantities)
        version = strategy._target_version
        target_date = strategy._target_date
        frozen = dict(strategy._frozen_instruments)
        rows: list[dict] = []
        for iid_text, target_qty in targets.items():
            try:
                current = strategy._current_quantity(InstrumentId.from_str(iid_text))
            except Exception:
                current = Decimal(0)
            target_i = int(target_qty)
            current_i = int(current)
            rows.append(
                {
                    "stock_code": self._stock_code(iid_text),
                    "name": self._instrument_name(iid_text),
                    "target_qty": target_i,
                    "current_qty": current_i,
                    "diff": current_i - target_i,  # >0 待卖, <0 待买, 0 已达标
                    "frozen": iid_text in frozen,
                    "frozen_reason": frozen.get(iid_text),
                    "achieved": current_i == target_i,
                },
            )
        return {
            "target_version": version or None,
            "target_date": None if target_date is None else str(target_date),
            "target_reason": strategy._target_reason,
            "achieved_version": bool(version) and version in strategy._achieved_versions,
            "count": len(rows),
            "targets": rows,
        }

    def _whole_market_ticks_payload(self) -> dict:
        """The live whole-market (京沪深A) full-tick snapshot, for label fallbacks.

        Emits one row per instrument with a positive last price, including when
        the open is missing. The dashboard uses available live opens and last
        prices to complete or approximate forward returns.
        ``trade_date`` is the node's current trading day so a stale snapshot can't
        relabel older dates on the dashboard side.
        """
        try:
            snapshot = self._strategy.market_snapshots.latest_snapshot()
        except Exception:
            snapshot = {}
        rows: list[dict] = []
        for iid_text, tick in snapshot.items():
            open_price = _float_or_none(tick.open)
            last_price = _float_or_none(tick.last_price)
            if last_price is None or last_price <= 0:
                continue
            rows.append(
                {
                    "stock_code": self._stock_code(iid_text).upper(),
                    "open": open_price if open_price is not None and open_price > 0 else None,
                    "last_price": last_price,
                    "last_close": _float_or_none(tick.last_close),
                },
            )
        try:
            trade_date = str(self._strategy.control_clock_date())
        except Exception:
            trade_date = None
        return {
            "trade_date": trade_date,
            "count": len(rows),
            "ticks": rows,
        }

    def _realtime_ticks_payload(self, stock_codes: list[str]) -> dict:
        """Return latest per-second in-memory ticks for explicitly requested stocks.

        This is a generic, bounded Nautilus-first read. It never triggers a broker
        request and never scans or returns the whole-market snapshot. Callers receive
        an explicit missing-code list when a requested stock is outside the strategy's
        configured/active universe or has no applied full-tick value yet.
        """
        rows: list[dict[str, Any]] = []
        missing: list[str] = []
        seen: set[str] = set()
        for requested_code in stock_codes:
            requested = str(requested_code).strip().upper()
            if not requested or requested in seen:
                continue
            seen.add(requested)
            instrument_id = self._strategy.instrument_id_for_stock_code(requested)
            if instrument_id is None:
                missing.append(requested)
                continue
            instrument_id_text = str(instrument_id)
            tick = self._strategy.tick_snapshot_for(instrument_id_text)
            if tick is None:
                missing.append(requested)
                continue
            rows.append(
                {
                    "stock_code": self._stock_code(instrument_id_text).upper(),
                    "open": _float_or_none(tick.open),
                    "last_price": _float_or_none(tick.last_price),
                    "last_close": _float_or_none(tick.last_close),
                    "high": _float_or_none(tick.high),
                    "low": _float_or_none(tick.low),
                    "amount": _float_or_none(tick.amount),
                    "volume": tick.volume,
                    "price_source": "market_status",
                },
            )

        updated_at_ns = self._strategy.market_snapshot_updated_at_ns()
        snapshot_time = None
        if updated_at_ns is not None and updated_at_ns > 0:
            snapshot_time = datetime.fromtimestamp(
                updated_at_ns / 1_000_000_000,
                tz=timezone.utc,
            ).isoformat()
        return {
            "trade_date": str(self._strategy.control_clock_date()),
            "server_time": datetime.now(timezone.utc).isoformat(),
            "snapshot_time": snapshot_time,
            "refresh_interval_secs": float(self._strategy.config.full_tick_refresh_secs),
            "requested_count": len(seen),
            "count": len(rows),
            "missing_stock_codes": missing,
            "ticks": rows,
        }

    # ---- control actions -----------------------------------------------------

    @staticmethod
    def _trading_pause_payload(pause: TradingPause, current_date: date) -> dict:
        mode = pause.mode(current_date)
        return {
            "trading_paused": mode != "running",
            "trading_pause_mode": mode,
            "trading_pause_date": current_date.isoformat() if mode == "today" else None,
        }

    def _set_trading_pause(self, action: Literal["suspend_today", "suspend", "resume"]) -> dict:
        with self._trading_pause_lock:
            controller = self._strategy.trading_controller
            current_date = self._strategy.control_clock_date()
            current = controller.pause
            if action == "suspend_today" and current.indefinite:
                raise ValueError("trading is already paused indefinitely")
            pause = TradingPause(
                indefinite=action == "suspend",
                pause_date=current_date if action == "suspend_today" else None,
            )
            require_persistence = pause.pause_date is not None or current.mode(current_date) == "today"
            if require_persistence:
                self._persist_trading_pause(pause)
                controller.set_pause(pause)
            else:
                controller.set_pause(pause)
                try:
                    self._persist_trading_pause(pause)
                except RuntimeError:
                    pass
            payload = self._trading_pause_payload(pause, current_date)
            self._append_action(action, payload, "ok")
            return {"ok": True, **payload}

    def _set_target_updates_paused(self, paused: bool) -> dict:
        self._strategy.trading_controller.set_target_updates_paused(paused)
        self._persist_target_updates_paused(paused)
        self._append_action(
            "pause_target_updates" if paused else "resume_target_updates",
            {"target_updates_paused": paused},
            "ok",
        )
        return {"ok": True, "target_updates_paused": paused}

    def _sell(self, instrument_ids: list[str] | None, action: str, reason: str) -> dict:
        result = self._strategy.trading_controller.sell(instrument_ids, reason)
        self._append_action(action, {"instrument_ids": instrument_ids}, json.dumps(result, default=str))
        return {"ok": True, "result": result}

    def _resolve_instrument_id(self, body: dict) -> str | None:
        iid = body.get("instrument_id")
        if iid:
            return str(iid)
        stock_code = body.get("stock_code")
        if not stock_code:
            return None
        target = str(stock_code).upper()
        # Map stock code -> instrument-id text via the strategy's mapping.
        mapping = getattr(self._strategy, "_stock_by_instrument", {})
        if isinstance(mapping, dict):
            for iid_text, code in mapping.items():
                if str(code).upper() == target:
                    return iid_text
        # Fallback: match by the parsed symbol of currently-held positions.
        for position in self._open_long_positions():
            iid_text = str(position.instrument_id)
            if self._stock_code(iid_text).upper() == target:
                return iid_text
        return None

    def _control_state(self) -> dict:
        recent: list[dict] = []
        if self._control_writer is not None:
            try:
                recent = self._control_writer.load_recent_actions(
                    self._account_id, self._trader_id, limit=100
                )
            except Exception:
                recent = []
        return {
            **self._strategy.orchestration.planning_state(),
            **self._trading_pause_payload(
                self._strategy.trading_controller.pause, self._strategy.control_clock_date(),
            ),
            "target_updates_paused": bool(
                self._strategy.trading_controller.is_target_updates_paused()
            ),
            "recent_actions": recent,
        }

    def _set_auto_replan(self, enabled: bool) -> dict:
        if self._control_writer is None:
            raise RuntimeError("persistent control writer is unavailable")
        self._control_writer.set_auto_replan_enabled(self._account_id, self._trader_id, enabled)
        self._strategy.set_auto_replan_enabled(enabled)
        self._append_action("auto_replan", {"enabled": enabled}, "ok")
        return {"ok": True, "auto_replan_enabled": enabled}

    def _persist_trading_pause(self, pause: TradingPause) -> None:
        if self._control_writer is None:
            raise RuntimeError("persistent control writer is unavailable")
        try:
            self._control_writer.set_trading_pause(
                self._account_id, self._trader_id, pause.indefinite, pause.pause_date,
            )
        except Exception as exc:
            raise RuntimeError("could not persist trading pause") from exc

    def _persist_target_updates_paused(self, paused: bool) -> None:
        if self._control_writer is None:
            return
        try:
            self._control_writer.set_target_updates_paused(
                self._account_id, self._trader_id, paused
            )
        except Exception:
            pass

    def _append_action(self, action: str, detail: dict, result: str) -> None:
        if self._control_writer is None:
            return
        try:
            self._control_writer.append_action(
                self._account_id, self._trader_id, action, detail, result
            )
        except Exception:
            pass

    # ---- request handling ----------------------------------------------------

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        server = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: Any) -> None:  # noqa: N802
                pass

            def _send(self, code: int, payload: dict) -> None:
                body = json.dumps(payload, default=str).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _read_body(self) -> dict:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0:
                    return {}
                raw = self.rfile.read(length)
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    return {}
                return parsed if isinstance(parsed, dict) else {}

            def _require_token(self) -> bool:
                # Fail-safe: no configured token means all writes are rejected.
                if not server._config.token:
                    self._send(401, {"error": "control token not configured"})
                    return False
                provided = self.headers.get("X-Control-Token")
                if provided != server._config.token:
                    self._send(401, {"error": "invalid or missing control token"})
                    return False
                return True

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlsplit(self.path)
                path = parsed.path.rstrip("/") or "/"
                try:
                    if path == "/health/live":
                        self._send(200, {"status": "alive"})
                    elif path == "/realtime/positions":
                        positions = server._positions_payload()
                        self._send(
                            200,
                            {
                                "positions": positions,
                                "asset": server._asset_payload(positions),
                                "server_time": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                    elif path == "/control/state":
                        self._send(200, server._control_state())
                    elif path == "/scheduler/state":
                        bridge = server._strategy.orchestration
                        self._send(200, bridge.state())
                    elif path == "/scheduler/commands":
                        bridge = server._strategy.orchestration
                        self._send(200, bridge.control_results())
                    elif path == "/scheduler/actions":
                        bridge = server._strategy.orchestration
                        query = parse_qs(parsed.query)
                        records = bridge.published_actions(
                            after_sequence=int(query.get("after_sequence", ["0"])[0]),
                            limit=int(query.get("limit", ["100"])[0]))
                        self._send(200, {"actions": records})
                    elif path == "/strategy/info":
                        self._send(200, server._strategy_info_payload())
                    elif path == "/strategy/signals":
                        self._send(200, server._strategy_signals_payload())
                    elif path == "/strategy/targets":
                        self._send(200, server._strategy_targets_payload())
                    elif path == "/realtime/whole_market_ticks":
                        self._send(200, server._whole_market_ticks_payload())
                    elif path == "/realtime/ticks":
                        query = parse_qs(parsed.query)
                        stock_codes = [
                            code.strip()
                            for value in query.get("stock_codes", [])
                            for code in value.split(",")
                            if code.strip()
                        ]
                        if not stock_codes:
                            self._send(400, {"error": "stock_codes is required"})
                            return
                        if len(stock_codes) > 500:
                            self._send(400, {"error": "stock_codes exceeds limit 500"})
                            return
                        self._send(200, server._realtime_ticks_payload(stock_codes))
                    elif path == "/realtime/closed_debug":
                        self._send(200, server._closed_debug_payload())
                    elif path == "/realtime/fills_debug":
                        self._send(200, server._fills_debug_payload())
                    else:
                        self._send(404, {"error": "not found", "path": self.path})
                except Exception as exc:  # never let a handler crash the thread
                    self._send(500, {"error": repr(exc)})

            def do_POST(self) -> None:  # noqa: N802
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                try:
                    if path not in (
                        "/control/suspend_today",
                        "/control/suspend",
                        "/control/resume",
                        "/control/pause_target_updates",
                        "/control/resume_target_updates",
                        "/control/sell",
                        "/control/sell_all",
                        "/control/replan",
                        "/control/auto_replan",
                        "/control/active_execution/start",
                        "/control/active_execution/stop",
                        "/scheduler/control",
                    ):
                        self._send(404, {"error": "not found", "path": self.path})
                        return
                    if not self._require_token():
                        return
                    body = self._read_body()
                    if path == "/scheduler/control":
                        bridge = server._strategy.orchestration
                        command_id = bridge.submit_control(body.get("action"), body.get("arguments", {}))
                        self._send(202, {"command_id": command_id, "status": "accepted"})
                    elif path.startswith("/control/active_execution/"):
                        action = path.rsplit("/", 1)[1]
                        session_id = body.get("session_id")
                        command_id = server._strategy.orchestration.submit_active_execution(action, session_id)
                        detail = {"command_id": command_id, "session_id": session_id}
                        server._append_action(f"active_execution_{action}", detail, "accepted")
                        self._send(202, {"ok": True, "command_id": command_id, "status": "accepted"})
                    elif path == "/control/replan":
                        request_id = server._strategy.request_replanning()
                        server._append_action("replan", {"request_id": request_id}, "accepted")
                        self._send(202, {"ok": True, "request_id": request_id})
                    elif path == "/control/auto_replan":
                        if type(body.get("enabled")) is not bool:
                            self._send(400, {"error": "enabled must be a boolean"})
                            return
                        self._send(200, server._set_auto_replan(body["enabled"]))
                    elif path == "/control/suspend_today":
                        self._send(200, server._set_trading_pause("suspend_today"))
                    elif path == "/control/suspend":
                        self._send(200, server._set_trading_pause("suspend"))
                    elif path == "/control/resume":
                        self._send(200, server._set_trading_pause("resume"))
                    elif path == "/control/pause_target_updates":
                        self._send(200, server._set_target_updates_paused(True))
                    elif path == "/control/resume_target_updates":
                        self._send(200, server._set_target_updates_paused(False))
                    elif path == "/control/sell_all":
                        self._send(200, server._sell(None, "sell_all", SELL_ALL_REASON))
                    elif path == "/control/sell":
                        iid = server._resolve_instrument_id(body)
                        if iid is None:
                            self._send(400, {"error": "unknown stock_code / instrument_id"})
                            return
                        self._send(200, server._sell([iid], "sell", SELL_REASON))
                except ReplanningBusyError as exc:
                    self._send(409, {"error": str(exc)})
                except ValueError as exc:
                    self._send(400, {"error": str(exc)})
                except TimeoutError as exc:
                    self._send(503, {"error": repr(exc)})
                except Exception as exc:
                    self._send(500, {"error": repr(exc)})

        return _Handler
