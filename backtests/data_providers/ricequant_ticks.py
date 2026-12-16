from __future__ import annotations

from datetime import timedelta
import math

import pandas as pd

from backtests.data_providers.clickhouse import ClickHouseBarDataProvider
from backtests.data_providers.clickhouse import ClickHouseBarSchema
from backtests.data_providers.clickhouse import ClickHouseConnectionConfig
from backtests.data_providers.clickhouse import quote_identifier
from backtests.data_providers.clickhouse import quote_literal
from backtests.data_providers.historical_ticks import HistoricalTick
from backtests.data_providers.historical_ticks import continuous_session_index
from backtests.data_providers.historical_ticks import validate_final_auction_results
from backtests.time_range import BacktestTimeRange


def receive_windows(lower, upper, delay_ns):
    origin = lower.normalize() + pd.Timedelta(delay_ns, unit='ns')
    for start, end in [('09:15:00', '09:25:05.000000001'),
                       ('09:30:00', '11:30:00.000001'), ('13:00:00', '15:00:00.000000001')]:
        first = max(lower, origin + pd.Timedelta(start))
        last = min(upper, origin + pd.Timedelta(end))
        if first < last:
            yield first, last


def ricequant_symbol(stock_code: str) -> str:
    symbol, exchange = stock_code.rsplit(".", 1)
    exchanges = {"SZ": "XSHE", "SH": "XSHG"}
    if exchange not in exchanges:
        raise ValueError(f"Unsupported stock code: {stock_code}")
    return f"{symbol}.{exchanges[exchange]}"


class ClickHouseRicequantTickDataProvider:
    """Ordinary RiceQuant five-level ticks; no historical L2 feed is needed.

    ``datetime`` is exchange time. Database ``_ingest_time`` is NOT historical
    receive time, so an explicit simulated data delay supplies ``ts_init``.
    The first seconds after 09:25 carry the opening auction's final成交量.
    Recognize final results through 09:25:05 inclusive, without changing their
    exchange/receipt timestamps or allowing multiple final results per day.
    """

    def __init__(self, connection: ClickHouseConnectionConfig,
                 table: str = "ricequant_stock_tick", data_latency_ms: float = 0):
        if not math.isfinite(data_latency_ms) or data_latency_ms < 0:
            raise ValueError("data_latency_ms must be finite and non-negative")
        self.table = quote_identifier(table)
        self.delay_ns = int(data_latency_ms * 1_000_000)
        self.client = ClickHouseBarDataProvider(connection, ClickHouseBarSchema())

    def load(self, *, start: str, end: str, symbols: set[str],
             daily_window: str | None = None, allow_empty: bool = False) -> list[HistoricalTick]:
        return self._load(start, end, symbols, daily_window, allow_empty=allow_empty)

    def snapshot(self, *, start: str, end: str, symbols: set[str],
                 first_tradable: bool = False) -> list[HistoricalTick]:
        """Return one usable observation per symbol in a single session window."""
        return self._load(start, end, symbols, None, allow_empty=True,
                          snapshot_order="ASC" if first_tradable else "DESC")

    def coverage(self, *, start, end, symbols):
        return self._load(start, end, symbols, None, allow_empty=True, coverage=True)

    def next_observation(self, *, start, end, symbols):
        rows = self._load(start, end, symbols, None, allow_empty=True,
                          snapshot_order='ASC', include_indicative=True)
        return rows[0].ts_init if rows else None

    def _load(self, start, end, symbols, daily_window, *, allow_empty, snapshot_order=None,
              coverage=False, include_indicative=False):
        time_range = BacktestTimeRange.parse(start, end, daily_window=daily_window)
        if not symbols:
            if allow_empty:
                return []
            raise ValueError("RiceQuant tick replay requires a nonempty universe")
        # The inspected RiceQuant source covers SH/SZ only. Do not invent a BJ
        # symbol suffix or silently omit selected instruments.
        mapping = {ricequant_symbol(code): code for code in symbols}
        ordered = sorted(mapping)
        # Restrict to selected strategy candidates and daily partitions. Neither
        # the final-per-day DWD table nor an unbounded whole-market scan is used.
        result = []
        # Replay runs on receipt time. Push its interval into exchange-time SQL
        # after subtracting the explicit receive delay, retaining daily pruning.
        delay = pd.Timedelta(nanoseconds=self.delay_ns)
        exchange_start, exchange_end = time_range.start - delay, time_range.end - delay
        day = exchange_start.date()
        last_day = (exchange_end - pd.Timedelta(nanoseconds=1)).date()

        def sql_time(value: pd.Timestamp) -> str:
            return value.strftime("%Y-%m-%d %H:%M:%S") + f".{value.microsecond * 1000 + value.nanosecond:09d}"

        while day <= last_day:
            receive_start, receive_end = time_range.bounds_for_date(day)
            query_start, query_end = receive_start - delay, receive_end - delay
            session_start = pd.Timestamp(f"{day.isoformat()} 09:15", tz="Asia/Shanghai")
            session_end = pd.Timestamp(f"{day.isoformat()} 15:00", tz="Asia/Shanghai")
            if receive_start >= receive_end or query_start > session_end or query_end <= session_start:
                day += timedelta(days=1)
                continue
            for offset in range(0, len(mapping), 100):
                chunk = ordered[offset:offset + 100]
                day_text = day.isoformat()
                select_filter = ""
                definitions = ''
                ordering = "ORDER BY datetime, order_book_id, tick_sequence"
                columns = 'order_book_id, datetime, tick_sequence, last, open, prev_close, volume, total_turnover, a1, a1_v, b1, b1_v'
                if snapshot_order or coverage:
                    indicative_start = f"toDateTime64('{day_text} 09:25:00',9,'Asia/Shanghai')"
                    valid = 'prev_close > 0 AND isFinite(prev_close)'
                    indicative = f'(datetime < {indicative_start} AND a1=b1 AND a1>0 AND isFinite(a1))'
                    auction = f'''(datetime >= {indicative_start} AND datetime <= {indicative_start} + INTERVAL 5 SECOND
                       AND open>0 AND volume>0 AND isFinite(open) AND isFinite(volume))'''
                    definitions = '''WITH
    ifNull(b1>0 AND isFinite(b1) AND b1_v>0 AND isFinite(b1_v), 0) AS has_bid,
    ifNull(a1>0 AND isFinite(a1) AND a1_v>0 AND isFinite(a1_v), 0) AS has_ask,
    ifNull(last>0 AND isFinite(last), 0) AS has_last'''
                    continuous = f"""(((toHour(datetime)=9 AND toMinute(datetime)>=30) OR toHour(datetime)=10
        OR (datetime >= toDateTime64('{day_text} 11:00:00',9,'Asia/Shanghai')
            AND datetime < toDateTime64('{day_text} 11:30:00.000001',9,'Asia/Shanghai'))
        OR toHour(datetime)>=13)
        AND (has_bid OR has_ask OR has_last))"""
                    kinds = [auction, continuous]
                    if snapshot_order != 'ASC' or include_indicative:
                        kinds.append(indicative)
                    usable = f"({valid} AND ({' OR '.join(kinds)}))"
                    if snapshot_order == 'ASC' and not include_indicative:
                        usable = f'({usable} AND open>0 AND isFinite(open))'
                    select_filter = f'AND {usable}'
                    ordering = (f"ORDER BY datetime {snapshot_order}, tick_sequence {snapshot_order}"
                                "\nLIMIT 1 BY order_book_id")
                    if coverage:
                        select_filter = ''
                        ordering = 'GROUP BY order_book_id'
                        columns = f'''order_book_id, count() AS raw_count,
                            groupBitXor(cityHash64(tuple(datetime, tick_sequence, last, open, prev_close,
                                volume, total_turnover, a1, a1_v, b1, b1_v))) AS tick_hash,
                            count() - uniqExact(datetime) AS duplicates,
                            countIf({valid} AND {auction}) AS auctions,
                            countIf({valid} AND (({indicative} AND open != 0)
                                OR ({auction} AND volume != floor(volume))
                                OR ({continuous} AND ((has_bid AND has_ask AND b1>a1)
                                    OR (has_ask AND a1_v!=floor(a1_v)) OR (has_bid AND b1_v!=floor(b1_v)))))) AS invalid,
                            countIf({valid} AND {continuous} AND has_last) AS valuation_count,
                            countIf({valid} AND {continuous} AND has_bid AND has_ask) AS two_sided_count,
                            countIf({valid} AND {continuous} AND has_bid AND NOT has_ask) AS bid_only_count,
                            countIf({valid} AND {continuous} AND has_ask AND NOT has_bid) AS ask_only_count,
                            countIf({valid} AND {continuous} AND NOT has_bid AND NOT has_ask) AS price_only_count,
                            countIf({usable}) AS usable_count,
                            minIf(toUnixTimestamp64Nano(toDateTime64(datetime,9)), {usable}) AS first_ns,
                            maxIf(toUnixTimestamp64Nano(toDateTime64(datetime,9)), {usable}) AS last_ns'''
                sql = f"""
{definitions}
SELECT {columns}
FROM {self.table}
PREWHERE trading_date = toDate({quote_literal(day.isoformat())})
     AND order_book_id IN ({','.join(quote_literal(code) for code in chunk)})
WHERE datetime >= toDateTime64({quote_literal(day.isoformat() + ' 09:15:00')},9,'Asia/Shanghai')
  AND datetime <= toDateTime64({quote_literal(day.isoformat() + ' 15:00:00')},9,'Asia/Shanghai')
  AND datetime >= toDateTime64({quote_literal(sql_time(query_start))},9,'Asia/Shanghai')
  AND datetime < toDateTime64({quote_literal(sql_time(query_end))},9,'Asia/Shanghai')
{select_filter}
{ordering}
FORMAT JSONEachRow
"""
                raw = self.client.fetch_json_each_row(sql)
                if coverage:
                    result.extend(dict(row, symbol=mapping[row['order_book_id']]) for row in raw)
                    continue
                result.extend(row for row in self.build_ticks(raw, mapping)
                              if time_range.contains(row.ts_init))
            day += timedelta(days=1)
        if coverage:
            return result
        if not result and not allow_empty:
            raise ValueError("No usable ricequant_stock_tick data in requested time range/universe")
        validate_final_auction_results(result)
        result.sort(key=lambda tick: (tick.ts_init, tick.symbol, tick.ts_event))
        return result

    def build_ticks(self, rows: list[dict], mapping: dict[str, str]) -> list[HistoricalTick]:
        result = []
        previous = {}
        for raw in rows:
            symbol = mapping[raw["order_book_id"]]
            event = pd.Timestamp(raw["datetime"], tz="Asia/Shanghai")
            key = (symbol, event.value)
            if key in previous:
                raise ValueError(f"Ambiguous RiceQuant tick timestamp: {symbol} {event}")
            previous[key] = raw
            clock_time = event.strftime("%H:%M:%S")
            close = raw["prev_close"]
            if close is None or not math.isfinite(close) or close <= 0:
                continue
            if "09:15:00" <= clock_time < "09:25:00":
                if raw["a1"] is None or raw["b1"] != raw["a1"] or raw["a1"] <= 0:
                    continue
                if raw["open"] not in (None, 0):
                    raise ValueError(f"RiceQuant indicative tick contains future open: {symbol} {event}")
                price = float(raw["a1"])
                if not math.isfinite(price):
                    continue
                volume = raw["a1_v"]
                if (volume is None or volume != raw["b1_v"] or not math.isfinite(volume)
                        or volume <= 0 or int(volume) != volume):
                    # Keep the planning price and invalidate the previous auction depth.
                    volume = 0
                result.append(HistoricalTick(symbol, "indicative", event.value,
                    event.value + self.delay_ns, price, price, int(volume), int(volume), float(close), 0))
            elif (9, 25, 0, 0, 0) <= (event.hour, event.minute, event.second,
                                     event.microsecond, event.nanosecond) <= (9, 25, 5, 0, 0):
                price, volume = raw["open"], raw["volume"]
                if (price is None or volume is None or price <= 0 or volume <= 0
                        or not math.isfinite(price) or not math.isfinite(volume)):
                    continue
                if int(volume) != volume:
                    raise ValueError("RiceQuant auction volume must be whole shares")
                result.append(HistoricalTick(symbol, "auction", event.value,
                    event.value + self.delay_ns, float(price), float(price), int(volume),
                    int(volume), float(close), float(price)))
            elif (continuous_session_index(event.time()) is not None
                  or "14:57:00" <= clock_time <= "15:00:00"):
                bid, bid_size = _level(raw['b1'], raw['b1_v'])
                ask, ask_size = _level(raw['a1'], raw['a1_v'])
                last = _positive(raw.get('last'))
                if not (bid_size or ask_size or last):
                    continue
                if bid_size and ask_size and bid > ask:
                    raise ValueError(f"Crossed continuous RiceQuant quote: {symbol} {event}")
                # A day's cumulative volume is not verified final closing-auction
                # volume. Preserve closing observations as information only.
                kind = "quote" if continuous_session_index(event.time()) is not None else "closing_indicative"
                result.append(HistoricalTick(symbol, kind, event.value,
                    event.value + self.delay_ns, bid, ask, bid_size, ask_size,
                    float(close), _positive(raw['open']), last or None))
        validate_final_auction_results(result)
        return result


def _positive(value):
    return float(value) if value is not None and math.isfinite(value) and value > 0 else 0.0


def _level(price, size):
    price = _positive(price)
    if not price or size is None or not math.isfinite(size) or size <= 0:
        return price, 0
    if int(size) != size:
        raise ValueError('RiceQuant quote quantities must be whole shares')
    return price, int(size)
