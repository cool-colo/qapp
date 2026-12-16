"""Market data coordination for the bounded ClickHouse tick replay."""
from __future__ import annotations

from collections import deque
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
from heapq import merge
import json
from pathlib import Path
from threading import Lock
from time import perf_counter

import pandas as pd

from nautilus_trader.core.data import Data
from nautilus_trader.model.data import CustomData, DataType

from backtests.data_providers.ricequant_ticks import receive_windows
from trading_orchestration.components.planners.planning_context_builder import PlanningContextBuilder
from trading_orchestration.services.whole_market_snapshot import WholeMarketSnapshotService
from task_orchestration.models import TERMINAL
from strategies.tick_snapshot import TickSnapshot
from strategies.target_quantities import DepthBookSnapshot


class ReplayClockBoundary(Data):
    def __init__(self, timestamp: int):
        self._timestamp = timestamp

    @property
    def ts_event(self):
        return self._timestamp

    @property
    def ts_init(self):
        return self._timestamp


def boundary(timestamp: int):
    return CustomData(DataType(ReplayClockBoundary), ReplayClockBoundary(timestamp))


def tick_key(row):
    return row.ts_init, row.symbol, row.ts_event


class StreamingPlanningContextBuilder(PlanningContextBuilder):
    def __init__(self, host, stream):
        super().__init__(host)
        self.stream = stream

    def build(self, trading_date, *, stage=None, snapshot=None, ts_init=None):
        if snapshot is not None or self.stream.universe == 'all':
            return super().build(trading_date, stage=stage, snapshot=snapshot, ts_init=ts_init)
        base = super().build(trading_date, stage=stage, ts_init=ts_init)
        now = self.host.clock.timestamp_ns()
        cold = self.stream.replay_symbols - self.stream.execution_symbols()
        if not cold:
            return base
        fields = self.stream.snapshot_fields(trading_date, now, cold)
        supplement = super().build(trading_date, stage=base.stage, snapshot=fields, ts_init=now)
        instruments = dict(base.instruments)
        for code in cold:
            iid = str(self.host._instrument_by_stock[code])
            item = supplement.instruments.get(iid)
            if item is None:
                instruments.pop(iid, None)
            else:
                instruments[iid] = item
        received = [row['ts_event'] + self.stream.provider.delay_ns for row in fields.values()]
        return replace(base, instruments=instruments, ts_init=max([base.ts_init or 0, *received]) or None)


class StreamingMarketSnapshots(WholeMarketSnapshotService):
    def __init__(self, config, runtime, stream):
        super().__init__(config, runtime)
        self.stream = stream
        self.configure_source(lambda: dict(stream.host._replay_market_fields))

    def request_fresh(self, reason):
        if reason == "auction_prepare":
            source = self.source
            self.source = self.stream.auction_snapshot
            try:
                # Replay dispatch and fetch finish synchronously on the simulated clock.
                return super().request_fresh(reason)
            finally:
                self.source = source
        return super().request_fresh(reason)


class StreamingTickReplay:
    def __init__(self, *, host, provider, time_range, minutes, instruments, days,
                 event_batch, planning_event, depth_batch, module, report_dir=None,
                 universe='active', replay_symbols=None, cancel_ns=0, insert_ns=0):
        self.host = host
        self.provider = provider
        self.time_range = time_range
        self.end_ns = time_range.sessions[-1][1].value
        self.minutes = minutes
        self.instruments = instruments
        self.universe = universe
        self.replay_symbols = set(instruments) if replay_symbols is None else set(replay_symbols)
        self.next_sequence = 1
        self.supplement_queries = 0
        self.latencies = {'cancel': cancel_ns, 'insert': insert_ns}
        self.settlements = set()
        self.days = [day for day in days if time_range.start_date <= day <= time_range.end_date]
        self.event_batch = event_batch
        self.planning_event = planning_event
        self.depth_batch = depth_batch
        self.module = module
        self.report_dir = Path(report_dir) if report_dir else None
        self.diagnostics = None
        self.first_ready_at = None
        self.queries = 0
        self.rows_read = 0
        self.query_seconds = 0.0
        self.wait_seconds = 0.0
        self.max_batch_rows = 0
        self.daily_metrics = []
        self.polls = 0
        self._calls = Lock()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tick-prefetch")
        self._codes = {str(instrument.id): code for code, instrument in instruments.items()}
        self._auction_depth_requested = set()
        self._auction_depth_day = None
        self.load_error = None
        self._market_opens = [
            (pd.Timestamp(day, tz="Asia/Shanghai") + pd.Timedelta(hours=9, minutes=15)).value
            for day in self.days
        ]
        self._market_closes = [opening + pd.Timedelta(hours=5, minutes=46).value
                               for opening in self._market_opens]

    def configure_polling(self):
        clock = self.host.clock
        bridge = self.host.orchestration
        timer = bridge.TIMER
        first = clock.next_time_ns(timer)
        interval = int(pd.Timedelta(seconds=bridge.config.poll_interval_secs).value)
        clock.cancel_timer(timer)

        def poll(_event):
            self.polls += 1
            bridge._on_timer()
            now = clock.timestamp_ns()
            following = now + interval
            position = bisect_right(self._market_opens, now)
            outside_market = position == 0 or now >= self._market_closes[position - 1]
            if (outside_market and bridge.engine.lifecycle == "ready"
                    and not bridge._event_pending
                    and bridge.engine.owner_task() is None and not self.pending_order_instruments()
                    and all(run["state"] in TERMINAL for run in bridge.engine.snapshot()["runs"])):
                # Scheduled triggers use independent alerts; keep their wakeups.
                # Resume the ordinary poll grid at the next trading session.
                opening = self._market_opens[position] if position < len(self._market_opens) else self.end_ns
                for trigger in bridge.scheduled_triggers.values():
                    for due in trigger.next_times.values():
                        opening = min(opening, pd.Timestamp(due).value - interval)
                if opening > following:
                    following += ((opening - following + interval - 1) // interval) * interval
            if following < self.end_ns:
                clock.set_time_alert_ns(timer, following, callback=poll)

        if first < self.end_ns:
            clock.set_time_alert_ns(timer, first, callback=poll)

    def candidates(self, day):
        signal_date = self.host._resolve_signal_date(day)
        return {row["stock_code"] for row in self.host._signals_by_date.get(signal_date, ())
                if row["stock_code"] in self.instruments}

    def pending_order_instruments(self):
        cache = self.host.cache
        return {str(order.instrument_id) for order in
                cache.orders_open(strategy_id=self.host.id) + cache.orders_inflight(strategy_id=self.host.id)}

    def execution_symbols(self):
        if self.universe == 'all':
            return self.replay_symbols
        host = self.host
        # The backtest owns one account. Read actual positions through Nautilus without
        # walking the year-long candidate union at every scheduler boundary.
        held = {str(p.instrument_id) for p in host.cache.positions_open() if p.is_long}
        targets = {iid for iid, qty in host._target_quantities.items() if qty > Decimal(0)}
        formal = host.trading_state.formal_model
        if formal is not None:
            targets.update(t.instrument_id for t in formal.targets if t.quantity is not None and t.quantity > 0)
        active = held | targets | self.pending_order_instruments() | host._quote_tick_window_probe_ids
        return {self._codes[iid] for iid in active if iid in self._codes}

    def _date_time(self, time_ns):
        return pd.Timestamp(time_ns, unit="ns", tz="UTC").tz_convert("Asia/Shanghai").isoformat(sep=" ")

    def _query(self, start, end, symbols, *, snapshot=False, first=False):
        if not symbols or start >= end:
            return []
        began = perf_counter()
        parameters = {"start": self._date_time(start), "end": self._date_time(end), "symbols": symbols}
        try:
            result = (self.provider.snapshot(**parameters, first_tradable=first) if snapshot
                      else self.provider.load(**parameters, allow_empty=True))
        except Exception as exc:
            self.load_error = exc
            raise
        with self._calls:
            self.queries += 1
            self.rows_read += len(result)
            self.query_seconds += perf_counter() - began
        return result

    def snapshot_rows(self, day, cutoff, symbols):
        lower, upper = self.time_range.bounds_for_date(day)
        return self._query(lower.value, min(cutoff + 1, upper.value), symbols, snapshot=True)

    def snapshot_fields(self, day, cutoff, symbols):
        return {str(self.instruments[row.symbol].id): row.snapshot_fields()
                for row in self.snapshot_rows(day, cutoff, symbols)}

    def auction_snapshot(self):
        day = self.host._clock_date()
        now = self.host.clock.timestamp_ns()
        return self.snapshot_fields(day, now, self.replay_symbols | self.execution_symbols())

    def warm_targets(self, quantities):
        if self.universe == 'all':
            return
        codes = {self._codes[iid] for iid, qty in quantities.items() if qty > 0 and iid in self._codes}
        codes -= self.execution_symbols()
        if not codes:
            return
        host = self.host
        now = host.clock.timestamp_ns()
        day = host._clock_date()
        lower, upper = self.time_range.bounds_for_date(day)
        if not lower.value <= now < upper.value:
            return
        cutoff = now - int(host.config.price_trend_window_secs * 1e9)
        rows = self.snapshot_rows(day, cutoff, codes)
        rows.extend(self._query(max(lower.value, cutoff + 1), now + 1, codes))
        for row in rows:
            iid = str(self.instruments[row.symbol].id)
            fields = row.snapshot_fields()
            tick = TickSnapshot.from_fields(fields)
            host._market_status[iid] = tick
            if row.has_depth or row.has_quote:
                host._last_market_data_ts_event = max(host._last_market_data_ts_event, row.ts_event)
            if row.has_quote:
                host._last_quote_tick_ts_event = max(host._last_quote_tick_ts_event, row.ts_event)
            host._last_close[iid] = row.previous_close
            if row.open_price > 0:
                host._set_authoritative_open(iid, day, row.open_price)
            host._record_price_trend_sample(iid, tick, row.ts_init)
            host._replay_market_fields[iid] = fields
            host._market_status_updated_at_ns = max(host._market_status_updated_at_ns or 0, row.ts_init)
            if not row.has_depth:
                continue
            host._depth_books[iid] = DepthBookSnapshot(
                bids=((row.bid_price, row.bid_size),) if row.bid_size else (),
                asks=((row.ask_price, row.ask_size),) if row.ask_size else (),
                ts_event=row.ts_event, ts_init=row.ts_init,
                indicative_price_without_volume=row.bid_price if row.kind == 'indicative' and not row.bid_size else None,
            )

    def missing_auction_depth(self):
        day = self.host._clock_date()
        if day != self._auction_depth_day:
            self._auction_depth_day = day
            self._auction_depth_requested.clear()
        missing = {code for code in self.execution_symbols()
                   if str(self.instruments[code].id) not in self.host._depth_books}
        missing -= self._auction_depth_requested
        rows = self.snapshot_rows(day, self.host.clock.timestamp_ns(), missing)
        self._auction_depth_requested.update(missing)
        return [row for row in rows if row.kind == "indicative"]

    def windows(self, day):
        lower, upper = self.time_range.bounds_for_date(day)
        for cursor, stop in receive_windows(lower, upper, self.provider.delay_ns):
            while cursor < stop:
                edge = min(cursor + pd.Timedelta(minutes=self.minutes), stop)
                yield cursor.value, edge.value
                cursor = edge

    def schedule_settlement(self, now, operation):
        delay = self.latencies[operation]
        if delay and self.universe == 'active':
            self.settlements.add(now + delay)

    def _settlement_boundaries(self, cursor, stop):
        markers = []
        for due in sorted(self.settlements):
            if due >= stop:
                break
            self.settlements.remove(due)
            if due < cursor:
                continue
            began = perf_counter()
            stamp = self.provider.next_observation(start=self._date_time(due), end=self._date_time(stop),
                                                   symbols=self.replay_symbols)
            with self._calls:
                self.queries += 1
                self.query_seconds += perf_counter() - began
            if stamp is not None:
                markers.append(boundary(stamp))
        return markers

    def _planning_fence(self, cursor, stop):
        clock = self.host.clock
        bridge = self.host.orchestration
        # A one-shot wake may already be in Nautilus's timer accumulator at
        # cursor and therefore absent from clock.timer_names. Its callback runs
        # after all market observations at cursor.
        if bridge._event_pending:
            stop = min(stop, cursor + 1)
        times = (int(clock.next_time_ns(name)) for name in clock.timer_names
                 if name.startswith("scheduled:") or name in {
                     bridge.TIMER, "TASK-ORCHESTRATION-EVENT",
                 })
        return min((time + 1 for time in times if cursor <= time < stop), default=stop)

    def _ready(self, future):
        began = perf_counter()
        result = future.result()
        self.wait_seconds += perf_counter() - began
        return result

    def _market_events(self, rows):
        indexed = {(str(self.instruments[row.symbol].id), row.ts_init): row for row in rows}
        if len(indexed) != len(rows):
            raise ValueError("Historical replay contains ambiguous symbol/receive timestamps")
        self.module.rows = indexed
        if not rows:
            return []
        planning, quotes = self.event_batch(rows)
        depths = self.depth_batch(rows)
        self.next_sequence += len(rows)
        return [*depths, *quotes, *planning]

    def _first_tradable(self, day, first, last, candidates):
        if self.universe == 'all':
            return None
        local = pd.Timestamp(day, tz="Asia/Shanghai")
        open_probe = (local + pd.Timedelta(hours=9, minutes=31)).value + self.provider.delay_ns
        edge = min(last, max(first + pd.Timedelta(minutes=1).value, open_probe))
        rows = self._query(first, edge, candidates, snapshot=True, first=True)
        if not rows and edge < last:
            rows = self._query(edge, last, candidates, snapshot=True, first=True)
        return min((row.ts_init for row in rows), default=None)

    def events(self, start):
        # Nautilus asks for the next iterator chunk while fetching its last item.
        # Two markers at the resume time ensure the first has already been processed
        # by the engine before our generator reads state for the next chunk.
        yield [boundary(start), boundary(start)]
        sessions = [(day, windows) for day in self.days if (windows := list(self.windows(day)))]
        seed = None
        for day_index, (day, windows) in enumerate(sessions):
            first, last = windows[0][0], windows[-1][1]
            if self.host.clock.timestamp_ns() < first:
                yield [boundary(first), boundary(first)]
            if self.diagnostics is not None:
                self.diagnostics.start_day(day)
            self.host.prune_stream_cost_history(day)
            close = self.module.register_session(day)
            if seed is None:
                seed = self._pool.submit(self._first_tradable, day, first, last, self.replay_symbols)
            activate = self._ready(seed)
            seed = None
            # A candidate observation can start ordinary planning even when we
            # have no position and therefore no executable data.
            initial = self.planning_event(day, first, False)
            if activate == first:
                initial = self.planning_event(day, first, True)
                activate = None
            yield [initial, boundary(first), boundary(first)]
            if self.first_ready_at is None:
                self.first_ready_at = perf_counter()
            pending = None
            scheduled_symbols = set()
            for index, (lower, upper) in enumerate(windows):
                symbols = self.execution_symbols()
                raw = self._ready(pending) if pending is not None else []
                had_data = scheduled_symbols if pending is not None else set()
                raw = deque(merge(raw, self._query(lower, upper, symbols - had_data), key=tick_key))
                loaded = had_data | symbols
                if index + 1 < len(windows):
                    following_start, following_stop = windows[index + 1]
                    scheduled_symbols = symbols
                    pending = self._pool.submit(self._query, following_start, following_stop, symbols)
                else:
                    pending = None
                    if day_index + 1 < len(sessions):
                        next_day, next_windows = sessions[day_index + 1]
                        seed = self._pool.submit(self._first_tradable, next_day, next_windows[0][0],
                                                 next_windows[-1][1], self.replay_symbols)
                cursor = lower
                if self.host.clock.timestamp_ns() < cursor:
                    yield [boundary(cursor), boundary(cursor)]
                while cursor < upper:
                    if self.host.replay_audit and self.host.replay_audit.optimizer.failure:
                        raise ValueError(self.host.replay_audit.optimizer.failure)
                    if self.load_error is not None:
                        raise self.load_error
                    active = self.execution_symbols()
                    missing = active - loaded
                    if missing:
                        self.supplement_queries += 1
                        raw = deque(merge(raw, self._query(cursor, upper, missing), key=tick_key))
                        loaded |= missing
                    self.max_batch_rows = max(self.max_batch_rows, len(raw))
                    stop = self._planning_fence(cursor, upper)
                    # Market callbacks and the first planning observation can arm
                    # a deferred wake at ts_init + 1 before the next known timer.
                    if raw:
                        stop = min(stop, raw[0].ts_init + 1)
                    if activate is not None and cursor <= activate:
                        stop = min(stop, activate + 1)
                    chunk = []
                    while raw and raw[0].ts_init < stop:
                        row = raw.popleft()
                        if row.symbol in active:
                            chunk.append(row)
                    events = self._market_events(chunk)
                    if self.settlements:
                        events.extend(self._settlement_boundaries(cursor, stop))
                    if activate is not None and cursor <= activate < stop:
                        events.append(self.planning_event(day, activate, True))
                        activate = None
                    events.sort(key=lambda item: item.ts_init)
                    cursor = stop
                    marker = min(stop, self.end_ns - 1)
                    yield [*events, boundary(marker), boundary(marker)]
            self.module.rows = {}
            if last < close < self.end_ns:
                yield [boundary(close), boundary(close)]
            import resource
            self.daily_metrics.append({
                "date": day.isoformat(), "query_batches_to_date": self.queries,
                "returned_rows_to_date": self.rows_read,
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "native_orders_to_date": self.host.cache.orders_total_count(),
            })
        if self.load_error is not None:
            raise self.load_error
        if self.host.clock.timestamp_ns() < self.end_ns - 1:
            yield [boundary(self.end_ns - 1)]

    def close(self):
        self._pool.shutdown(wait=True, cancel_futures=True)

    def write_metrics(self, began, engine_seconds):
        import resource

        metrics = {
            "first_batch_seconds": None if self.first_ready_at is None else self.first_ready_at - began,
            "engine_seconds": engine_seconds, "query_batches": self.queries,
            "returned_tick_rows": self.rows_read, "query_seconds": self.query_seconds,
            "prefetch_wait_seconds": self.wait_seconds, "peak_pending_rows": self.max_batch_rows,
            "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "orchestration_polls": self.polls,
            "partitions": None if self.diagnostics is None else str(self.diagnostics.path),
            "daily": self.daily_metrics,
        }
        print("Streaming tick replay " + json.dumps(metrics, sort_keys=True))
        if self.report_dir is not None:
            self.report_dir.mkdir(parents=True, exist_ok=True)
            (self.report_dir / "tick_streaming_metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")


