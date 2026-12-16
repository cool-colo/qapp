from __future__ import annotations

import json
from pathlib import Path
import resource
from threading import Lock
from time import perf_counter

import pandas as pd

from task_orchestration.models import TERMINAL


def memory():
    status = Path('/proc/self/status').read_text().splitlines()
    current = next(int(line.split()[1]) for line in status if line.startswith('VmRSS:'))
    return dict(rss_kib=current, peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


class ReplayMetrics:
    def __init__(self, root, started):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.started = self.phase_start = started
        self.lock = Lock()
        self.sql = dict(tick_sql_count=0, sql_rows=0, sql_bytes=0)
        self.phases = {}
        self.daily = []
        self.day = None
        self.ticks = self.fills = 0
        self.window_end = None

    def response(self, rows, size):
        with self.lock:
            self.sql['tick_sql_count'] += 1
            self.sql['sql_rows'] += rows
            self.sql['sql_bytes'] += size

    def phase(self, name):
        now = perf_counter()
        self.phases[name] = dict(seconds=now - self.phase_start, **memory(), **self.sql)
        self.phase_start = now

    def begin_day(self, day):
        self.day = day
        self.day_start = perf_counter()
        self.ticks = self.fills = 0
        self.window_end = None

    def end_window(self):
        self.window_end = perf_counter()

    def end_day(self, host):
        if self.day is None:
            return
        stream = host.streaming_tick_replay
        now = perf_counter()
        elapsed = (self.window_end or now) - self.day_start
        runs = host.orchestration.engine.snapshot()['runs']
        ended = sum(run['state'] in TERMINAL for run in runs)
        self.daily.append(dict(
            trading_date=self.day, seconds=elapsed, between_sessions_seconds=now - (self.window_end or now),
            ticks=self.ticks, fills=self.fills,
            seconds_per_10k=elapsed * 10000 / self.ticks if self.ticks else None,
            terminal_runs=ended, active_runs=len(runs) - ended,
            orders_total=host.cache.orders_total_count(), open_orders=len(host.cache.orders_open()),
            inflight_orders=len(host.cache.orders_inflight()),
            cost_fills=sum(map(len, host._stream_cost_fills.values())),
            checkpoints=sum(map(len, host._backtest_position_checkpoints.values())),
            active_symbols=len(stream.execution_symbols()) if stream else None,
            pending_peak_to_date=stream.max_batch_rows if stream else None,
            polls_to_date=stream.polls if stream else None,
            prefetch_wait_to_date=stream.wait_seconds if stream else None,
            supplement_queries_to_date=stream.supplement_queries if stream else None,
            order_buffer=list.__len__(host.order_events), **memory(),
            **{key + '_to_date': value for key, value in self.sql.items()},
        ))
        self.day = None

    def save(self, stream):
        pd.DataFrame(self.daily).to_csv(self.root / 'daily_replay_metrics.csv', index=False)
        data = dict(phases=self.phases, **memory(), **self.sql,
                    total_seconds=perf_counter() - self.started)
        if stream and stream.diagnostics:
            data.update(partition_seconds=stream.diagnostics.flush_seconds,
                        partition_bytes=sum(file.stat().st_size for file in stream.diagnostics.path.rglob('*')
                                            if file.is_file()))
        (self.root / 'replay_metrics.json').write_text(json.dumps(data, indent=2))
