from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd

from backtests.data_providers.ricequant_ticks import receive_windows


class DailyQuality:
    def __init__(self, report_dir):
        self.root = Path(report_dir) if report_dir else None
        self.rows = {}
        self.coverage = {}
        self.suspended = {}

    def check(self, day, candidates, suspended, rows, delay_ns=0):
        raw = {row['symbol'] for row in rows}
        usable = {row['symbol'] for row in rows if int(row['usable_count'])}
        self.coverage[day] = raw, usable
        self.suspended[day] = suspended
        missing = candidates - usable
        errors = []
        if candidates - suspended and not raw.intersection(candidates - suspended):
            errors.append('missing entire candidate session')
        for row in rows:
            for key, limit in [('duplicates', 0), ('auctions', 1), ('invalid', 0)]:
                if int(row[key]) > limit:
                    errors.append(f"{row['symbol']} {key}={row[key]}")

        def boundary(key, select):
            stamps = [int(row[key]) for row in rows if int(row['usable_count'])]
            if stamps:
                return pd.Timestamp(select(stamps) + delay_ns, tz='UTC').tz_convert('Asia/Shanghai').isoformat()

        self.rows[day] = dict(
            trading_date=day, candidate_count=len(candidates), candidate_snapshot_count=len(candidates & usable),
            held_count=None, held_with_data_count=None, missing_held_count=None,
            auction_result_count=sum(int(row['auctions']) for row in rows),
            tick_count=sum(int(row['usable_count']) for row in rows),
            **{key: sum(int(row[key]) for row in rows) for key in (
                'raw_count', 'valuation_count', 'two_sided_count', 'bid_only_count',
                'ask_only_count', 'price_only_count')},
            first_tick_time=boundary('first_ns', min), last_tick_time=boundary('last_ns', max),
            missing_candidate_count=len(missing), suspended=','.join(sorted(missing & suspended)),
            no_usable_quote=','.join(sorted((missing & raw) - suspended)),
            missing_raw=','.join(sorted(missing - raw - suspended)), planning_status='preflight',
            data_quality='error' if errors else 'partial' if missing - suspended else 'ok',
            error='; '.join(errors),
        )
        if errors:
            self.save()
            raise ValueError(f"Tick quality {day}: {'; '.join(errors)}")

    def enter(self, day, held):
        raw, usable = self.coverage[day]
        unexplained = held - raw - self.suspended[day]
        row = self.rows[day]
        row.update(held_count=len(held), held_with_data_count=len(held & usable),
                   missing_held_count=len(held - usable), missing_held=','.join(sorted(held - usable)),
                   planning_status='not_triggered')
        if unexplained:
            row.update(data_quality='error', error=f'Missing held ticks: {sorted(unexplained)}')
            self.save()
            raise ValueError(f"Tick quality {day}: {row['error']}")

    def save(self):
        if self.root:
            self.root.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(self.rows.values()).to_csv(self.root / 'daily_data_quality.csv', index=False)


def check_sessions(provider, bundle, symbols, window, report_dir):
    quality = DailyQuality(report_dir)
    universe = {signal.stock_code for signals in bundle.signals_by_date.values() for signal in signals} & symbols
    for index, day in enumerate(bundle.trading_dates):
        if not window.start_date <= day <= window.end_date:
            continue
        lower, upper = window.bounds_for_date(day)
        if not any(receive_windows(lower, upper, provider.delay_ns)):
            continue
        if not index:
            raise ValueError(f'No previous trading date for {day}')
        signals = bundle.signals_by_date.get(bundle.trading_dates[index - 1], ())
        candidates = {signal.stock_code for signal in signals} & symbols
        rows = provider.coverage(start=str(lower), end=str(upper), symbols=universe)
        quality.check(day, candidates, bundle.suspended_by_date.get(day, set()), rows, provider.delay_ns)
        quality.rows[day]['coverage_hash'] = hashlib.sha256(json.dumps(
            sorted(rows, key=lambda row: row['symbol']), sort_keys=True).encode()).hexdigest()
    quality.save()
    if not any(row['tick_count'] for row in quality.rows.values()):
        raise ValueError('No usable ricequant_stock_tick data in requested time range/universe')
    return quality
