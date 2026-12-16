from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd

from strategies.model_target_planners.risk_manager import RiskManagerModelTargetPlanner
from strategies.replanning import planning_json


def write_line(handle, value):
    handle.write(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str, allow_nan=False) + '\n')


def input_digest(bundle, bars, daily_stock_data, quality):
    def encode(value):
        if isinstance(value, set):
            return sorted(value)
        return str(value)

    data = dict(bundle=planning_json(bundle), daily=planning_json(daily_stock_data),
                bars={code: [type(bar).to_dict(bar) for bar in rows] for code, rows in bars.items()},
                coverage=[row['coverage_hash'] for row in quality.rows.values()])
    return hashlib.sha256(json.dumps(data, sort_keys=True, default=encode).encode()).hexdigest()


def record_input_digest(root, digest, source=None):
    if source is not None and (Path(source) / 'inputs.sha256').read_text().strip() != digest:
        raise ValueError('Historical input digest differs from recorded replay')
    with (Path(root) / 'inputs.sha256').open('x') as output:
        output.write(digest + '\n')


class RecordedOptimizer(RiskManagerModelTargetPlanner):
    def __init__(self, planner, root, source=None):
        if planner.mode != 'backtest':
            raise ValueError('Optimizer recording is backtest-only')
        super().__init__(planner.base_url, planner.risk_model_id, planner.alpha_model_id, planner.mode,
                         log=planner.log, timeout_secs=planner.timeout_secs)
        self.root = Path(root)
        self.expected = None if source is None else iter((Path(source) / 'optimizer.jsonl').read_text().splitlines())
        self.output = (self.root / 'optimizer.jsonl').open('x')
        self.count = 0
        self.failure = None

    def _request_id(self, request):
        return super()._request_id(request) if self.expected is None else self.current['request_id']

    def plan(self, request):
        if self.failure:
            raise ValueError(self.failure)
        if self.expected is not None and (request.candidates or request.current_holdings):
            line = next(self.expected, None)
            if line is None:
                self.failure = f'Unexpected optimizer request #{self.count + 1}'
                raise ValueError(self.failure)
            self.current = json.loads(line)
        return super().plan(request)

    def _post_json(self, payload):
        self.count += 1
        request = dict(payload)
        request_id = request.pop('request_id')
        if self.expected is None:
            try:
                response = super()._post_json(payload)
            except Exception as exc:
                self.failure = f'Optimizer #{self.count}: {type(exc).__name__}'
                raise
        else:
            if request != self.current['request']:
                self.failure = f"Optimizer request #{self.count} differs on {request['trade_date']}"
                (self.root / 'request_mismatch.json').write_text(json.dumps(
                    dict(expected=self.current['request'], actual=request), indent=2))
                raise ValueError(self.failure)
            response = self.current['response']
        write_line(self.output, dict(request_id=request_id, request=request, response=response))
        self.output.flush()
        if not response.get('success'):
            self.failure = f'Optimizer #{self.count} unsuccessful'
        return response

    def verify(self):
        if self.failure:
            raise ValueError(self.failure)
        if self.expected is not None and next(self.expected, None) is not None:
            raise ValueError('Missing optimizer request during replay')


class ReplayAudit:
    def __init__(self, host, root, source=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.host = host
        self.optimizer = RecordedOptimizer(host._target_planner, self.root, source)
        host._target_planner = self.optimizer
        self.sink = (self.root / 'audit.jsonl').open('x')
        self.failure = None
        host.orchestration.set_task_audit_sink(self.tasks)

    def record(self, kind, stamp, payload):
        try:
            day = pd.Timestamp(stamp, unit='ns', tz='UTC').tz_convert('Asia/Shanghai').date()
            write_line(self.sink, dict(kind=kind, date=str(day), time_ns=stamp, data=planning_json(payload)))
        except Exception as exc:
            self.failure = exc
            raise

    def tasks(self, records):
        for record, version in records:
            self.record('task', record.now_ns, dict(record=record, version=version))

    def finish(self, portfolio, positions):
        self.optimizer.verify()
        if self.failure:
            raise self.failure
        orders = sorted(self.host.cache.orders(), key=lambda order: (order.ts_init, str(order.client_order_id)))
        for order in orders:
            for event in order.events:
                fields = type(event).to_dict(event)
                for key in ('event_id', 'position_id', 'venue_order_id', 'trade_id'):
                    fields.pop(key, None)
                self.record('order', event.ts_event, fields)
        for event in self.host._auction_replay_module.expiration_events:
            self.record('session', event['time_ns'], event)
        for frame in (portfolio, positions):
            for row in frame.to_dict('records'):
                self.record('portfolio', pd.Timestamp(row['date'], tz='Asia/Shanghai').value, row)
        self.sink.flush()

    def close(self):
        self.optimizer.output.close()
        self.sink.close()
