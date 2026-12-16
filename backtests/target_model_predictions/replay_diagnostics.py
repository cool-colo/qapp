from __future__ import annotations

import json
from pathlib import Path
from time import perf_counter

import pandas as pd


class ReplayEventBuffer(list):
    """Keep daily events in memory while preserving the strategy's ID suffixes."""

    def __init__(self):
        super().__init__()
        self.written = 0

    def __len__(self):
        return self.written + super().__len__()

    def discard_written(self):
        self.written += super().__len__()
        self.clear()


class ReplayDiagnostics:
    """Partition the high-volume strategy traces without changing live persistence."""

    def __init__(self, root, host, format_frame, frame_builders):
        from tempfile import mkdtemp
        import sqlite3

        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        self.path = Path(mkdtemp(prefix="tick-partitions-", dir=root))
        self.host = host
        self.format_frame = format_frame
        self.frame_builders = frame_builders
        self.buffers = {field: ReplayEventBuffer() for field in frame_builders}
        self._connection = sqlite3.connect(self.path / "order_submissions.sqlite")
        self._connection.execute("CREATE TABLE orders (id TEXT PRIMARY KEY, extra TEXT NOT NULL)")
        self.day = None
        self.flush_seconds = 0.0
        self._fills = []
        for field, buffer in self.buffers.items():
            setattr(host, field, buffer)

    def archive_attempt(self, attempt, plan):
        file = self.path / attempt.trading_date.isoformat() / "planning_attempts.jsonl"
        file.parent.mkdir(exist_ok=True)
        with file.open("a") as sink:
            sink.write(json.dumps(attempt.payload(plan), ensure_ascii=False, default=str) + "\n")

    def start_day(self, day):
        if self.day is not None and self.day != day:
            self.flush()
        self.day = day

    def capture_fill(self, event):
        self._fills.append(type(event).to_dict(event))

    def flush(self):
        from dataclasses import asdict

        if self.day is None:
            return
        started = perf_counter()
        folder = self.path / self.day.isoformat()
        folder.mkdir(exist_ok=True)
        current_orders = self.host.order_events
        with self._connection:
            self._connection.executemany(
                "INSERT OR IGNORE INTO orders VALUES (?, ?)",
                ((order.order_id, json.dumps(order.extra, default=str)) for order in current_orders
                 if order.status == "submitted" and order.order_id),
            )
        for field, (report, builder) in self.frame_builders.items():
            frame = builder(self.host)
            if not frame.empty:
                self.format_frame(frame).to_csv(folder / f"{report}.csv", index=False)
            self.buffers[field].discard_written()
        if self._fills:
            fills = pd.DataFrame(self._fills).set_index("client_order_id").sort_index()
            for field in ("ts_event", "ts_init"):
                fills[field] = pd.to_datetime(fills[field], unit="ns", utc=True)
            fills.drop(columns="type").to_csv(folder / "fills.csv")
            self._fills.clear()
        records = self.host.orchestration.engine.records
        from itertools import groupby
        def action_day(record):
            return pd.Timestamp(record.now_ns, unit="ns", tz="UTC").tz_convert("Asia/Shanghai").date().isoformat()
        for day, group in groupby(records, action_day):
            action_folder = self.path / day
            action_folder.mkdir(exist_ok=True)
            with (action_folder / "task_actions.jsonl").open("a") as sink:
                for record in group:
                    sink.write(json.dumps(asdict(record), ensure_ascii=False, default=str) + "\n")
        records.clear()
        self.flush_seconds += perf_counter() - started
        self.day = None

    def order(self, order_id):
        from types import SimpleNamespace
        row = self._connection.execute("SELECT extra FROM orders WHERE id=?", (order_id,)).fetchone()
        return None if row is None else SimpleNamespace(extra=json.loads(row[0]))

    def actions(self, trading_date):
        from types import SimpleNamespace
        path = self.path / trading_date / "task_actions.jsonl"
        if not path.exists():
            return []
        with path.open() as handle:
            return [SimpleNamespace(**json.loads(line)) for line in handle]

    def export(self, report_dir):
        import csv
        for report, _ in self.frame_builders.values():
            parts = sorted(self.path.glob(f"*/{report}.csv"))
            if not parts:
                continue
            with (Path(report_dir) / f"{report}.csv").open("w", newline="") as handle:
                writer = csv.writer(handle)
                index = 0
                for part in parts:
                    with part.open(newline="") as source:
                        reader = csv.reader(source)
                        header = next(reader)
                        if index == 0:
                            writer.writerow(["", *header])
                        for row in reader:
                            writer.writerow([index, *row])
                            index += 1

    def close(self):
        self._connection.close()
