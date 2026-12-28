from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time
from uuid import uuid4

from strategies.cancellation import A_SHARE_CANCEL_WINDOWS, parse_cancel_windows


@dataclass
class ActiveExecutionSession:
    session_id: str | None = None
    trading_date: date | None = None
    pause_generation: int = 0
    started_at: str | None = None
    stop_requested_at: str | None = None
    finished_at: str | None = None
    run_id: str | None = None
    status: str = "inactive"
    reason: str = ""
    stop_reason: str = ""

    @property
    def enabled(self):
        return self.started_at is not None and self.stop_requested_at is None

    @property
    def stopping(self):
        return self.stop_requested_at is not None and self.finished_at is None


class ActiveExecution:
    def __init__(self, bridge):
        self.bridge = bridge
        self.host = bridge.host
        self.session = ActiveExecutionSession()
        self.last_command = None

    def _has_remaining_window(self, now):
        config = self.host.config
        end = min(time(15), self.host._configured_stop_time() or time(15))
        ranges = [(now.time(), end)]
        for windows in (self.host._trading_window_ranges(config.trading_windows),
                        self.host._trading_window_ranges(config.exchange_trading_windows),
                        parse_cancel_windows(A_SHARE_CANCEL_WINDOWS), parse_cancel_windows(config.cancel_windows),
                        parse_cancel_windows(config.exchange_cancel_windows)):
            ranges = [(max(start, lower), min(stop, upper)) for start, stop in ranges
                      for lower, upper in windows if max(start, lower) < min(stop, upper)]
        return bool(ranges)

    def start(self, pause_generation, requested_date):
        host, engine = self.host, self.bridge.engine
        now = self.bridge.local_now()
        if requested_date != now.date():
            raise ValueError("主动执行请求已跨日，请重新开启")
        if self.session.stopping:
            raise ValueError("正在结束主动执行，请等待撤单清理完成")
        paused, generation = host.trading_controller.pause_snapshot()
        if paused or pause_generation != generation:
            raise ValueError("交易已暂停，请恢复后重新开启")
        if engine.lifecycle != "ready" or engine.paused:
            raise ValueError("调度器尚未就绪或已暂停")
        normal = engine.snapshot()["tasks"]["normal_execution"]
        if not normal["enabled"]:
            raise ValueError("正常执行任务已停用")
        if now.date() not in host._trading_dates or not self._has_remaining_window(now):
            raise ValueError("当日没有剩余的主动执行时段")
        if not self.session.enabled:
            self.session = ActiveExecutionSession(uuid4().hex, now.date(), pause_generation,
                                                  now.isoformat(), status="waiting")
            engine.min_execution_priority = normal["priority"]
            self._event("start", "operator")
            engine.reevaluate()
        return self.session.session_id

    def _event(self, action, reason):
        session = self.session
        self.bridge.engine.record_event("normal_execution", session.run_id, f"active_execution_{action}",
                                        reason, {"session_id": session.session_id,
                                                 "target_version": self.host._target_version})

    @staticmethod
    def _normal_run(snapshot):
        return next((run for run in reversed(snapshot["runs"]) if run["task_id"] == "normal_execution"
                     and run["phase"] != "terminal"), None)

    def stop(self, session_id, reason="operator"):
        session = self.session
        if not session_id or session.session_id != session_id:
            raise ValueError("主动执行会话已变化，请刷新后重试")
        if not session.enabled:
            return session_id
        session.stop_requested_at = self.bridge.local_now().isoformat()
        session.stop_reason = reason
        session.status = "stopping"
        run = self._normal_run(self.bridge.engine.snapshot())
        session.run_id = run["run_id"] if run else None
        self._event("expired" if reason == "expired" else "stop", reason)
        if run:
            self.bridge.engine.cancel(session.run_id)
            self._event("cleanup_started", reason)
        return session_id

    def check_expiry(self):
        session = self.session
        if not session.enabled:
            return
        now = self.bridge.local_now()
        paused, generation = self.host.trading_controller.pause_snapshot()
        if paused or session.pause_generation != generation:
            self.stop(session.session_id, "trading_paused")
        elif session.trading_date != now.date() or now.time() >= time(15):
            self.stop(session.session_id, "expired")

    def window_open(self, ts_event=None):
        host, session = self.host, self.session
        if not session.enabled or session.trading_date != host._clock_date():
            return False
        paused, generation = host.trading_controller.pause_snapshot()
        if paused or session.pause_generation != generation:
            return False
        stamp = ts_event or host._last_market_data_ts_event
        return (not host._stop_time_reached() and host._within_cancel_window(stamp)
                and host._within_trading_window(stamp))

    def has_formal_target(self, *, allow_correction=False):
        host = self.host
        plan = host.trading_state.formal_model
        if plan is None or plan.trading_date != self.session.trading_date:
            return False
        if allow_correction and self.bridge.engine.owner_task() == "exposure_correction":
            return True
        return (host._target_date == plan.trading_date
                and host.trading_state.planned_models.get(host._target_version) is plan)

    def source(self, *, allow_correction=False):
        if self.session.stopping:
            return None
        scheduled = self.host._within_execution_window()
        if self.window_open() and self.has_formal_target(allow_correction=allow_correction):
            return "both" if scheduled else "active"
        return "scheduled" if scheduled else None

    def _status(self, snapshot, run, execution):
        if self.session.stopping:
            if not run:
                return "inactive", self.session.stop_reason
            result = run["cleanup_result"] or {}
            reason = result.get("reason", run["reason"])
            blocked = (reason in {"cleanup_reconciliation_disabled", "cancellation_requires_reconciliation",
                                  "reconciliation_failed", "reconciliation_retry_wait", "external_orders_in_account",
                                  "cancellation_window_closed"} or ": " in reason
                       or result.get("evidence", {}).get("manual_intervention_required"))
            return "cleanup_blocked" if blocked else "stopping", reason
        if snapshot["paused"]:
            return "waiting", "scheduler_paused"
        owner = self.bridge.engine.owner_task()
        if owner and owner not in {"normal_execution", "exposure_correction"}:
            return "preempted", owner
        if run:
            if run["phase"] == "executing" and run["state"] == "running":
                return "running", run["reason"]
            return "waiting", run["reason"] or "handoff"
        if not self.has_formal_target(allow_correction=True):
            return "waiting", "no_formal_target"
        if not self.window_open():
            return "waiting", "outside_active_window"
        if execution.get("complete") and self.has_formal_target():
            return "satisfied", "target_achieved"
        return "waiting", "handoff"

    def update(self, snapshot, execution):
        session = self.session
        if not session.enabled and not session.stopping:
            return
        run = self._normal_run(snapshot)
        if run:
            session.run_id = run["run_id"]
        previous = session.status
        session.status, session.reason = self._status(snapshot, run, execution)
        if session.status == "inactive":
            session.finished_at = self.bridge.local_now().isoformat()
            self.bridge.engine.min_execution_priority = None
            self._event("cleanup_completed", session.reason)
            self.bridge.engine.reevaluate()
        elif session.status != previous:
            if session.status in {"preempted", "cleanup_blocked"}:
                self._event(session.status, session.reason)
            elif previous == "preempted":
                self._event("resumed", session.reason)
        if not run:
            session.run_id = None

    def snapshot(self, execution):
        session = self.session
        return {"session_id": session.session_id, "enabled": session.enabled,
                "trading_date": session.trading_date.isoformat() if session.trading_date else None,
                "started_at": session.started_at, "stop_requested_at": session.stop_requested_at,
                "finished_at": session.finished_at, "status": session.status, "reason": session.reason,
                "execution_source": self.source() if self.bridge.started else None,
                "execution_windows": self.host.config.execution_windows, "run_id": session.run_id,
                "owner_task": self.bridge.engine.owner_task(), "target_version": execution.get("version"),
                "pending_orders": execution.get("pending_orders"), "last_command": self.last_command}
