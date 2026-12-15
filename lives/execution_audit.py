"""Best-effort execution review records, isolated from order persistence."""
from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import re
from itertools import islice
from threading import Condition, Thread
from time import monotonic
from uuid import uuid4
from zoneinfo import ZoneInfo

from backtests.result_writers.live_records import LiveOrderDecisionRecord, LiveOrderEventRecord
from lives.persistence_timing import PersistenceTiming
from strategies.execution_audit import OrderAuditObservation
from task_orchestration.models import ActionRecord


@dataclass(frozen=True)
class TaskObservation:
    action: ActionRecord
    target_version: str | None


AuditObservation = TaskObservation | OrderAuditObservation | LiveOrderEventRecord
_COUNTER_AMOUNTS = re.compile(
    r"\b(p_enable_balance|p_business_frozen_balance)\s*=\s*(-?\d+(?:\.\d+)?)"
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class ExecutionAuditWriter:
    """A bounded FIFO using its own database pool. Producers never wait for space."""

    def __init__(self, writer, *, account_id: str, trader_id: str, instance_id: str,
                 timezone_name: str, logger, capacity: int = 4096) -> None:
        if capacity <= 0:
            raise ValueError("execution audit capacity must be positive")
        self._writer = writer
        self._account_id = account_id
        self._trader_id = trader_id
        self._instance_id = instance_id
        self._timezone = ZoneInfo(timezone_name)
        self._logger = logger
        self._capacity = capacity
        self._ready = Condition()
        self._queue: deque[tuple[float, AuditObservation]] = deque()
        self._in_flight_since: float | None = None
        self._running = False
        self._thread: Thread | None = None
        self._stop_at: float | None = None
        self._failed_attempts = 0
        self._dropped_count = 0
        self._reported_drops = 0
        self._last_warning = float("-inf")
        self._timing = PersistenceTiming()
        self._order_states: OrderedDict[tuple, tuple] = OrderedDict()

    def start(self) -> None:
        with self._ready:
            if self._thread is not None or self._stop_at is not None:
                return
            thread = Thread(target=self._run, name="qapp-execution-audit", daemon=True)
            thread.start()
            self._thread = thread
            self._running = True

    def submit_tasks(self, records: list[tuple[ActionRecord, str | None]]) -> None:
        self._enqueue([TaskObservation(action, version) for action, version in records])

    def submit(self, observation: AuditObservation) -> None:
        self._enqueue((observation,))

    def submit_orders(self, observations: list[OrderAuditObservation]) -> None:
        self._enqueue(observations)

    def _enqueue(self, observations: Sequence[AuditObservation]) -> None:
        with self._ready:
            if not self._running or self._stop_at is not None:
                return
            pending = len(self._queue) + (self._in_flight_since is not None)
            accepted = min(len(observations), self._capacity - pending)
            self._dropped_count += len(observations) - accepted
            if not accepted:
                return
            enqueued_at = monotonic()
            self._queue.extend((enqueued_at, observation) for observation in islice(observations, accepted))
            self._ready.notify()

    def stop(self, timeout: float = 2.0) -> None:
        with self._ready:
            if self._stop_at is not None:
                return
            self._stop_at = monotonic() + timeout
            thread = self._thread
            self._ready.notify()
        if thread is None:
            self._writer.close()
            return
        thread.join(timeout)
        if not thread.is_alive():
            return
        with self._ready:
            discarded = len(self._queue)
            self._dropped_count += discarded
            self._queue.clear()
            in_flight = self._in_flight_since is not None
            total = self._dropped_count
            if discarded or in_flight:
                self._reported_drops = total
        if discarded or in_flight:
            in_flight_status = "outcome unknown" if in_flight else "none"
            self._logger.warning(
                f"execution audit shutdown timed out: discarded_queued={discarded}, "
                f"total_dropped={total}, in_flight={in_flight_status}"
            )

    def metrics(self) -> dict:
        with self._ready:
            oldest = self._in_flight_since
            if oldest is None and self._queue:
                oldest = self._queue[0][0]
            status = {
                "pending_count": len(self._queue) + (self._in_flight_since is not None),
                "oldest_age_secs": monotonic() - oldest if oldest is not None else 0.0,
                "failed_attempts": self._failed_attempts,
                "dropped_count": self._dropped_count,
                "running": self._running,
            }
        return {**status, "timing": self._timing.snapshot()}

    def _run(self) -> None:
        try:
            while True:
                with self._ready:
                    self._ready.wait_for(lambda: self._queue or self._stop_at is not None)
                    if not self._queue or (self._stop_at is not None and monotonic() >= self._stop_at):
                        break
                    enqueued_at, observation = self._queue.popleft()
                    self._in_flight_since = enqueued_at
                dropped = False
                try:
                    record = self._materialize(observation)
                    if record is not None:
                        self._timing.observe("queue", enqueued_at)
                        if self._persist(record):
                            self._timing.observe("end_to_end", enqueued_at)
                        else:
                            if isinstance(observation, OrderAuditObservation):
                                self._order_states.pop(self._order_key(observation), None)
                            dropped = True
                except Exception:
                    dropped = True
                    self._warn("execution audit could not materialize a record")
                finally:
                    with self._ready:
                        self._dropped_count += dropped
                        self._in_flight_since = None
                self._warn_about_drops()
        finally:
            with self._ready:
                self._running = False
                self._dropped_count += len(self._queue)
                self._queue.clear()
            self._warn_about_drops(force=True)
            self._writer.close()

    def _warn(self, message: str) -> None:
        now = monotonic()
        if now - self._last_warning >= 30.0:
            self._logger.warning(message)
            self._last_warning = now

    def _warn_about_drops(self, *, force: bool = False) -> None:
        with self._ready:
            dropped = self._dropped_count
            now = monotonic()
            if dropped <= self._reported_drops or (not force and now - self._last_warning < 30.0):
                return
            self._reported_drops = dropped
            self._last_warning = now
        self._logger.warning(f"execution audit records dropped: total={dropped}")

    def _persist(self, record: dict | LiveOrderDecisionRecord) -> bool:
        for wait in (0.1, 0.2, None):
            with self._ready:
                started = monotonic()
                if self._stop_at is not None and started >= self._stop_at:
                    return False
            try:
                if isinstance(record, LiveOrderDecisionRecord):
                    self._writer.write_order_decision(replace(record, persisted_at=self._now()))
                else:
                    self._writer.write_task_action(record)
            except Exception as exc:
                self._timing.observe("database_failure", started)
                with self._ready:
                    self._failed_attempts += 1
                self._warn(f"execution audit write failed: {type(exc).__name__}")
                if wait is None:
                    return False
                with self._ready:
                    if self._stop_at is not None:
                        if monotonic() + wait >= self._stop_at:
                            return False
                    self._ready.wait_for(lambda: self._stop_at is not None, timeout=wait)
            else:
                self._timing.observe("database_success", started)
                return True
        return False

    def _local_time(self, ns: int) -> datetime:
        seconds, remainder = divmod(ns, 1_000_000_000)
        return datetime.fromtimestamp(seconds, self._timezone).replace(
            microsecond=remainder // 1_000, tzinfo=None,
        )

    def _now(self) -> datetime:
        return datetime.now(self._timezone).replace(tzinfo=None)

    def _materialize(self, observation: AuditObservation) -> dict | LiveOrderDecisionRecord | None:
        if isinstance(observation, TaskObservation):
            action = observation.action
            return {
                "trade_date": self._local_time(action.now_ns).date(),
                "account_id": self._account_id,
                "trader_id": self._trader_id,
                "instance_id": self._instance_id,
                "sequence": action.sequence,
                "action_ns": action.now_ns,
                "task_id": action.task_id,
                "run_id": action.run_id,
                "action": action.action,
                "reason": action.reason,
                "target_version": observation.target_version,
                "evidence": action.evidence,
            }
        if isinstance(observation, LiveOrderEventRecord):
            return self._rejection(observation)
        return self._order_observation(observation)

    @staticmethod
    def _order_key(observation: OrderAuditObservation) -> tuple:
        return (observation.trading_date, observation.target_version, observation.phase,
                observation.context["instrument_id"], observation.side)

    def _order_observation(self, observation: OrderAuditObservation) -> LiveOrderDecisionRecord | None:
        values = observation.context
        instrument_id = values["instrument_id"]
        key = self._order_key(observation)
        requested = values.get("audit_requested_qty", abs(values["delta_qty"]))
        slices = values.get("audit_allocated_slices", ())
        status = observation.status
        if status == "submitted":
            if observation.phase != "auction" or not slices or sum(slices) >= requested:
                self._order_states.pop(key, None)
                return None
            status = "partial"
            reason = values["auction_allocation_reason"]
        else:
            reason = observation.reason
        allocated = sum(slices) if status == "partial" else 0
        fingerprint = (status, reason, requested, allocated)
        if self._order_states.get(key) == fingerprint:
            return None
        self._order_states[key] = fingerprint
        self._order_states.move_to_end(key)
        if len(self._order_states) > self._capacity:
            self._order_states.popitem(last=False)
        context = {
            key: values[key] for key in (
                "auction_budget", "auction_side_budget_remaining", "auction_allocated_notional",
                "auction_estimated_commission", "auction_allocation_reason", "auction_tail_notional",
                "available_cash_at_defer", "available_cash_before_candidate", "reserved_buy_cash",
                "slice_estimated_cost", "slice_quantity", "free_cash_initial", "cash_buffer_percent",
            ) if key in values
        }
        context.update(phase=observation.phase, requested_qty=requested, allocated_qty=allocated,
                       remaining_qty=requested - allocated, instance_id=self._instance_id)
        if observation.convergence_id is not None:
            context["execution_timing"] = {"convergence_id": observation.convergence_id}
        return LiveOrderDecisionRecord(
            trade_date=observation.trading_date,
            account_id=self._account_id,
            trader_id=self._trader_id,
            decision_id=uuid4().hex,
            intent_id=values["intent_id"],
            decision_type="AUCTION_PARTIAL_ALLOCATION" if status == "partial" else "SUBMISSION_BLOCKED",
            decision_status=status,
            reason_code=reason or "allocation_unavailable",
            instrument_id=instrument_id,
            stock_code=instrument_id.rsplit(".", 1)[0],
            side=observation.side,
            signal_date=observation.signal_date,
            target_version=observation.target_version,
            target_qty=int(values["target_qty"]),
            current_qty=int(values["current_qty"]),
            delta_qty=int(values["delta_qty"]),
            decision_time=self._local_time(observation.time_ns),
            decision_ns=observation.time_ns,
            persisted_at=self._now(),
            context=context,
        )

    def _rejection(self, event: LiveOrderEventRecord) -> LiveOrderDecisionRecord | None:
        reason = event.reason or ""
        if event.event_type != "OrderRejected" or "260200" not in reason:
            return None
        amounts = dict(_COUNTER_AMOUNTS.findall(reason))
        decision_ns = event.local_event_ns
        if not decision_ns:
            received = event.local_received_time.replace(tzinfo=self._timezone)
            elapsed = received.astimezone(timezone.utc) - _EPOCH
            decision_ns = (elapsed // timedelta(microseconds=1)) * 1_000
        return LiveOrderDecisionRecord(
            trade_date=event.trade_date, account_id=event.account_id, trader_id=event.trader_id,
            decision_id=f"counter-{event.event_id}", intent_id=event.client_order_id,
            client_order_id=event.client_order_id, decision_type="BROKER_REJECTION",
            decision_status="rejected", reason_code="260200",
            instrument_id=event.instrument_id, stock_code=event.stock_code, side=event.side,
            signal_date=event.signal_date, target_version=event.target_version,
            order_qty=event.quantity, order_price=event.limit_price,
            decision_time=self._local_time(decision_ns),
            decision_ns=decision_ns,
            persisted_at=self._now(),
            context={"reason": reason, "instance_id": self._instance_id,
                     **{name: Decimal(value) for name, value in amounts.items()}},
        )
