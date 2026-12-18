from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from threading import Event
from unittest.mock import MagicMock

from lives.monitoring import PersistenceCollector
from lives.status_server import LiveStatusServer
from backtests.result_writers.live_writer import LiveSnapshotWriter
from lives.execution_audit import ExecutionAuditWriter
from lives.order_event_persistence import AsyncOrderEventWriter
from strategies.execution_audit import OrderAuditObservation
from task_orchestration.models import ActionRecord
from tests import test_auction_cleanup_policy as cleanup_replay
from tests.test_opening_auction import replay_fixture, timestamp
from tests.test_order_event_persistence import _bundle


def _audit(writer, *, capacity=4096):
    return ExecutionAuditWriter(writer, account_id="ACC", trader_id="TEST-001",
                                instance_id="process-1", timezone_name="Asia/Shanghai",
                                logger=MagicMock(), capacity=capacity)


def _task(sequence=1):
    return ActionRecord(sequence, timestamp("2026-07-08 14:56:00"), "WAITING_CLEANUP",
                        "normal_execution", "run-7", "cancellation_window_closed",
                        {"pending_orders": ["order-1"]})


def _observation(status="skipped", allocated=()):
    return OrderAuditObservation(
        date(2026, 7, 8), timestamp("2026-07-08 09:24:59"), "plan-1", date(2026, 7, 7),
        "auction", "buy", status, "no_affordable_participation_order",
        {"instrument_id": "002404.SZ.BIGQMT", "intent_id": "I-1", "target_qty": 500,
         "current_qty": 0, "delta_qty": 500, "audit_allocated_slices": allocated,
         "auction_allocation_reason": "budget_partial", "auction_side_budget_remaining": 3500},
    )


def test_audit_archives_cleanup_budget_partial_and_counter_rejection():
    writer = MagicMock()
    audit = _audit(writer)
    rejection = replace(
        _bundle("E-1").event_record, event_type="OrderRejected",
        reason="[260200][p_enable_balance=297497.86,p_business_frozen_balance=298317.59]",
    )
    audit.start()
    try:
        audit.submit_tasks([(_task(), "plan-1")])
        audit.submit(_observation())
        audit.submit(_observation())
        audit.submit(_observation("submitted", (300,)))
        audit.submit(_observation("submitted", (500,)))
        audit.submit(_observation())
        audit.submit(rejection)
    finally:
        audit.stop()

    row = writer.write_task_action.call_args.args[0]
    assert (row["instance_id"], row["sequence"], row["run_id"]) == ("process-1", 1, "run-7")
    assert row["reason"] == "cancellation_window_closed"
    assert row["evidence"]["pending_orders"] == ["order-1"]
    decisions = [call.args[0] for call in writer.write_order_decision.call_args_list]
    assert [d.decision_type for d in decisions] == [
        "SUBMISSION_BLOCKED", "AUCTION_PARTIAL_ALLOCATION", "SUBMISSION_BLOCKED", "BROKER_REJECTION",
    ]
    assert decisions[0].client_order_id is None
    assert decisions[0].reason_code == "no_affordable_participation_order"
    assert decisions[1].context["remaining_qty"] == 200
    assert decisions[3].context["p_enable_balance"] == Decimal("297497.86")
    assert decisions[3].context["p_business_frozen_balance"] == Decimal("298317.59")


def test_audit_preserves_counter_rejection_without_amounts_and_aligns_timestamps():
    writer = MagicMock()
    audit = _audit(writer)
    reason = "[COUNTER] [260200][可用资金不足][fund_account=1]"
    event_ns = timestamp("2026-07-08 09:25:00.123456789")
    received_time = datetime(2026, 7, 8, 9, 25, 1, 654321)
    rejection = replace(
        _bundle("E-1").event_record, event_type="OrderRejected", reason=reason,
        local_event_ns=event_ns, local_received_time=received_time,
    )
    audit.start()
    try:
        audit.submit(rejection)
        audit.submit(replace(rejection, event_id="E-2", local_event_ns=None))
        audit.submit(replace(rejection, event_id="E-3", reason="another rejection"))
    finally:
        audit.stop()

    initialized, received = (call.args[0] for call in writer.write_order_decision.call_args_list)
    for decision in (initialized, received):
        assert decision.decision_type == "BROKER_REJECTION"
        assert decision.reason_code == "260200"
        assert decision.context == {"reason": reason, "instance_id": "process-1"}
    assert initialized.decision_ns == event_ns
    assert initialized.decision_time == datetime(2026, 7, 8, 9, 25, 0, 123456)
    assert received.decision_ns == timestamp("2026-07-08 09:25:01.654321")
    assert received.decision_time == received_time


def test_slow_full_audit_queue_leaves_primary_orders_writable():
    started, release = Event(), Event()
    audit_db, primary_db = MagicMock(), MagicMock()

    def slow_write(_):
        started.set()
        assert release.wait(2.0)

    audit_db.write_task_action.side_effect = slow_write
    audit = _audit(audit_db, capacity=1)
    primary = AsyncOrderEventWriter(primary_db)
    audit.start()
    primary.start()
    try:
        audit.submit_tasks([(_task(), "plan-1")])
        assert started.wait(1.0)
        audit.submit_tasks([(_task(2), "plan-1")])
        primary.submit(_bundle("primary-event"))
        assert primary.flush(1.0)
        assert audit.metrics()["pending_count"] == 1
        assert audit.metrics()["dropped_count"] == 1
        primary_db.write_realtime_order_event.assert_called_once()
    finally:
        release.set()
        audit.stop()
        primary.stop(1.0)

    timings = audit.metrics()["timing"]
    assert timings["database_success"]["count"] == 1
    assert timings["end_to_end"]["last_secs"] >= timings["database_success"]["last_secs"]
    assert timings["queue"]["count"] == 1


def test_audit_stop_timeout_reports_discarded_queue_before_in_flight_write_returns():
    started, release = Event(), Event()
    writer = MagicMock()

    def blocked_write(_):
        started.set()
        assert release.wait(5.0)

    writer.write_task_action.side_effect = blocked_write
    audit = _audit(writer)
    audit.start()
    try:
        audit.submit_tasks([(_task(1), "plan-1")])
        assert started.wait(1.0)
        audit.submit_tasks([(_task(2), "plan-1"), (_task(3), "plan-1")])

        audit.stop(timeout=0.01)

        assert audit.metrics()["dropped_count"] == 2
        assert audit.metrics()["pending_count"] == 1
        audit._logger.warning.assert_called_once_with(
            "execution audit shutdown timed out: discarded_queued=2, "
            "total_dropped=2, in_flight=outcome unknown"
        )
        writer.close.assert_not_called()
    finally:
        release.set()
        audit.stop()
        audit._thread.join(1.0)

    writer.write_task_action.assert_called_once()
    writer.close.assert_called_once()
    assert audit.metrics()["pending_count"] == 0
    assert audit.metrics()["dropped_count"] == 2
    assert audit.metrics()["timing"]["database_success"]["count"] == 1


def test_audit_retry_preserves_identity_and_separates_failure_time():
    writer = MagicMock()
    writer.write_order_decision.side_effect = [OSError("unavailable"), None]
    audit = _audit(writer)
    audit.start()
    audit.submit(_observation())
    audit.stop()
    first, second = (call.args[0] for call in writer.write_order_decision.call_args_list)
    assert first.decision_id == second.decision_id
    status = audit.metrics()
    assert status["failed_attempts"] == 1
    assert status["timing"]["database_failure"]["count"] == 1
    assert status["timing"]["database_success"]["count"] == 1
    assert status["timing"]["queue"]["count"] == 1


def test_dropped_decision_can_be_recorded_when_it_reoccurs():
    writer = MagicMock()
    writer.write_order_decision.side_effect = [OSError()] * 3 + [None]
    audit = _audit(writer)
    audit.start()
    audit.submit(_observation())
    audit.submit(_observation())
    audit.stop()

    assert writer.write_order_decision.call_count == 4
    assert audit.metrics()["dropped_count"] == 1
    assert audit.metrics()["timing"]["end_to_end"]["count"] == 1


def test_snapshot_writer_creates_task_action_table_on_startup():
    engine = MagicMock()
    cursor = engine.raw_connection.return_value.cursor.return_value
    LiveSnapshotWriter(engine=engine)

    statements = [call.args[0].strip() for call in cursor.execute.call_args_list]
    script = Path(__file__).resolve().parents[1] / "scripts" / "create_live_task_action.sql"
    assert script.read_text().strip().removesuffix(";") in statements


def test_task_action_insert_has_idempotent_key_and_json_evidence():
    connection = MagicMock()
    writer = LiveSnapshotWriter.for_testing(connection, commit=True)
    writer.write_task_action({"instance_id": "process-1", "sequence": 1, "evidence": {"orders": [1]}})

    sql, params = connection.cursor.return_value.execute.call_args.args
    assert "INSERT INTO `live_task_action`" in sql
    assert "ON DUPLICATE KEY UPDATE `sequence`" in sql
    assert params == ("process-1", 1, '{"orders": [1]}')
    connection.commit.assert_called_once_with()


def test_audit_does_not_change_replayed_orders_tasks_or_positions():
    def morning_rows(rows):
        return [replace(row, bid_price=row.bid_price + 0.20, ask_price=row.ask_price + 0.20)
                if row.kind == "quote" else row for row in cleanup_replay.AuctionCleanupPolicyTest.morning_rows(rows)]

    def run(audit_enabled):
        engine, strategy, _, _ = replay_fixture(
            continuous=True, final_results=False, starting_cash=12500, transform_rows=morning_rows,
        )
        order_audit = []
        task_audit = []
        if audit_enabled:
            strategy.set_execution_audit_sink(order_audit.extend)
            strategy.orchestration.set_task_audit_sink(task_audit.extend)
        try:
            engine.run()
            orders = [(str(o.instrument_id), o.side, str(o.quantity), str(o.price), o.status, o.ts_init,
                       str(o.filled_qty), tuple(type(event).__name__ for event in o.events))
                      for o in engine.cache.orders()]
            tasks = [(r.task_id, r.action, r.reason) for r in strategy.orchestration.engine.records]
            positions = [(str(p.instrument_id), str(p.quantity)) for p in engine.cache.positions_open()]
            return orders, tasks, positions, order_audit, task_audit
        finally:
            engine.dispose()

    baseline = run(False)
    audited = run(True)
    assert audited[:3] == baseline[:3]
    assert any("OrderCanceled" in order[-1] for order in audited[0])
    assert all(order[5] < timestamp("2026-07-08 09:25:00") for order in audited[0])
    assert audited[3] and audited[4]


def test_health_and_prometheus_expose_persistence_snapshots():
    from pytest import importorskip

    prometheus = importorskip("prometheus_client")

    def metrics():
        return {"execution_audit": {
            "pending_count": 4, "oldest_age_secs": 1.0, "failed_attempts": 2,
            "dropped_count": 1, "running": True,
            "timing": {"queue": {"count": 10, "sum_secs": 2, "last_secs": 0.1, "max_secs": 1.2}},
        }}

    node = MagicMock()
    node.health_status.return_value = {"is_running": True}
    status = LiveStatusServer(node, persistence_metrics=metrics)._build_status()
    assert status["persistence"] == metrics()
    registry = prometheus.CollectorRegistry()
    registry.register(PersistenceCollector("test", metrics))
    output = prometheus.generate_latest(registry).decode()
    assert 'qapp_persistence_dropped_count_total{account="test",writer="execution_audit"} 1.0' in output
    assert 'qapp_persistence_timing_count{account="test",stage="queue",writer="execution_audit"} 10.0' in output
