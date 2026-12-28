from datetime import date
from dataclasses import replace as replace_row
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch
import unittest

from msgspec.structs import replace
from nautilus_trader.model.objects import Quantity

from strategies.trading_control import TradingPause
from task_orchestration.models import Decision, RunState
from tests.orchestration_helpers import cycle, start_runtime
from tests.test_opening_auction import replay_fixture, timestamp
from tests.test_orchestration_replay import morning_rows, WeightedPlanner
from trading_orchestration.configuration.orchestration_config import OrchestrationConfig
from trading_orchestration.contexts.exposure_context import ExposurePositionContext, FormalTarget, HoldingSnapshot


DAY = date(2026, 7, 8)


class ActiveExecutionTest(unittest.TestCase):
    def setUp(self):
        engine, self.host, planner, _ = replay_fixture(auction_enabled=False)
        self.addCleanup(engine.dispose)
        self.bridge = self.host.orchestration
        self.set_time("09:40:00")
        self.host._roll_trading_day(DAY)
        self.host._convergence_suspended = True
        self.host.accept_model_target_plan(planner.plan(SimpleNamespace(trading_date=DAY, signal_date=DAY)))
        self.host._converge_to_target = Mock(return_value=True)
        start_runtime(self.host)

    def set_time(self, clock):
        stamp = timestamp(f"2026-07-08 {clock}")
        self.host.clock.set_time(stamp)
        self.host._last_market_data_ts_event = stamp

    def advance(self, count=4):
        for _ in range(count):
            cycle(self.host, self.host.clock.timestamp_ns() + 500_000_000)
        return self.bridge.state()["active_execution"]

    def start(self):
        self.bridge.submit_active_execution("start")
        state = self.advance()
        self.assertTrue(state["enabled"], state)
        self.assertEqual(self.bridge.state()["min_execution_priority"],
                         self.bridge.config.tasks["normal_execution"].priority)
        return state

    def test_stop_waits_for_inflight_and_late_reports_without_forcing_reconciliation(self):
        state = self.start()
        self.assertEqual(state["status"], "running")
        self.assertEqual(state["execution_source"], "active")
        self.assertFalse(self.host._within_execution_window())
        self.assertTrue(self.host._converge_to_target.called)
        self.host._converge_to_target.reset_mock()
        self.assertEqual(self.start()["session_id"], state["session_id"])
        self.host._converge_to_target.reset_mock()
        orders = [SimpleNamespace(client_order_id="inflight", is_pending_cancel=False,
                                  leaves_qty=Quantity.from_int(100))]
        reconciler = Mock(is_configured=True)
        with patch.object(self.host, "replanning_orders", side_effect=lambda: list(orders)), \
                patch.object(self.host, "cancel_for_replanning") as cancel, \
                patch.object(self.host, "_execution_state_reconciler", reconciler):
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.assertEqual(self.advance(1)["status"], "stopping")
            self.assertIsNotNone(self.bridge.state()["min_execution_priority"])
            cancel.assert_called_once_with(orders[0])
            self.bridge.submit_active_execution("start")
            self.assertEqual(self.advance(1)["last_command"]["status"], "rejected")
            orders[0] = SimpleNamespace(client_order_id="late", is_pending_cancel=False,
                                        leaves_qty=Quantity.from_int(50))
            self.assertEqual(self.advance(1)["status"], "stopping")
            self.assertEqual(cancel.call_count, 2)
            orders.clear()
            self.host._execution_activity += 1
            done = self.advance()
            self.assertEqual(done["status"], "inactive")
            self.assertIsNone(self.bridge.state()["min_execution_priority"])
            self.assertTrue(done["finished_at"])
            reconciler.reconcile_once.assert_not_called()
            self.host._converge_to_target.assert_not_called()

    def test_queued_start_does_not_authorize_next_trading_day(self):
        self.bridge.submit_active_execution("start")
        self.host.clock.set_time(timestamp("2026-07-09 09:40:00"))
        state = self.advance()
        self.assertEqual(state["last_command"]["status"], "rejected")
        self.assertIn("跨日", state["last_command"]["reason"])
        self.assertFalse(state["enabled"])

    def test_pause_resume_and_stale_stop(self):
        state = self.start()
        self.host.trading_controller.set_pause(TradingPause(indefinite=True))
        with self.assertRaises(ValueError):
            self.bridge.submit_active_execution("start")
        self.host.trading_controller.set_pause(TradingPause())
        self.assertEqual(self.advance()["status"], "inactive")
        self.assertIsNone(self.bridge.state()["min_execution_priority"])
        new = self.start()
        self.bridge.submit_active_execution("stop", state["session_id"])
        current = self.advance()
        self.assertEqual(current["last_command"]["status"], "rejected")
        self.assertEqual(current["session_id"], new["session_id"])
        self.assertTrue(current["enabled"])

    def test_pause_resume_during_start_snapshot_invalidates_request(self):
        controller = self.host.trading_controller
        controller.set_pause(TradingPause(pause_date=date(2026, 7, 7)))

        def pause_and_resume():
            if controller.pause.pause_date is not None:
                controller.set_pause(TradingPause(indefinite=True))
                controller.set_pause(TradingPause())
            return DAY

        with patch.object(self.host, "control_clock_date", side_effect=pause_and_resume):
            self.bridge.submit_active_execution("start")
        state = self.advance()
        self.assertEqual(state["last_command"]["status"], "rejected")
        self.assertFalse(state["enabled"])
        self.host._converge_to_target.assert_not_called()

    def test_overlap_reuses_owner_then_forces_exit_and_readmission(self):
        first = self.start()
        self.bridge.last_ts_event = timestamp("2026-07-08 14:29:59")
        self.host._converge_to_target.reset_mock()
        self.set_time("14:31:00")
        overlap = self.advance()
        self.assertEqual(overlap["execution_source"], "both")
        self.assertEqual(overlap["run_id"], first["run_id"])
        self.assertEqual(self.host._converge_to_target.call_args.kwargs["ts_event"],
                         self.host._last_market_data_ts_event)
        self.bridge.submit_active_execution("stop", first["session_id"])
        result = self.advance(8)
        self.assertEqual(result["execution_source"], "scheduled")
        self.assertEqual(result["owner_task"], "normal_execution")
        self.assertNotIn(first["run_id"], self.bridge.state()["owners"].values())

    def test_lunch_wrong_session_and_end_of_day(self):
        self.set_time("11:45:00")
        state = self.start()
        self.assertEqual(state["status"], "waiting")
        self.host.clock.set_time(timestamp("2026-07-08 13:05:00"))
        self.assertEqual(self.advance()["status"], "waiting")
        self.set_time("13:06:00")
        self.assertEqual(self.advance()["status"], "running")
        self.set_time("15:00:00")
        self.assertEqual(self.advance()["status"], "inactive")
        self.assertIsNone(self.bridge.state()["min_execution_priority"])
        self.bridge.submit_active_execution("start")
        self.assertEqual(self.advance()["last_command"]["status"], "rejected")

    def test_missing_or_unrelated_target_never_uses_old_model(self):
        plan = self.host.trading_state.formal_model
        self.host.trading_state.formal_model = None
        self.assertEqual(self.start()["reason"], "no_formal_target")
        self.host.trading_state.formal_model = plan
        self.host._target_version = "manual"
        self.assertEqual(self.advance()["status"], "waiting")
        self.host._converge_to_target.assert_not_called()
        self.host._target_version = self.host._plan_version(plan)
        self.assertEqual(self.advance()["status"], "running")

    def test_disabled_task_revokes_session(self):
        self.start()
        self.bridge.submit_control("enable", {"task_id": "normal_execution", "enabled": False})
        self.assertEqual(self.advance()["status"], "inactive")
        self.assertIsNone(self.bridge.state()["min_execution_priority"])
        self.bridge.submit_active_execution("start")
        self.assertEqual(self.advance()["last_command"]["status"], "rejected")

    def test_satisfied_session_restarts_on_new_demand(self):
        with patch.object(self.bridge, "target_satisfied", return_value=True):
            self.assertEqual(self.start()["status"], "satisfied")
            self.assertIsNone(self.bridge.engine.owner_task())
        self.assertEqual(self.advance()["status"], "running")

    def test_stale_cash_queues_correction_but_cannot_replan_after_target_achieved(self):
        state = self.start()
        self.assertEqual(state["status"], "running")
        self.bridge.submit_control("enable", {"task_id": "exposure_correction", "enabled": True})
        market_value = Decimal("951285.06")
        target = FormalTarget(self.host._target_version, DAY.isoformat(), {"portfolio": Decimal(1)},
                              {"portfolio": Decimal("0.950067720586234293")},
                              Decimal("233980.9454"), Decimal("997497.7146"))
        stale = ExposurePositionContext(self.host.clock.timestamp_ns(), DAY.isoformat(), 1,
                                        market_value + Decimal("344998.82"),
                                        {"portfolio": HoldingSnapshot(Decimal(1), market_value)}, target)
        provider = self.bridge.snapshot_provider
        with patch.object(self.host, "automatic_replanning_allowed", return_value=True), \
                patch.object(provider, "capture_positions", return_value=stale) as positions, \
                patch.object(provider, "capture_planning") as planning, \
                patch.object(self.bridge, "target_satisfied", return_value=True):
            self.assertEqual(self.advance(8)["status"], "satisfied")
            self.assertIsNone(self.bridge.engine.owner_task())
            queued = [run for run in self.bridge.state()["runs"] if run["task_id"] == "exposure_correction"]
            self.assertEqual([run["state"] for run in queued], ["queued"])
            self.assertFalse(any(record.action == "ADMITTED" and record.task_id == "exposure_correction"
                                 for record in self.bridge.engine.records))
            positions.return_value = replace_row(stale, total_assets=market_value + Decimal("284343.82"))
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.assertEqual(self.advance(8)["status"], "inactive")
            resumed = next(run for run in self.bridge.state()["runs"] if run["run_id"] == queued[0]["run_id"])
            self.assertEqual(resumed["reason"], "exposure_within_tolerance")
            self.assertEqual(resumed["state"], "succeeded")
            planning.assert_not_called()

    def test_satisfied_start_suspends_running_correction_until_stop(self):
        self.bridge.submit_control("enable", {"task_id": "exposure_correction", "enabled": True})
        self.bridge.request("exposure_correction")
        with patch("trading_orchestration.tasks.exposure_correction_task.ExposureCorrectionTask.advance",
                   return_value=Decision(RunState.RUNNING, "correcting")) as correction, \
                patch.object(self.bridge, "target_satisfied", return_value=True):
            self.assertEqual(self.advance()["owner_task"], "exposure_correction")
            run_id = correction.call_args.args[0].run_id
            correction.reset_mock()
            state = self.start()
            self.assertEqual(state["status"], "satisfied")
            self.assertIsNone(self.bridge.engine.owner_task())
            correction.assert_not_called()
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.assertEqual(self.advance()["owner_task"], "exposure_correction")
            self.assertEqual(correction.call_args.args[0].run_id, run_id)

    def test_temporary_target_cannot_hide_formal_demand_and_correction_resumes(self):
        formal = self.host._target_version
        self.bridge.submit_control("enable", {"task_id": "exposure_correction", "enabled": True})
        self.bridge.request("exposure_correction")

        def temporary_target(context):
            self.bridge.install_quantities({}, f"exposure:{context.run_id}", "exposure_correction", temporary=True)
            return Decision(RunState.RUNNING, "single_side_correction")

        with patch("trading_orchestration.tasks.exposure_correction_task.ExposureCorrectionTask.advance",
                   side_effect=temporary_target):
            self.advance()
            self.assertTrue(self.bridge.target_satisfied())
            self.assertNotEqual(self.host._target_version, formal)
            state = self.start()
            self.assertEqual(state["owner_task"], "normal_execution")
            self.assertEqual(self.host._target_version, formal)
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.assertEqual(self.advance()["owner_task"], "exposure_correction")

    def test_enabled_transition_reconciliation_must_complete_before_release(self):
        state = self.start()
        self.bridge.config = replace_row(self.bridge.config, task_transition_reconciliation_enabled=True)
        boundary = Mock(side_effect=[False, True])
        self.host._execution_state_reconciler.configure(boundary, "09:15", 30)
        self.bridge.submit_active_execution("stop", state["session_id"])
        self.assertEqual(self.advance(2)["status"], "cleanup_blocked")
        self.assertIsNotNone(self.bridge.state()["min_execution_priority"])
        self.assertEqual(self.bridge.engine.owner_task(), "normal_execution")
        self.assertEqual(self.advance(16)["status"], "inactive")
        self.assertIsNone(self.bridge.state()["min_execution_priority"])
        self.assertEqual(boundary.call_count, 2)

    def test_end_during_higher_priority_task_does_not_cancel_its_orders(self):
        state = self.start()
        with patch("trading_orchestration.tasks.planning_task.PlanningTask.advance",
                   return_value=Decision(RunState.RUNNING, "planning")):
            self.bridge.request("manual_replan")
            self.assertEqual(self.advance()["status"], "preempted")
            self.assertIsNotNone(self.bridge.state()["min_execution_priority"])
            self.bridge.submit_active_execution("stop", state["session_id"])
            with patch.object(self.host, "cancel_for_replanning") as cancel:
                self.assertEqual(self.advance()["status"], "inactive")
                self.assertIsNone(self.bridge.state()["min_execution_priority"])
                self.assertEqual(self.bridge.engine.owner_task(), "manual_replan")
                cancel.assert_not_called()

    def test_blocked_cleanup_keeps_ownership_until_window_opens(self):
        state = self.start()
        orders = [SimpleNamespace(client_order_id="pending", is_pending_cancel=False,
                                  leaves_qty=Quantity.from_int(100))]
        with patch.object(self.host, "replanning_orders", side_effect=lambda: list(orders)), \
                patch.object(self.host, "cancel_for_replanning") as cancel:
            self.set_time("11:31:00")
            self.bridge.submit_active_execution("stop", state["session_id"])
            self.assertEqual(self.advance()["status"], "cleanup_blocked")
            self.assertEqual(self.bridge.engine.owner_task(), "normal_execution")
            cancel.assert_not_called()
            self.set_time("13:01:00")
            self.advance(1)
            cancel.assert_called_once()
            orders.clear()
            self.assertEqual(self.advance()["status"], "inactive")


def test_real_morning_execution_and_book_validation():
    def at_0940(rows):
        shift = 600_000_000_000
        return [replace_row(row, ts_event=row.ts_event + shift, ts_init=row.ts_init + shift)
                if row.ts_event >= timestamp("2026-07-08 09:30:00") else row for row in morning_rows(rows)]

    engine, host, _, _ = replay_fixture(
        continuous=True, final_results=False, starting_cash=100000, transform_rows=at_0940,
        transform_config=lambda config: replace(config, cancel_reconverge_delay_secs=0))
    host._target_planner = WeightedPlanner()
    bridge = host.orchestration
    original = bridge._on_timer
    start = timestamp("2026-07-08 09:40:01")
    commands = []

    def on_timer():
        if not commands and host.clock.timestamp_ns() >= start:
            commands.append(bridge.submit_active_execution("start"))
        original()

    try:
        with patch.object(bridge, "_on_timer", on_timer):
            engine.run()
        assert bridge.control_results()[commands[0]]["status"] == "applied"
        assert any(order.ts_init >= start for order in engine.cache.orders())
        assert any(record.task_id == "normal_execution" and record.action == "ADMITTED"
                   for record in bridge.engine.records)
        assert not [record for record in bridge.engine.records if record.action.endswith("ERROR")]
    finally:
        engine.dispose()


def test_stop_wakes_cleanup_on_acceptance_before_next_poll():
    def with_acceptance_tick(rows):
        quotes = morning_rows(rows)
        extra = timestamp("2026-07-08 09:30:01") + 750_000_000
        return quotes + [replace_row(row, ts_event=extra, ts_init=extra) for row in quotes
                         if row.ts_event == timestamp("2026-07-08 09:30:01")]

    engine, host, _, _ = replay_fixture(
        continuous=True, final_results=False, starting_cash=100000, submission_latency_ms=750,
        transform_rows=with_acceptance_tick, transform_config=lambda config: replace(config, cancel_reconverge_delay_secs=0))
    host._target_planner = WeightedPlanner()
    bridge = host.orchestration
    original = bridge._on_timer
    start = timestamp("2026-07-08 09:30:01")
    commands = []
    inflight = []

    def on_timer():
        if not commands and host.clock.timestamp_ns() >= start:
            commands.append(bridge.submit_active_execution("start"))
        elif len(commands) == 1 and host.cache.orders_inflight():
            inflight.extend(host.cache.orders_inflight())
            commands.append(bridge.submit_active_execution("stop", bridge.active_execution.session.session_id))
        original()

    try:
        with patch.object(bridge, "_on_timer", on_timer):
            engine.run()
        assert {order.status.name for order in inflight} == {"CANCELED", "FILLED"}
        for order in inflight:
            times = {type(event).__name__: event.ts_event for event in order.events}
            if order.status.name == "FILLED":
                assert times["OrderFilled"] == times["OrderAccepted"]
                assert "OrderPendingCancel" not in times
            else:
                assert times["OrderPendingCancel"] == times["OrderAccepted"] + 1
        assert bridge.active_execution.session.status == "inactive"
    finally:
        engine.dispose()


def test_priority_must_allow_preemption(tmp_path):
    import pytest
    path = tmp_path / "tasks.yaml"
    for settings in ("priority: 50", "can_preempt: false"):
        path.write_text(f"schema_version: 2\ntasks:\n  exposure_correction:\n    enabled: true\n  normal_execution:\n    {settings}\n")
        with pytest.raises(ValueError, match="preempt exposure_correction"):
            OrchestrationConfig.load(str(path))


def test_runtime_enable_checks_live_preemption_constraints(tmp_path):
    path = tmp_path / "tasks.yaml"
    path.write_text("schema_version: 2\ntasks:\n  exposure_correction:\n    enabled: false\n    preemptible: false\n")
    engine, host, _, _ = replay_fixture(auction_enabled=False, transform_config=lambda config: replace(
        config, task_orchestration_config=str(path)))
    try:
        host.clock.set_time(timestamp("2026-07-08 09:40:00"))
        start_runtime(host)
        bridge = host.orchestration

        def enable(task, enabled):
            return bridge.submit_control("enable", {"task_id": task, "enabled": enabled})

        first = enable("exposure_correction", True)
        cycle(host, host.clock.timestamp_ns() + 500_000_000)
        assert bridge.control_results()[first]["status"] == "rejected"
        assert not bridge.engine.snapshot()["tasks"]["exposure_correction"]["enabled"]
        enable("normal_execution", False)
        second = enable("exposure_correction", True)
        third = enable("normal_execution", True)
        cycle(host, host.clock.timestamp_ns() + 500_000_000)
        assert bridge.control_results()[second]["status"] == "applied"
        assert bridge.control_results()[third]["status"] == "rejected"
        assert not bridge.engine.snapshot()["tasks"]["normal_execution"]["enabled"]
    finally:
        engine.dispose()


def test_start_uses_regular_trading_time_formats_and_stop_boundary():
    engine, host, _, _ = replay_fixture(auction_enabled=False, transform_config=lambda config: replace(
        config, trading_windows="9:30-11:30", exchange_trading_windows="9:30-11:30", stop_time="10:30 "))
    try:
        host.clock.set_time(timestamp("2026-07-08 09:40:00"))
        host._last_market_data_ts_event = host.clock.timestamp_ns()
        start_runtime(host)
        bridge = host.orchestration
        command = bridge.submit_active_execution("start")
        cycle(host, host.clock.timestamp_ns() + 500_000_000)
        assert bridge.control_results()[command]["status"] == "applied"
        assert bridge.active_execution.window_open()
        bridge.submit_active_execution("stop", bridge.active_execution.session.session_id)
        cycle(host, host.clock.timestamp_ns() + 500_000_000)
        host.clock.set_time(timestamp("2026-07-08 10:30:00"))
        command = bridge.submit_active_execution("start")
        cycle(host, host.clock.timestamp_ns() + 500_000_000)
        assert "没有剩余" in bridge.control_results()[command]["reason"]
    finally:
        engine.dispose()
