from __future__ import annotations

import json
import threading
import unittest
from datetime import date
from decimal import Decimal
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock, patch

from backtests.result_writers.live_control_writer import LiveControlWriter
from lives.control_server import ControlServerConfig, LiveControlServer
from strategies.trading_control import SELL_ALL_REASON
from strategies.trading_control import SELL_REASON
from strategies.trading_control import TradingController
from strategies.trading_control import TradingPause
from strategies.convergence import ConvergenceTrigger


class FakeControlHost:
    """A minimal in-memory ``TradingControlHost`` for exercising the controller.

    Records the target map handed to ``control_apply_targets`` so tests can assert
    exactly what the controller would push to convergence.
    """

    def __init__(
        self,
        targets: dict[str, Decimal],
        held: dict[str, Decimal],
        sellable: dict[str, Decimal | None],
    ) -> None:
        self.control_converge_lock = threading.Lock()
        self._targets = dict(targets)
        self._held = dict(held)
        self._sellable = dict(sellable)
        self.applied_targets: dict[str, Decimal] | None = None
        self.forced = False
        self.current_date = date(2026, 7, 3)

    def control_target_updates_paused(self) -> bool:
        return False

    def control_current_targets(self) -> dict[str, Decimal]:
        return dict(self._targets)

    def control_open_long_quantities(self) -> dict[str, Decimal]:
        return dict(self._held)

    def control_sellable_quantity(self, instrument_id: str) -> Decimal | None:
        return self._sellable.get(instrument_id)

    def control_clock_date(self) -> date:
        return self.current_date

    def control_apply_targets(self, targets, target_date, reason) -> None:
        self.applied_targets = dict(targets)

    def control_converge(self, current_date, trigger: ConvergenceTrigger) -> None:
        self.forced = True
        self.convergence_trigger = trigger

    def control_log(self, message: str) -> None:
        pass

    def control_replanning_blocked(self) -> bool:
        return False


class SellAllTests(unittest.TestCase):
    def test_sell_all_zeros_every_target_not_just_held(self) -> None:
        # A is held and fully sellable; B has a positive buy target but is NOT held
        # yet. The bug: sell-all copied the current targets, leaving B's positive
        # target live, which convergence then bought. Sell-all must target zero for
        # everything and never leave a positive (buy) target.
        host = FakeControlHost(
            targets={"A.QMT": Decimal(100), "B.QMT": Decimal(200)},
            held={"A.QMT": Decimal(100)},
            sellable={"A.QMT": Decimal(100)},
        )
        controller = TradingController(host)
        controller.set_pause(TradingPause(pause_date=host.current_date))

        result = controller.sell(None, SELL_ALL_REASON)

        self.assertEqual(result["affected"], ["A.QMT"])
        self.assertEqual(host.applied_targets, {"A.QMT": Decimal(0)})
        self.assertNotIn("B.QMT", host.applied_targets)
        self.assertTrue(host.forced)
        self.assertIs(host.convergence_trigger, ConvergenceTrigger.MANUAL_SELL_ALL)
        self.assertTrue(controller.is_paused())

    def test_sell_all_keeps_non_sellable_remainder(self) -> None:
        # 100 held, only 60 sellable -> target the 40-share non-sellable remainder.
        host = FakeControlHost(
            targets={"A.QMT": Decimal(100)},
            held={"A.QMT": Decimal(100)},
            sellable={"A.QMT": Decimal(60)},
        )
        controller = TradingController(host)

        controller.sell(None, SELL_ALL_REASON)

        self.assertEqual(host.applied_targets, {"A.QMT": Decimal(40)})

    def test_per_name_sell_preserves_other_targets(self) -> None:
        # A per-name sell of A must still lower A to 0 but keep B's target intact.
        host = FakeControlHost(
            targets={"A.QMT": Decimal(100), "B.QMT": Decimal(200)},
            held={"A.QMT": Decimal(100), "B.QMT": Decimal(200)},
            sellable={"A.QMT": Decimal(100), "B.QMT": Decimal(200)},
        )
        controller = TradingController(host)

        result = controller.sell(["A.QMT"], SELL_REASON)

        self.assertEqual(result["affected"], ["A.QMT"])
        self.assertEqual(host.applied_targets, {"A.QMT": Decimal(0), "B.QMT": Decimal(200)})
        self.assertIs(host.convergence_trigger, ConvergenceTrigger.MANUAL_SELL)

    def test_sell_all_skips_unknown_sellable(self) -> None:
        # Sellable unknown -> skipped, not targeted (avoid selling an unknown qty).
        host = FakeControlHost(
            targets={"A.QMT": Decimal(100)},
            held={"A.QMT": Decimal(100)},
            sellable={"A.QMT": None},
        )
        controller = TradingController(host)

        result = controller.sell(None, SELL_ALL_REASON)

        self.assertEqual(result["affected"], [])
        self.assertEqual(result["skipped"], [{"instrument_id": "A.QMT", "reason": "sellable_unknown"}])
        # Nothing affected -> no targets applied and no convergence forced.
        self.assertIsNone(host.applied_targets)
        self.assertFalse(host.forced)


class TradingPauseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.host = FakeControlHost({}, {}, {})
        self.controller = TradingController(self.host)
        self.writer = LiveControlWriter(engine=Mock(), create_tables=False)
        self.writer._execute = Mock()
        self.writer._query = Mock(return_value=[])
        self.server = LiveControlServer(
            None,
            SimpleNamespace(
                trading_controller=self.controller,
                control_clock_date=self.host.control_clock_date,
                orchestration=SimpleNamespace(planning_state=lambda: {}),
            ),
            self.writer, "account", "trader", ControlServerConfig(token="test-token"),
        )

    def test_today_pause_persists_and_expires_without_a_database_write(self) -> None:
        result = self.server._set_trading_pause("suspend_today")
        self.assertEqual(result, {"ok": True, "trading_paused": True, "trading_pause_mode": "today",
                                  "trading_pause_date": "2026-07-03"})
        write, audit = self.writer._execute.call_args_list
        self.assertEqual(write.args[1][:4], ("account", "trader", 0, self.host.current_date))
        self.assertIn("`trading_pause_date`=VALUES(`trading_pause_date`)", write.args[0])
        self.assertEqual(audit.args[1][3], "suspend_today")
        self.assertEqual(json.loads(audit.args[1][4])["trading_pause_date"], "2026-07-03")
        self.assertEqual(self.server._control_state()["trading_pause_mode"], "today")

        self.writer._query.return_value = [write.args[1][2:4]]
        restarted = TradingController(self.host)
        restarted.set_pause(TradingPause(*self.writer.load_trading_pause("account", "trader")))
        self.assertTrue(restarted.is_paused())
        self.writer._query.return_value = []
        self.host.current_date = date(2026, 7, 6)
        self.assertFalse(restarted.is_paused())
        self.assertEqual(self.server._control_state()["trading_pause_mode"], "running")
        self.assertEqual(self.writer._execute.call_count, 2)

    def test_date_is_cleared_by_manual_resume_and_indefinite_pause(self) -> None:
        for action, expected in (("resume", 0), ("suspend", 1)):
            with self.subTest(action=action):
                self.server._set_trading_pause("suspend_today")
                self.writer._execute.reset_mock()
                self.server._set_trading_pause(action)
                state_write = self.writer._execute.call_args_list[0]
                self.assertEqual(state_write.args[1][:4], ("account", "trader", expected, None))
        with self.assertRaisesRegex(ValueError, "paused indefinitely"):
            self.server._set_trading_pause("suspend_today")
        self.host.current_date = date(2026, 7, 6)
        self.assertTrue(self.controller.is_paused())

    def test_existing_rows_and_schema_migration(self) -> None:
        self.assertEqual(self.writer.load_trading_pause("account", "trader"), (False, None))
        self.writer._query.return_value = [(1, None)]
        self.controller.set_pause(TradingPause(*self.writer.load_trading_pause("account", "trader")))
        self.assertTrue(self.controller.is_paused())

        self.writer._query.return_value = [(0,)]
        self.writer._ensure_trading_pause_date_column()
        self.assertIn("ADD COLUMN `trading_pause_date` DATE NULL", self.writer._execute.call_args.args[0])
        self.writer._execute.reset_mock()
        self.writer._query.return_value = [(1,)]
        self.writer._ensure_trading_pause_date_column()
        self.writer._execute.assert_not_called()

    def test_failed_dated_pause_transitions_preserve_original_state(self) -> None:
        for action in ("suspend_today", "resume", "suspend"):
            with self.subTest(action=action):
                original = TradingPause() if action == "suspend_today" else TradingPause(pause_date=self.host.current_date)
                self.controller.set_pause(original)
                self.writer._execute.reset_mock(side_effect=True)
                self.writer._execute.side_effect = OSError("write failed")
                with self.assertRaisesRegex(RuntimeError, "could not persist trading pause"):
                    self.server._set_trading_pause(action)
                self.assertEqual(self.controller.pause, original)
                self.writer._execute.assert_called_once()

    def test_active_execution_token_pin_and_session_routing(self) -> None:
        from fastapi import HTTPException
        from web.app import control_active_execution_start, control_active_execution_stop

        submit = Mock(return_value="control-17")
        self.server._strategy.orchestration.submit_active_execution = submit
        for action, session in (("start", None), ("stop", "current-session")):
            path = f"/control/active_execution/{action}"
            body = json.dumps({"session_id": session} if session else {}).encode()
            for token, expected in (("wrong", 401), ("test-token", 202)):
                request = Mock()
                request.makefile.return_value = BytesIO(
                    f"POST {path} HTTP/1.0\r\nX-Control-Token: {token}\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
                self.server._make_handler()(request, ("127.0.0.1", 0), None)
                raw = b"".join(call.args[0] for call in request.sendall.call_args_list)
                self.assertEqual(int(raw.split()[1]), expected)
            submit.assert_called_once_with(action, session)
            submit.reset_mock()
        with patch("web.app._config", return_value=SimpleNamespace(control_pin="1234")), \
                patch("web.app._control_post") as proxy:
            data = SimpleNamespace()
            with self.assertRaises(HTTPException):
                control_active_execution_start("account", "trader", "wrong", data)
            with self.assertRaises(HTTPException):
                control_active_execution_stop("account", "trader", "current-session", "wrong", data)
            proxy.assert_not_called()
            control_active_execution_start("account", "trader", "1234", data)
            proxy.assert_called_once_with(data, "account", "trader", "/control/active_execution/start")
            control_active_execution_stop("account", "trader", "current-session", "1234", data)
            proxy.assert_called_with(data, "account", "trader", "/control/active_execution/stop",
                                     {"session_id": "current-session"})

    def test_node_route_requires_token_and_web_route_requires_pin(self) -> None:
        def post(token: str) -> tuple[int, dict]:
            request = Mock()
            request.makefile.return_value = BytesIO(
                f"POST /control/suspend_today HTTP/1.0\r\nX-Control-Token: {token}\r\n\r\n".encode()
            )
            self.server._make_handler()(request, ("127.0.0.1", 0), None)
            raw = b"".join(call.args[0] for call in request.sendall.call_args_list)
            headers, body = raw.split(b"\r\n\r\n", 1)
            return int(headers.split()[1]), json.loads(body)

        self.assertEqual(post("wrong")[0], 401)
        self.writer._execute.assert_not_called()
        status, payload = post("test-token")
        self.assertEqual(status, 200)
        self.assertEqual(payload["trading_pause_mode"], "today")

        from fastapi import HTTPException
        from web.app import control_suspend_today

        data = SimpleNamespace()
        with patch("web.app._config", return_value=SimpleNamespace(control_pin="1234")), \
             patch("web.app._control_post", return_value=payload) as proxy:
            with self.assertRaises(HTTPException) as invalid:
                control_suspend_today("account", "trader", "wrong", data)
            self.assertEqual(invalid.exception.status_code, 403)
            proxy.assert_not_called()
            self.assertEqual(control_suspend_today("account", "trader", "1234", data), payload)
            proxy.assert_called_once_with(data, "account", "trader", "/control/suspend_today")


if __name__ == "__main__":
    unittest.main()
