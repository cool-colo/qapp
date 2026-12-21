from task_orchestration.models import Decision, RunState
from task_orchestration.components.processes.task_process import BusinessTask


class NormalExecutionTask(BusinessTask):
    def __init__(self, bridge):
        self.bridge = bridge

    def advance(self, context):
        host = self.bridge.host
        source = self.bridge.active_execution.source()
        if not source:
            state = self.bridge.execution_state()
            if state["complete"]:
                return Decision(RunState.SUCCEEDED, "target_achieved")
            return Decision(RunState.EXPIRED, "normal_window_closed",
                            {"target_version": state["version"], "remaining": state["remaining"],
                             "pending_orders": state["pending_orders"]})
        if host._trading_paused:
            return Decision(RunState.WAITING, "user_paused")
        self.bridge.execute(active=source in {"active", "both"})
        if self.bridge.target_satisfied():
            return Decision(RunState.SUCCEEDED, "target_achieved")
        return Decision(RunState.RUNNING, "target_remaining")
