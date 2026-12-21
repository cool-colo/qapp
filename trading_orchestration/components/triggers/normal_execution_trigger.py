from task_orchestration.models import Proposal


class NormalExecutionTrigger:
    def __init__(self, bridge):
        self.bridge = bridge

    def evaluate(self, now_ns):
        host = self.bridge.host
        if not host._target_version or host._trading_paused:
            return None
        active = self.bridge.active_execution
        source = active.source(allow_correction=True)
        if not source:
            return None
        correcting = source != "scheduled" and self.bridge.engine.owner_task() == "exposure_correction"
        if self.bridge.target_satisfied(formal=correcting):
            return None
        version = host._plan_version(host.trading_state.formal_model) if correcting else host._target_version
        evidence = {"execution_source": source, "session_id": active.session.session_id} if active.session.enabled else {}
        return Proposal(f"{host._clock_date()}:{version}", trigger_evidence=evidence)

