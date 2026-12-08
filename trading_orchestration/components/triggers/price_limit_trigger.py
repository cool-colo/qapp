from task_orchestration.models import Proposal
from strategies.replan_triggers import PriceLimitWindowReplanValidity


class PriceLimitTrigger:
    def __init__(self, bridge):
        self.bridge = bridge

    def evaluate(self, now_ns):
        host = self.bridge.host
        # Do not consume a price-limit latch while a planner's captured input is
        # in flight. Reassess the accepted target and latest prices after release.
        if self.bridge.engine.owner_task() in {
                "exposure_correction", "auction_planning", "daily_planning",
                "manual_replan", "scheduled_replan", "price_limit_replan"}:
            return None
        policy = host._price_limit_replan_triggers
        values = policy.collect(host, host._clock_date())
        if values:
            validity = policy.validity
            deadline = (validity.deadline(host) if isinstance(validity, PriceLimitWindowReplanValidity)
                        else self.bridge.deadline())
            if deadline is not None:
                return Proposal(repr(values), validity, deadline)
        return None

