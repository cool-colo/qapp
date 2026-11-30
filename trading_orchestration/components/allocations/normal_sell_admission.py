from decimal import Decimal

from strategies.order_splitter.notional_order_splitter import LimitOrderQuantityRules
from trading_orchestration.components.assessors.exposure_assessor import ExposureAssessor
from trading_orchestration.contexts.exposure_context import ExposurePositionContext


class NormalSellAdmission:
    def __init__(self, tolerance: Decimal):
        self.tolerance = tolerance
        # Only the valuation from the shared assessor is needed here.
        self.assessor = ExposureAssessor()

    def quantity(
        self,
        snapshot: ExposurePositionContext,
        target_version: str,
        instrument_id: str,
        requested: Decimal,
        rules: LimitOrderQuantityRules,
    ) -> tuple[Decimal, dict]:
        if snapshot.target is None or snapshot.target.version != target_version:
            return Decimal(0), {"reason": snapshot.quality_error or "formal_target_version_mismatch"}
        assessment = self.assessor.assess(snapshot)
        if assessment.status == "unknown":
            return Decimal(0), {"reason": assessment.reason}

        floor_ratio = max(Decimal(0), assessment.target_ratio - self.tolerance)
        floor_value = floor_ratio * assessment.denominator
        evidence = {
            "target_ratio": assessment.target_ratio,
            "actual_ratio": assessment.actual_ratio,
            "floor_ratio": floor_ratio,
            "floor_value": floor_value,
        }
        pending_value = Decimal(0)
        for order in snapshot.pending:
            if order.direction != "sell" or order.quantity == 0:
                continue
            item = snapshot.positions.get(order.instrument_id)
            if item is None or not order.quantity.is_finite() or order.quantity < 0:
                return Decimal(0), {**evidence, "reason": f"invalid_pending_sell:{order.instrument_id}"}
            pending_value += order.quantity * item.price

        room = max(Decimal(0), assessment.market_value - pending_value - floor_value)
        evidence.update(pending_sell_value=pending_value, available_sell_value=room)
        holding = snapshot.positions.get(instrument_id)
        if holding is None:
            return Decimal(0), {**evidence, "reason": "missing_sell_holding"}
        if requested * holding.price <= room:
            return requested, {**evidence, "reason": "within_sell_exposure_limit"}
        quantity = rules.round_down(room / holding.price)
        if quantity < rules.min_quantity:
            return Decimal(0), {**evidence, "reason": "sell_exposure_limit"}
        return quantity, {**evidence, "reason": "sell_exposure_quantity_reduced"}
