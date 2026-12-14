from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from decimal import ROUND_CEILING, ROUND_FLOOR
from typing import Any, Callable

from nautilus_trader.model.enums import OrderSide

from strategies.order_splitter.notional_order_splitter import LimitOrderQuantityRules
from strategies.order_splitter.notional_order_splitter import NotionalOrderSplitter


@dataclass(frozen=True)
class AuctionAllocation:
    quantities: tuple[Decimal, ...] = ()
    notional: Decimal = Decimal("0")
    commission: Decimal = Decimal("0")
    reason: str = ""

    @property
    def budget_used(self) -> Decimal:
        return self.notional + self.commission


class AuctionOrderSplitter:
    """Prefer whole targets, otherwise allocate the largest affordable legal part.

    The continuous-trading notional cap does not apply. Exchange quantity limits
    still apply, with minimum commission reserved for every physical order.
    """

    def __init__(self, commission_rate: Decimal, minimum_fee: Decimal) -> None:
        self.commission_rate = Decimal(str(commission_rate))
        self.minimum_fee = Decimal(str(minimum_fee))
        for name, value in (("commission_rate", self.commission_rate),
                            ("minimum_fee", self.minimum_fee)):
            if not value.is_finite() or value < 0:
                raise ValueError(f"Auction {name} must be finite and non-negative")
        if self.commission_rate >= 1:
            raise ValueError("Auction commission_rate must be less than 1")
        self._quantity_splitter = NotionalOrderSplitter(Decimal("0"))

    @staticmethod
    def ranked_ids(ranks: dict[str, int | None], side: OrderSide) -> list[str]:
        if side == OrderSide.BUY:
            return sorted((key for key, rank in ranks.items() if rank is not None),
                          key=lambda key: (ranks[key], key))
        if side == OrderSide.SELL:
            # Holdings absent from today's ranking are sold before ranked stocks.
            return sorted(ranks, key=lambda key: (ranks[key] is not None,
                                                 -(ranks[key] or 0), key))
        raise ValueError("Auction allocation requires BUY or SELL")

    def commission(self, notional: Decimal) -> Decimal:
        if notional <= 0:
            return Decimal("0")
        return max(self.minimum_fee, notional * self.commission_rate).quantize(
            Decimal("0.01"), rounding=ROUND_CEILING)

    def _allocation(self, instrument: Any, quantity: Decimal, price: Decimal,
                    *, allow_odd_lot: bool = False, reason: str = "") -> AuctionAllocation:
        quantities = tuple(self._quantity_splitter.split(instrument, quantity, price,
                                                        allow_odd_lot=allow_odd_lot))
        return AuctionAllocation(quantities, sum(quantities, Decimal("0")) * price,
                                 sum((self.commission(q * price) for q in quantities), Decimal("0")),
                                 reason)

    def allocate(self, instrument: Any, quantity: Decimal, price: Decimal, budget: Decimal,
                 *, allow_odd_lot: bool = False,
                 min_order_notional: Decimal = Decimal("0")) -> AuctionAllocation:
        quantity, price, budget = (Decimal(str(value)) for value in (quantity, price, budget))
        if any(not value.is_finite() for value in (quantity, price, budget)) or price <= 0:
            raise ValueError("Auction allocation requires finite values and a positive price")
        min_order_notional = Decimal(str(min_order_notional))
        if not min_order_notional.is_finite() or min_order_notional < 0:
            raise ValueError("min_order_notional must be finite and non-negative")
        if quantity <= 0 or budget <= 0:
            return AuctionAllocation(reason="no_quantity_or_budget")
        full = self._allocation(instrument, quantity, price, allow_odd_lot=allow_odd_lot,
                                reason="whole_target")
        if sum(full.quantities, Decimal("0")) == quantity and full.budget_used <= budget:
            if full.notional <= min_order_notional:
                return full
            return self._filter_small_orders(full, price, min_order_notional)

        # Partial liquidation cannot use odd lots: the remainder still exists.
        # Find the maximum legal quantity including commission on every slice.
        rules = LimitOrderQuantityRules.from_instrument(instrument)
        lower = 0
        upper = int(rules.round_down(min(quantity, budget // price)) // rules.quantity_increment)
        best = AuctionAllocation(reason="insufficient_budget")
        while lower <= upper:
            middle = (lower + upper) // 2
            trial = self._allocation(instrument, rules.quantity_increment * middle, price,
                                     reason="partial_target")
            if trial.budget_used <= budget:
                if trial.notional > best.notional:
                    best = trial
                lower = middle + 1
            else:
                upper = middle - 1
        return self._filter_small_orders(best, price, min_order_notional)

    def _filter_small_orders(self, allocation: AuctionAllocation, price: Decimal,
                             minimum: Decimal) -> AuctionAllocation:
        quantities = tuple(q for q in allocation.quantities if minimum == 0 or q * price > minimum)
        if quantities == allocation.quantities:
            return allocation
        if not quantities:
            return AuctionAllocation(reason="auction_buy_below_min_notional")
        return AuctionAllocation(quantities, sum(quantities, Decimal("0")) * price,
                                 sum((self.commission(q * price) for q in quantities), Decimal("0")),
                                 "partial_target")


@dataclass(frozen=True)
class AuctionSellCandidate:
    instrument_id: str
    instrument: Any
    target_quantity: Decimal
    sellable_quantity: Decimal
    mark: Decimal
    allow_odd_lot: bool
    allow_odd_lot_remainder: bool
    maximum_price: Decimal
    price_for_quantity: Callable[[Decimal], Decimal]


@dataclass(frozen=True)
class AuctionSellSelection:
    quantities: tuple[Decimal, ...]
    reason: str

    @property
    def quantity(self) -> Decimal:
        return sum(self.quantities, Decimal(0))


class AuctionSellAllocator:
    """Allocate sell targets in mark value and check split sizes at their limit prices."""

    def __init__(self, minimum_notional: Decimal) -> None:
        self.minimum_notional = Decimal(str(minimum_notional))
        self.splitter = NotionalOrderSplitter(Decimal(0))

    def _split(self, candidate: AuctionSellCandidate, quantity: Decimal) -> tuple[Decimal, ...]:
        return tuple(self.splitter.split(
            candidate.instrument, quantity, candidate.mark,
            allow_odd_lot=(candidate.allow_odd_lot and quantity == candidate.sellable_quantity),
        ))

    def _partial(self, candidate: AuctionSellCandidate, maximum_value: Decimal, desired_value: Decimal,
                 *, enforce_minimum: bool, reach_band: bool = False) -> tuple[Decimal, ...]:
        rules = LimitOrderQuantityRules.from_instrument(candidate.instrument)
        step = rules.quantity_increment
        cap = min(candidate.sellable_quantity, maximum_value / candidate.mark,
                  candidate.target_quantity - 1)
        minimum = self.minimum_notional if enforce_minimum else Decimal(0)
        cap = min(cap, candidate.target_quantity - minimum / candidate.mark)
        lower = (max(rules.min_quantity, minimum / candidate.maximum_price)
                 / step).to_integral_value(rounding=ROUND_CEILING)
        upper = (cap / step).to_integral_value(rounding=ROUND_FLOOR)
        desired = max(Decimal(0), desired_value / (candidate.mark * step))
        if reach_band:
            lower = max(lower, desired.to_integral_value(rounding=ROUND_CEILING))

        def exact(quantity):
            slices = self._split(candidate, quantity)
            if sum(slices, Decimal(0)) != quantity:
                return ()
            if minimum and sum(q * candidate.price_for_quantity(q) for q in slices) < minimum:
                return ()
            tail = candidate.target_quantity - quantity
            if not rules.is_valid(tail, allow_odd_lot=candidate.allow_odd_lot_remainder):
                tail_slices = self.splitter.split(candidate.instrument, tail, candidate.mark,
                                                   allow_odd_lot=candidate.allow_odd_lot_remainder)
                if sum(tail_slices, Decimal(0)) != tail:
                    return ()
            return slices

        # The partial order may consume all sellable shares even if some of the
        # formal remainder is currently unavailable. Only that case permits an odd lot.
        odd = candidate.sellable_quantity
        odd_slices = ()
        if (candidate.allow_odd_lot and not rules.is_valid(odd) and odd <= cap
                and (not reach_band or odd * candidate.mark >= desired_value)):
            odd_slices = exact(odd)

        if not candidate.allow_odd_lot_remainder and candidate.target_quantity % step:
            return odd_slices
        down = min(upper, desired.to_integral_value(rounding=ROUND_FLOOR))
        up = max(lower, down + 1)
        while down >= lower or up <= upper:
            take_lower = down >= lower and (up > upper or desired - down <= up - desired)
            units = down if take_lower else up
            slices = exact(units * step)
            if slices:
                if odd_slices and (abs(odd / step - desired), odd) < (abs(units - desired), units * step):
                    return odd_slices
                return slices
            if take_lower:
                down -= 1
            else:
                up += 1
        return odd_slices

    def select(self, candidates: list[AuctionSellCandidate], projected: Decimal, floor: Decimal,
               center: Decimal, ceiling: Decimal) -> dict[str, AuctionSellSelection]:
        selected: dict[str, AuctionSellSelection] = {}

        def add(candidate, slices, reason):
            nonlocal projected
            previous = selected.get(candidate.instrument_id)
            choice = AuctionSellSelection(slices, reason)
            projected -= (choice.quantity - (0 if previous is None else previous.quantity)) * candidate.mark
            selected[candidate.instrument_id] = choice

        for candidate in candidates:
            quantity = candidate.target_quantity
            if quantity <= candidate.sellable_quantity and quantity * candidate.mark <= projected - floor:
                slices = self._split(candidate, quantity)
                if sum(slices, Decimal(0)) == quantity:
                    add(candidate, slices, "whole_target")
                    continue
            if projected <= ceiling:
                continue
            slices = self._partial(candidate, projected - floor, projected - center, enforce_minimum=True)
            if slices:
                add(candidate, slices, "exposure_partial")

        while projected > ceiling:
            reaching = None
            progress = None
            for candidate in candidates:
                previous = selected.get(candidate.instrument_id)
                if previous is not None and previous.reason == "whole_target":
                    continue
                previous_value = Decimal(0) if previous is None else previous.quantity * candidate.mark
                before = projected + previous_value
                slices = self._partial(candidate, before - floor, before - ceiling,
                                       enforce_minimum=False, reach_band=True)
                if slices:
                    reaching = candidate, slices
                    break
                if progress is None:
                    slices = self._partial(candidate, before - floor, before - floor, enforce_minimum=False)
                    if slices and sum(slices) * candidate.mark > previous_value:
                        progress = candidate, slices
            if reaching:
                candidate, slices = reaching
            elif progress:
                candidate, slices = progress
            else:
                break
            add(candidate, slices, "exposure_minimum_override")
        return selected
