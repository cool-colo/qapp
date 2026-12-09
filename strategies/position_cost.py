from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from itertools import groupby

from market_data import DailyStockData


@dataclass(frozen=True)
class CostFill:
    trade_date: date
    trade_id: str
    timestamp_ns: int | None
    side: str | None
    quantity: Decimal | None
    price: Decimal | None


@dataclass(frozen=True, order=True)
class PositionCheckpoint:
    trade_date: date
    after_close: bool
    quantity: int = field(compare=False)


@dataclass(frozen=True)
class SnapshotQuantityMismatch:
    trade_date: date
    after_close: bool
    snapshot_quantity: int
    replayed_quantity: Decimal


@dataclass
class PositionCost:
    replayed_quantity: Decimal = Decimal(0)
    average: Decimal | None = None
    entry_date: date | None = None
    adjusted_average: Decimal | None = None
    factors: dict[date, Decimal] = field(default_factory=dict)
    peak: Decimal | None = None
    unavailable: str | None = None
    adjustment_unavailable: str | None = None
    snapshot_quantity_mismatches: list[SnapshotQuantityMismatch] = field(default_factory=list)
    position_quantity_mismatch: bool | None = None

    def compare_snapshot_quantity(self, checkpoint: PositionCheckpoint) -> None:
        if self.replayed_quantity != checkpoint.quantity:
            self.snapshot_quantity_mismatches.append(SnapshotQuantityMismatch(
                checkpoint.trade_date, checkpoint.after_close, checkpoint.quantity, self.replayed_quantity,
            ))


def prepare_position_cost(
    fills: list[CostFill],
    checkpoints: list[PositionCheckpoint],
    current_quantity: int,
    trading_date: date,
    *,
    initially_flat: bool,
) -> tuple[PositionCost, list[tuple[CostFill, Decimal]]]:
    """Determine the holding period from observed positions and weight its buys."""
    result = PositionCost()
    anchor = max((point for point in checkpoints if point.quantity == 0), default=None)
    if anchor is None and not initially_flat:
        result.unavailable = "flat_position_unconfirmed"
        return result, []
    checkpoints = sorted(point for point in checkpoints if anchor is None or point >= anchor)
    fills = sorted(
        (fill for fill in fills if anchor is None or _after_checkpoint(fill, anchor)),
        key=lambda fill: (fill.trade_date, fill.timestamp_ns or 0, fill.trade_id),
    )
    _record_quantity_differences(result, fills, checkpoints, current_quantity)

    buys = []
    quantities = {(point.trade_date, point.after_close): point.quantity for point in checkpoints}
    quantities[trading_date, True] = current_quantity
    for day, group in groupby(fills, key=lambda fill: fill.trade_date):
        batch = list(group)
        sides = {fill.side for fill in batch}
        if not sides <= {"buy", "sell"}:
            result.unavailable = "invalid_fill"
            return result, []
        if "buy" not in sides:
            continue
        if any(
            fill.quantity is None or not fill.quantity.is_finite() or fill.quantity <= 0
            or (fill.side == "buy" and (
                not fill.trade_id or fill.price is None or not fill.price.is_finite() or fill.price <= 0
            ))
            for fill in batch
        ):
            result.unavailable = "invalid_fill"
            return result, []
        if len(sides) > 1 and (
            any(fill.timestamp_ns is None for fill in batch)
            or any(len({fill.side for fill in equal_time}) > 1
                   for _, equal_time in groupby(batch, key=lambda fill: fill.timestamp_ns))
        ):
            result.unavailable = "ambiguous_fill_order"
            return result, []
        changes = [fill.quantity if fill.side == "buy" else -fill.quantity for fill in batch]
        if result.entry_date is None:
            result.entry_date = day
            quantity = Decimal(0)
        elif (day, False) in quantities:
            quantity = Decimal(quantities[day, False])
        elif (day, True) in quantities:
            # End-of-day observations include this session's fills. Never carry a
            # reconstructed balance across dates where share counts can change.
            quantity = Decimal(quantities[day, True]) - sum(changes)
        else:
            result.unavailable = "buy_position_quantity_unavailable"
            return result, []
        for fill, change in zip(batch, changes):
            if fill.side == "buy":
                if quantity < 0:
                    result.unavailable = "buy_position_quantity_unavailable"
                    return result, []
                buys.append((fill, quantity))
            quantity += change
    if buys:
        result.average = _weighted_buy_average(buys, None)
    return result, buys


def _record_quantity_differences(
    result: PositionCost,
    fills: list[CostFill],
    checkpoints: list[PositionCheckpoint],
    current_quantity: int,
) -> None:
    check_index = 0
    for fill in fills:
        while check_index < len(checkpoints) and _after_checkpoint(fill, checkpoints[check_index]):
            result.compare_snapshot_quantity(checkpoints[check_index])
            check_index += 1
        quantity = fill.quantity
        if quantity is None or not quantity.is_finite() or quantity <= 0 or fill.side not in ("buy", "sell"):
            return
        result.replayed_quantity += quantity if fill.side == "buy" else -quantity
    for point in checkpoints[check_index:]:
        result.compare_snapshot_quantity(point)
    result.position_quantity_mismatch = result.replayed_quantity != current_quantity


def _weighted_buy_average(
    buys: list[tuple[CostFill, Decimal]], factors: dict[date, Decimal] | None,
) -> Decimal:
    average = Decimal(0)
    for fill, held_before in buys:
        assert fill.quantity is not None and fill.price is not None
        factor = Decimal(1) if factors is None else factors[fill.trade_date]
        average = (held_before * average + fill.quantity * fill.price * factor) / (held_before + fill.quantity)
    return average


def _after_checkpoint(fill: CostFill, checkpoint: PositionCheckpoint) -> bool:
    return (fill.trade_date, False) >= (checkpoint.trade_date, checkpoint.after_close)


def adjust_position_cost(
    cost: PositionCost,
    buys: list[tuple[CostFill, Decimal]],
    stock_code: str,
    trading_date: date,
    trading_dates: list[date],
    daily_data: dict[tuple[str, date], DailyStockData],
    *,
    live: bool,
    today_events: list[tuple[date, float]] | None,
) -> None:
    """Use one price basis for fills, the comparison price and historical closes."""
    start = cost.entry_date
    if cost.unavailable is not None or start is None:
        return
    days = sorted({day for day in trading_dates if start <= day < trading_date} | {trading_date})
    if days[0] != start:
        cost.adjustment_unavailable = "entry_session_unavailable"
        return
    factors = {start: Decimal(1)}
    for previous, day in zip(days, days[1:]):
        if live and day == trading_date:
            if today_events is None:
                cost.adjustment_unavailable = "current_dividend_events_unavailable"
                return
            multiplier = Decimal(1)
            for ex_date, coefficient in today_events:
                if ex_date == day:
                    value = _positive_decimal(coefficient)
                    if value is None:
                        cost.adjustment_unavailable = "invalid_dividend_coefficient"
                        return
                    multiplier *= value
        else:
            previous_row = daily_data.get((stock_code, previous))
            row = daily_data.get((stock_code, day))
            close = _positive_decimal(previous_row.close) if previous_row is not None else None
            reference = _positive_decimal(row.pre_close) if row is not None else None
            if close is None or reference is None:
                cost.adjustment_unavailable = "historical_ex_reference_unavailable"
                return
            multiplier = close / reference
        factors[day] = factors[previous] * multiplier
    cost.factors = factors
    if any(fill.trade_date not in factors for fill, _ in buys):
        cost.adjustment_unavailable = "fill_session_unavailable"
        return
    cost.adjusted_average = _weighted_buy_average(buys, factors)
    for day in days[:-2]:
        row = daily_data.get((stock_code, day))
        close = _positive_decimal(row.close) if row is not None else None
        if close is not None:
            adjusted = close * factors[day]
            cost.peak = adjusted if cost.peak is None else max(cost.peak, adjusted)


def _positive_decimal(value: float | None) -> Decimal | None:
    if value is None:
        return None
    result = Decimal(str(value))
    return result if result.is_finite() and result > 0 else None
