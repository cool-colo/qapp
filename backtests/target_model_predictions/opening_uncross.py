"""Opening auction calculation for a reconstructed A-share order book."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Literal


OrderKey = tuple[int, int]


@dataclass(frozen=True)
class AuctionOrder:
    key: OrderKey
    time_ms: int
    sequence: int
    side: Literal["BUY", "SELL"]
    price_ticks: int
    shares: int


@dataclass(frozen=True)
class AuctionResult:
    price_ticks: int | None
    shares: int
    matches: tuple[tuple[OrderKey, OrderKey, int], ...]

    def fill_sizes(self, key: OrderKey) -> tuple[int, ...]:
        return tuple(sorted(size for buy, sell, size in self.matches if key in (buy, sell)))


def uncross(
    orders: list[AuctionOrder], exchange: str, previous_close: int,
) -> AuctionResult:
    if exchange not in {"SH", "SZ"}:
        raise ValueError(f"Unsupported opening auction exchange {exchange}")
    buys: Counter[int] = Counter()
    sells: Counter[int] = Counter()
    for order in orders:
        if order.shares <= 0 or order.price_ticks <= 0:
            raise ValueError("Nonpositive order in reconstructed auction book")
        (buys if order.side == "BUY" else sells)[order.price_ticks] += order.shares

    demand = sum(buys.values())
    supply = 0
    best: list[int] = []
    max_qty = 0
    min_imbalance = 0
    levels = sorted(buys.keys() | sells.keys())
    candidates = set(levels)
    if exchange == "SZ":
        for lower, upper in zip(levels, levels[1:]):
            if upper - lower > 1:
                # Between quoted levels, demand and supply are constant. Keep the
                # interval boundaries and the tick nearest the tie reference.
                candidates.update((lower + 1, upper - 1))
                candidates.add(min(upper - 1, max(lower + 1, previous_close)))
    for price in sorted(candidates):
        buy_here, sell_here = buys[price], sells[price]
        buy_better = demand - buy_here
        sell_better = supply
        supply += sell_here
        matched = min(demand, supply)
        demand = buy_better
        if matched == 0 or matched < max(buy_better, sell_better):
            continue
        imbalance = abs((buy_better + buy_here) - supply)
        if matched > max_qty or (matched == max_qty and imbalance < min_imbalance):
            best = [price]
            max_qty, min_imbalance = matched, imbalance
        elif matched == max_qty and imbalance == min_imbalance:
            best.append(price)
    if not best:
        return AuctionResult(None, 0, ())
    if exchange == "SH":
        price = (best[0] + best[-1] + 1) // 2
    else:
        nearest = min(abs(candidate - previous_close) for candidate in best)
        finalists = [candidate for candidate in best if abs(candidate - previous_close) == nearest]
        if len(finalists) != 1:
            raise ValueError("Equidistant Shenzhen opening prices")
        price = finalists[0]

    buy_queue = sorted(
        (o for o in orders if o.side == "BUY" and o.price_ticks >= price),
        key=lambda o: (-o.price_ticks, o.time_ms, o.sequence, o.key),
    )
    sell_queue = sorted(
        (o for o in orders if o.side == "SELL" and o.price_ticks <= price),
        key=lambda o: (o.price_ticks, o.time_ms, o.sequence, o.key),
    )
    matches = []
    buy_iter, sell_iter = iter(buy_queue), iter(sell_queue)
    buy, sell = next(buy_iter, None), next(sell_iter, None)
    buy_left = buy.shares if buy else 0
    sell_left = sell.shares if sell else 0
    while buy and sell:
        qty = min(buy_left, sell_left)
        matches.append((buy.key, sell.key, qty))
        buy_left -= qty
        sell_left -= qty
        if buy_left == 0:
            buy = next(buy_iter, None)
            buy_left = buy.shares if buy else 0
        if sell_left == 0:
            sell = next(sell_iter, None)
            sell_left = sell.shares if sell else 0
    if sum(size for _, _, size in matches) != max_qty:
        raise ValueError("Auction candidate price does not reproduce maximum volume")
    return AuctionResult(price, max_qty, tuple(matches))
