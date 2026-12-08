"""Replay recorded production orders under configurable opening-auction participation bands."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from collections import Counter, defaultdict
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from statistics import mean
from typing import Any

from backtests.target_model_predictions.opening_uncross import AuctionOrder, AuctionResult, uncross
from strategies.opening_auction import AUCTION_PARTICIPATION_DEFAULT_BPS
from strategies.opening_auction import auction_limit_price, auction_participation_band


OPEN_MS = (9 * 3600 + 25 * 60) * 1000
CENT = Decimal(".01")
BANDS = ("<=1%", "1%-10%", "10%-100%", ">100%")
REPRICED_ARMS = ("recorded", "snapshot", "avg_snapshot")
Row = dict[str, Any]


def time_ms(stamp: str) -> int:
    clock, _, ms = stamp.partition(".")
    hour, minute, second = map(int, clock.split(":"))
    return (hour * 3600 + minute * 60 + second) * 1000 + int(ms[:3].ljust(3, "0"))


def local_ms(epoch_ns: int | str) -> int:
    return (int(epoch_ns) // 1_000_000 + 8 * 3600 * 1000) % 86_400_000


def ticks(price) -> int:
    value = Decimal(str(price)) / CENT
    rounded = value.to_integral_value()
    if abs(value - rounded) > Decimal("0.000001") or rounded <= 0:
        raise ValueError(f"Invalid equity price {price}")
    return int(rounded)


def reconstruct_book(exchange, order_rows, trade_rows, *, cutoff_ms=OPEN_MS):
    events = []
    for row in order_rows:
        when = time_ms(row["time_trade"])
        if when >= cutoff_ms:
            continue
        channel = int(row["order_aisle"])
        if exchange == "SZ":
            index = int(row["order_index"])
            if str(row["order_form_type"]) != "2" or row["order_code"] not in ("B", "S"):
                raise ValueError("Unsupported Shenzhen opening order")
            side = "BUY" if row["order_code"] == "B" else "SELL"
            order = AuctionOrder((channel, index), when, index, side,
                                 ticks(row["order_price"]), int(row["order_volume"]))
            events.append((when, index, order.key, order))
        else:
            index = int(row["business_seq"])
            key = channel, int(row["original_order_seq"])
            if row["order_type"] == "D":
                events.append((when, index, key, int(row["remain_order_volume"])))
                continue
            if row["order_type"] != "A" or row["order_direction"] not in ("B", "S"):
                raise ValueError("Unsupported Shanghai opening order event")
            side = "BUY" if row["order_direction"] == "B" else "SELL"
            order = AuctionOrder(key, when, index, side, ticks(row["order_price"]),
                                 int(row["remain_order_volume"]))
            events.append((when, index, key, order))

    market_matches = []
    for row in trade_rows:
        when = time_ms(row["time_trade"])
        channel = int(row["trade_channel"])
        index = int(row["trade_index"])
        if exchange == "SZ" and row["trade_code"] == "C":
            if when < cutoff_ms:
                references = [int(row[key]) for key in ("trade_buy_no", "trade_sell_no") if int(row[key] or 0)]
                if len(references) != 1:
                    raise ValueError("Ambiguous Shenzhen cancellation reference")
                events.append((when, index, (channel, references[0]), int(row["trade_volume"])))
        elif OPEN_MS <= when < OPEN_MS+1000:
            if exchange == "SZ" and row["trade_code"] != "F":
                raise ValueError("Unsupported Shenzhen opening trade event")
            market_matches.append((ticks(row["trade_price"]),
                                   (channel, int(row["trade_buy_no"])),
                                   (channel, int(row["trade_sell_no"])), int(row["trade_volume"])))
        elif when < OPEN_MS:
            raise ValueError("Unexpected execution in pre-open order stream")

    book = {}
    for _, _, key, value in sorted(events, key=lambda e: e[:3]):
        if isinstance(value, AuctionOrder):
            if key in book or value.shares <= 0:
                raise ValueError("Duplicate or nonpositive opening order")
            book[key] = value
        else:
            order = book.get(key)
            if order is None or not 0 < value <= order.shares:
                raise ValueError("Cancellation exceeds reconstructed remaining order")
            if order.shares == value:
                del book[key]
            else:
                book[key] = replace(order, shares=order.shares-value)
    return book, market_matches


def load_events(directory: Path) -> dict[tuple[str, str, str], list[Row]]:
    events = defaultdict(list)
    for path in sorted(directory.glob("*_*.jsonl")):
        day, _, kind = path.stem.split("_")
        with path.open() as handle:
            for line in handle:
                row = json.loads(line, parse_float=Decimal)
                events[day, row["thscode"], kind].append(row)
    return events


def tape_fills(matches) -> Counter:
    result = Counter()
    for _, buy, sell, size in matches:
        result[buy] += size
        result[sell] += size
    return result


def identify_orders(rows, book, fills):
    own = {}
    for row in rows:
        decision = local_ms(row["decision_ns"])
        side = {"买": "BUY", "卖": "SELL"}[row["side"]]
        quantity, price = row["order_qty"], ticks(row["limit_price"])
        candidates = [
            order for order in book.values()
            if order.side == side and order.price_ticks == price and order.shares == quantity
            and decision - 100 <= order.time_ms < OPEN_MS
            and fills[order.key] == row["auction_fill_qty"]
        ]
        if len(candidates) != 1:
            raise ValueError(f"production_order_candidates={len(candidates)}")
        order = candidates[0]
        if order.key in own:
            raise ValueError("duplicate_production_order_association")
        own[order.key] = row
    return own


def limit_for(order, reference, rates, lower, upper, observed_bounds):
    proportion = Decimal(order.shares) / reference.shares
    band = auction_participation_band(Decimal(order.shares), Decimal(reference.shares))
    raw = auction_limit_price(
        reference.price_ticks / 100, .01, rates[band],
        buy=order.side == "BUY", lower=lower / 100, upper=upper / 100,
    )
    # Equity instruments use a one-cent tick. Price uses positive half-away rounding.
    price = math.floor(raw * 100 + .5 + 1e-9)
    if observed_bounds is not None and not observed_bounds[0] <= price <= observed_bounds[1]:
        raise ValueError("candidate_outside_observed_price_bounds")
    return replace(order, price_ticks=price), band, float(proportion)


def snapshot_ms(row):
    return local_ms(row["snapshot_ns"]) if row["snapshot_ns"] not in (None, "null") else None


def validate_limits(rows):
    result = defaultdict(set)
    for row in rows:
        if all(row[name] for name in ("pre_close", "down_limit", "up_limit")):
            result[row["date"], row["symbol"]].add(tuple(
                ticks(row[name]) for name in ("pre_close", "down_limit", "up_limit")))
    return {key: next(iter(values)) for key, values in result.items() if len(values) == 1}


def replay_group(rows, order_rows, trade_rows, limits, previous_close, average_ms, rates):
    exchange = rows[0]["stock_code"][-2:]
    book, tape = reconstruct_book(exchange, order_rows, trade_rows)
    observed_bounds = None
    if limits is None:
        # Actual accepted limit orders establish an interval contained in the
        # exchange bands. Reprice only when clamping provably has no effect.
        close, lower, upper = previous_close, 0, math.inf
        prices = [order.price_ticks for order in book.values()]
        observed_bounds = min(prices), max(prices)
    else:
        close, lower, upper = limits
    tape_prices = {price for price, *_ in tape}
    if len(tape_prices) != 1:
        raise ValueError("missing_or_ambiguous_tape_open")
    tape_price = next(iter(tape_prices))
    tape_volume = sum(qty for _, _, _, qty in tape)
    tape_by_order = tape_fills(tape)
    actual = uncross(list(book.values()), exchange, close)
    if (actual.price_ticks, actual.shares) != (tape_price, tape_volume):
        raise ValueError("baseline_open_or_volume_mismatch")
    own = identify_orders(rows, book, tape_by_order)
    for key, row in own.items():
        if sum(actual.fill_sizes(key)) != row["auction_fill_qty"]:
            raise ValueError("baseline_own_fill_mismatch")
    without_own = uncross([order for key, order in book.items() if key not in own], exchange, close)

    references = {}
    unavailable = {}
    details = {}
    for key, row in own.items():
        order = book[key]
        snapshot = snapshot_ms(row)
        if snapshot is None:
            raise ValueError("missing_snapshot_time")
        if not time_ms("09:15:00") <= snapshot < min(OPEN_MS, local_ms(row["decision_ns"]), order.time_ms):
            raise ValueError("snapshot_not_before_submission")
        detail = {
            "date": row["trade_date"], "symbol": row["stock_code"], "order_id": row["client_order_id"],
            "side": order.side, "submitted_shares": order.shares, "actual_fill": row["auction_fill_qty"],
            "actual_limit_ticks": order.price_ticks, "actual_open_ticks": tape_price,
            "without_own_ticks": without_own.price_ticks, "snapshot_ms": snapshot,
            "avg_snapshot_ms": min(average_ms, local_ms(row["decision_ns"]) - 1, order.time_ms - 1),
            "logged_virtual_ticks": ticks(row["virtual_price"]) if row["virtual_price"] else None,
            "logged_virtual_shares": row["virtual_qty"],
            "snapshot_age_ms": local_ms(row["decision_ns"]) - snapshot,
        }
        details[key] = detail
        for label in ("snapshot", "avg_snapshot"):
            cutoff = detail[f"{label}_ms"]
            try:
                prefix_book, _ = reconstruct_book(exchange, order_rows, trade_rows, cutoff_ms=cutoff + 1)
                reference = uncross(list(prefix_book.values()), exchange, close)
                if reference.price_ticks is None:
                    raise ValueError("missing_virtual_cross")
                references[key, label] = reference
            except ValueError as exc:
                unavailable.setdefault(label, str(exc))
        if not detail["logged_virtual_ticks"] or not detail["logged_virtual_shares"]:
            unavailable["recorded"] = "missing_recorded_indicative_book"
        elif row["reference_price"] and ticks(row["reference_price"]) != detail["logged_virtual_ticks"]:
            unavailable["recorded"] = "recorded_book_does_not_match_reference_price"
        else:
            references[key, "recorded"] = AuctionResult(
                detail["logged_virtual_ticks"], detail["logged_virtual_shares"], ())

    group = {
        "date": rows[0]["trade_date"], "symbol": rows[0]["stock_code"], "orders": len(own),
        "actual_open_ticks": tape_price, "actual_open_volume": tape_volume,
        "without_own_ticks": without_own.price_ticks, "without_own_volume": without_own.shares,
        "price_limit_source": "accepted_order_bounds" if observed_bounds else "exchange_limits",
    }
    for label in REPRICED_ARMS:
        new = None
        quotes = {}
        if label not in unavailable:
            try:
                quotes = {key: limit_for(book[key], references[key, label], rates, lower, upper, observed_bounds)
                          for key in own}
                candidate_book = book | {key: quote[0] for key, quote in quotes.items()}
                new = uncross(list(candidate_book.values()), exchange, close)
            except ValueError as exc:
                unavailable[label] = str(exc)
        open_price = new.price_ticks if new is not None else None
        group[f"{label}_open_ticks"] = open_price
        group[f"{label}_open_volume"] = new.shares if new is not None else None
        group[f"{label}_unavailable_reason"] = unavailable.get(label)
        for key, detail in details.items():
            order, band, proportion = quotes.get(key, (None, None, None))
            reference = references.get((key, label))
            detail.update({
                f"{label}_limit_ticks": order.price_ticks if order is not None else None,
                f"{label}_band": BANDS[band] if band is not None else None,
                f"{label}_bp": rates[band] if band is not None else None,
                f"{label}_participation": proportion,
                f"{label}_virtual_ticks": reference.price_ticks if reference is not None else None,
                f"{label}_virtual_shares": reference.shares if reference is not None else None,
                f"{label}_open_ticks": open_price,
                f"{label}_fill": sum(new.fill_sizes(key)) if new is not None else None,
                f"{label}_unavailable_reason": unavailable.get(label),
            })
    return group, list(details.values())


def metrics(groups, rows, label):
    new_key = f"{label}_open_ticks"
    fill_key = f"{label}_fill"
    # Zero volume is a completed replay without a cross. None means the arm was unavailable.
    available_groups = [row for row in groups if row[f"{label}_open_volume"] is not None]
    rows = [row for row in rows if row[fill_key] is not None]
    total_qty = sum(row["submitted_shares"] for row in rows)
    filled_qty = sum(row[fill_key] for row in rows)
    matched_actual_qty = sum(row["actual_fill"] for row in rows)
    changes = [abs(row[new_key] - row["without_own_ticks"]) / row["without_own_ticks"] * 10000
               for row in available_groups if row[new_key] is not None and row["without_own_ticks"] is not None]
    open_changes = [(row[new_key] - row["actual_open_ticks"]) / row["actual_open_ticks"] * 10000
                    for row in available_groups if row[new_key] is not None]
    return {
        "evaluated_orders": len(rows),
        "evaluated_order_shares": total_qty,
        "evaluated_symbol_days": len(available_groups),
        "unavailable_symbol_days": len(groups) - len(available_groups),
        "symbols_with_price_comparison": len(changes),
        "shares": filled_qty,
        "share_fill_rate": filled_qty / total_qty if total_qty else None,
        "matched_actual_shares": matched_actual_qty,
        "matched_actual_share_fill_rate": matched_actual_qty / total_qty if total_qty else None,
        "share_fill_rate_delta_pp": (filled_qty - matched_actual_qty) * 100 / total_qty if total_qty else None,
        "any_fill": sum(r[fill_key] > 0 for r in rows),
        "fully_filled": sum(r[fill_key] == r["submitted_shares"] for r in rows),
        "orders_more_fill": sum(r[fill_key] > r["actual_fill"] for r in rows),
        "orders_less_fill": sum(r[fill_key] < r["actual_fill"] for r in rows),
        "symbols_with_impact": sum(bp > 0 for bp in changes),
        "symbols_open_changed_vs_actual": sum(bp != 0 for bp in open_changes),
        "symbols_no_open": sum(row[new_key] is None for row in available_groups),
        "symbols_auction_created_vs_without_own": sum(
            row["without_own_ticks"] is None and row[new_key] is not None for row in available_groups),
        "mean_abs_impact_bp": mean(changes) if changes else None,
        "max_abs_impact_bp": max(changes, default=None),
    }


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="", encoding="utf-8-sig") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    else:
        path.write_text("")


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True,
                        help="Frozen orders.json, limits.json and date_exchange_kind.jsonl extracts")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bps", type=float, nargs=4, default=AUCTION_PARTICIPATION_DEFAULT_BPS,
                        metavar=("UP_TO_1", "UP_TO_10", "UP_TO_100", "ABOVE_100"))
    args = parser.parse_args()
    if any(not math.isfinite(value) or value < 0 for value in args.bps):
        parser.error("--bps requires four finite non-negative values")
    orders = json.loads((args.input / "orders.json").read_text())
    if not orders:
        parser.error("No production 59-second orders in the input")
    limits = validate_limits(json.loads((args.input / "limits.json").read_text()))
    closes_path = args.input / "previous_closes.json"
    closes = {(row["date"], row["symbol"]): ticks(row["pre_close"])
              for row in json.loads(closes_path.read_text())} if closes_path.is_file() else {}
    events = load_events(args.input)
    by_symbol = defaultdict(list)
    for order in orders:
        by_symbol[order["trade_date"], order["stock_code"]].append(order)
    timestamps = [stamp for row in orders if (stamp := snapshot_ms(row)) is not None]
    if not timestamps:
        parser.error("No recorded snapshot timestamps")
    avg = round(mean(timestamps))
    groups, rows, excluded = [], [], []
    for key, group_orders in sorted(by_symbol.items()):
        order_events, trade_events = (events.get((*key, kind)) for kind in ("orders", "trades"))
        try:
            if not order_events or not trade_events:
                raise ValueError("missing_L2_order_or_trade_stream")
            if key not in limits and key not in closes:
                raise ValueError("missing_price_limits_and_previous_close")
            group, new_rows = replay_group(
                group_orders, order_events, trade_events, limits.get(key), closes.get(key), avg, args.bps)
        except ValueError as exc:
            excluded.extend({"date": key[0], "symbol": key[1], "order_id": r["client_order_id"],
                             "side": r["side"], "status": r["status"], "reason": str(exc)} for r in group_orders)
            continue
        groups.append(group)
        rows.extend(new_rows)

    comparable_rows = [r for r in rows if r["snapshot_fill"] is not None and r["avg_snapshot_fill"] is not None]
    comparable_groups = [g for g in groups if g["snapshot_open_volume"] is not None
                         and g["avg_snapshot_open_volume"] is not None]
    result = {
        "timezone": "Asia/Shanghai", "date_range": [min(r["trade_date"] for r in orders),
                                                   max(r["trade_date"] for r in orders)],
        "bps": dict(zip(BANDS, args.bps)),
        "production_orders": len(orders), "production_status": Counter(r["status"] for r in orders),
        "replayed_orders": len(rows), "replayed_symbol_days": len(groups),
        "excluded_orders": len(excluded), "exclusion_reasons": Counter(r["reason"] for r in excluded),
        "price_limit_source": Counter(g["price_limit_source"] for g in groups),
        "snapshot_clock_ms": {"min": min(timestamps), "mean": avg, "max": max(timestamps)},
        "banded_orders": {label: Counter(r[f"{label}_band"] for r in rows if r[f"{label}_band"] is not None)
                          for label in REPRICED_ARMS},
        "snapshot_l2_exact_px": sum(r["snapshot_virtual_ticks"] is not None
                                    and r["snapshot_virtual_ticks"] == r["logged_virtual_ticks"] for r in rows),
        "snapshot_l2_exact_qty": sum(r["snapshot_virtual_shares"] is not None
                                     and r["snapshot_virtual_shares"] == r["logged_virtual_shares"] for r in rows),
        "different_limit_under_mean": sum(r["snapshot_limit_ticks"] != r["avg_snapshot_limit_ticks"]
                                        for r in comparable_rows),
        "different_fill_under_mean": sum(r["snapshot_fill"] != r["avg_snapshot_fill"] for r in comparable_rows),
        "different_open_under_mean": sum(g["snapshot_open_ticks"] != g["avg_snapshot_open_ticks"]
                                        for g in comparable_groups),
        "input_sha256": {p.name: sha256(p)
                         for p in sorted(args.input.iterdir()) if p.suffix in (".json", ".jsonl")},
        "source_sha256": {p.name: sha256(p) for p in (
            Path(__file__), Path(__file__).with_name("opening_uncross.py"),
            Path(__file__).resolve().parents[2] / "strategies" / "opening_auction.py",
        )},
        "arms": {label: metrics(groups, rows, label)
                 for label in ("actual", *REPRICED_ARMS)},
    }
    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output / "orders.csv", rows)
    write_csv(args.output / "open_prices.csv", groups)
    write_csv(args.output / "excluded.csv", excluded)
    (args.output / "summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: val for key, val in result.items() if key != "input_sha256"},
                     ensure_ascii=False, indent=2))
    if not rows:
        raise SystemExit("No production orders passed baseline validation")


if __name__ == "__main__":
    main()
