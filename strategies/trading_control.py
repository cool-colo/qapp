"""
Standalone manual trading-control state and logic for the target-quantity strategy.

`TradingController` owns the manual-pause flag and the manual-sell orchestration so
that this operational concern is not entangled with the strategy's convergence
engine. It is driven from the live-node control-server thread and talks to the
strategy through the narrow ``TradingControlHost`` protocol below — it never reaches
into strategy internals directly.

Thread-safety: the controller publishes an immutable pause state to the strategy.
``manual_sell`` serializes its target mutation against
the trading thread's convergence via the host's convergence lock (acquired blocking
with a timeout so a manual sell is not silently dropped mid-convergence), releases it
before requesting convergence (the host re-acquires the same non-reentrant lock), and
uses a manual trigger so the sell runs even while paused.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Protocol
from typing import runtime_checkable

from strategies.convergence import ConvergenceTrigger


@runtime_checkable
class TradingControlHost(Protocol):
    """The minimal strategy surface the controller drives.

    Implemented by ``TargetQuantityStrategy``. Keeping this interface small keeps the
    strategy free of control-specific logic — it exposes only convergence primitives.
    """

    # Convergence serialization lock (a non-reentrant ``threading.Lock``).
    control_converge_lock: threading.Lock

    def control_set_target_updates_paused_flag(self, paused: bool) -> None:
        """Set the guard that freezes automatic target acceptance (refresh/snapshot)."""

    def control_target_updates_paused(self) -> bool:
        """Return whether automatic target acceptance is currently frozen."""

    def control_replanning_blocked(self) -> bool:
        """Manual trades cannot bypass the temporary replanning gate."""

    def control_current_targets(self) -> dict[str, Decimal]:
        """Return a copy of the current per-instrument target quantities."""

    def control_open_long_quantities(self) -> dict[str, Decimal]:
        """Return held long quantities (instrument_id -> qty > 0) from the cache."""

    def control_sellable_quantity(self, instrument_id: str) -> Decimal | None:
        """Return the broker-reconciled sellable quantity, or None if unknown."""

    def control_clock_date(self) -> date:
        """Return the strategy clock's current trading date."""

    def control_apply_targets(
        self,
        targets: dict[str, Decimal],
        target_date: date,
        reason: str,
    ) -> None:
        """Push a new target map (does not itself force convergence while paused)."""

    def control_converge(
        self,
        current_date: date,
        trigger: ConvergenceTrigger,
    ) -> None:
        """Run one typed convergence pass (re-acquires the lock)."""

    def control_log(self, message: str) -> None:
        """Emit an informational log line through the strategy logger."""


# Reason strings recorded on the manual targets / audit log. Distinct from daily and
# hourly refresh reasons so a manual sell never collides with them (and is naturally
# superseded by the next refresh — matching the "no restore" semantics).
SELL_REASON = "manual_sell"
SELL_ALL_REASON = "manual_sell_all"


@dataclass(frozen=True)
class TradingPause:
    indefinite: bool = False
    pause_date: date | None = None

    def mode(self, current_date: date) -> str:
        if self.indefinite:
            return "indefinite"
        if self.pause_date == current_date:
            return "today"
        return "running"


class TradingController:
    """Owns manual-pause state and manual-sell orchestration for one strategy."""

    def __init__(self, host: TradingControlHost, lock_timeout: float = 5.0) -> None:
        self._host = host
        self._lock_timeout = lock_timeout
        self._pause_state = (TradingPause(), 0)
        self._pause_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Pause / resume
    # ------------------------------------------------------------------
    @property
    def pause(self) -> TradingPause:
        return self._pause_state[0]

    def set_pause(self, pause: TradingPause) -> None:
        paused = self._is_paused(pause)
        with self._pause_lock:
            generation = self._pause_state[1]
            self._pause_state = (pause, generation + 1 if paused else generation)
        self._host.control_log(
            f"trading pause set: indefinite={pause.indefinite} date={pause.pause_date}"
        )

    def pause_snapshot(self) -> tuple[bool, int]:
        pause, generation = self._pause_state
        return self._is_paused(pause), generation

    def is_paused(self) -> bool:
        return self._is_paused(self.pause)

    def _is_paused(self, pause: TradingPause) -> bool:
        return pause.indefinite or (
            pause.pause_date is not None and pause.pause_date == self._host.control_clock_date()
        )

    # ------------------------------------------------------------------
    # Pause / resume automatic target updates
    # ------------------------------------------------------------------
    def set_target_updates_paused(self, paused: bool) -> None:
        """Freeze/unfreeze automatic target acceptance in the host.

        While set, the daily/hourly refresh and snapshot recorder cannot overwrite the
        target map — but ``manual_sell`` still applies its own targets (it bypasses the
        guard). Use it to hold automatic refreshes off while operating manually, so a
        refresh cannot clobber a manual sell mid-flight.
        """
        self._host.control_set_target_updates_paused_flag(bool(paused))
        self._host.control_log(f"target_updates_paused set to {bool(paused)}")

    def is_target_updates_paused(self) -> bool:
        return self._host.control_target_updates_paused()

    # ------------------------------------------------------------------
    # Manual sell
    # ------------------------------------------------------------------
    def sell(self, instrument_ids: list[str] | None, reason: str) -> dict:
        """
        Sell held sellable quantity for the given instruments (or all holdings).

        For a per-name sell (``instrument_ids`` given), copies the current target
        map and lowers only the requested holdings to ``held - sellable`` (keeping
        any non-sellable remainder), preserving every other instrument's target.

        For sell-all (``instrument_ids is None``), builds the target map from
        scratch — every held name is targeted to its non-sellable remainder (0 when
        fully sellable) and nothing else is targeted. It deliberately does NOT copy
        the current targets: doing so left positive targets for names not yet held,
        which convergence then bought. Sell-all must leave the book flat.

        Then pushes the new target and requests manual convergence — bypassing the manual-pause
        flag for this one action without clearing it. There is no restore: the next
        daily/hourly target refresh repopulates targets.

        Instruments whose sellable quantity is unknown (reconciler has no value yet)
        are skipped and recorded rather than sold at an unknown quantity.
        """
        target_only = instrument_ids is not None
        requested = {str(iid) for iid in (instrument_ids or [])}

        lock = self._host.control_converge_lock
        # Serialize the target mutation against the trading thread's convergence.
        acquired = lock.acquire(timeout=self._lock_timeout)
        if not acquired:
            raise TimeoutError("manual_sell could not acquire convergence lock")
        try:
            if self._host.control_replanning_blocked():
                from strategies.replanning import ReplanningBusyError
                raise ReplanningBusyError("manual trading is blocked while replanning")
            held = self._host.control_open_long_quantities()

            if target_only:
                affected_ids = [iid for iid in requested if iid in held]
                missing = sorted(requested.difference(held))
                # Per-name sell: preserve every other instrument's target and lower
                # only the requested holdings below.
                new_targets: dict[str, Decimal] = self._host.control_current_targets()
            else:
                affected_ids = sorted(held)
                missing = []
                # Sell-all: build the target map from scratch so it targets zero for
                # everything. Copying the current targets here left positive targets
                # for names not yet held, which convergence then bought — the sell-all
                # must leave the book flat, never long anything.
                new_targets = {}

            affected: list[str] = []
            skipped: list[dict] = []
            for iid_text in affected_ids:
                held_qty = held[iid_text]
                sellable = self._host.control_sellable_quantity(iid_text)
                if sellable is None:
                    skipped.append({"instrument_id": iid_text, "reason": "sellable_unknown"})
                    continue
                remainder = held_qty - Decimal(str(sellable))
                if remainder < 0:
                    remainder = Decimal(0)
                new_targets[iid_text] = remainder
                affected.append(iid_text)

            for iid_text in missing:
                skipped.append({"instrument_id": iid_text, "reason": "not_held"})

            current_date = self._host.control_clock_date()
        finally:
            # Release before applying targets / requesting convergence — the host
            # re-acquires this same non-reentrant lock in both.
            lock.release()

        if affected:
            self._host.control_apply_targets(
                new_targets,
                target_date=current_date,
                reason=reason,
            )
            # apply_targets' own convergence early-returns while paused. The manual
            # trigger type carries the explicit pause-bypass and blocking-lock policy.
            trigger = (
                ConvergenceTrigger.MANUAL_SELL_ALL
                if reason == SELL_ALL_REASON
                else ConvergenceTrigger.MANUAL_SELL
            )
            self._host.control_converge(current_date=current_date, trigger=trigger)

        return {
            "affected": affected,
            "target_qty": {iid: int(new_targets[iid]) for iid in affected},
            "skipped": skipped,
        }
