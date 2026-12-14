#!/usr/bin/env python3
"""Strategy-tuning parameters loaded from a YAML config file.

The live entrypoints (``lives/live_qmt_target_model_predictions.py``,
``lives/live_bigqmt_target_model_predictions.py``) and the backtest runner
(``backtests/target_model_predictions/run_backtest.py``) all build the same
``TargetModelPredictionsStrategyConfig``. The scalar knobs that feed that config
(``max_positions``, ``stop_loss``, ``risk_manager_*``, ``trading_windows``, ...)
used to be threaded through argparse + env-var defaults in each entrypoint. They
now live in a single YAML file located via ``--config``; this module is the
shared loader.

Runtime data fields (``instrument_ids``, ``bar_types``, ``signals_by_date``, the
calendars, ``initial_last_closes``, ...) are NOT here — they are loaded from
ClickHouse at build time. Node/infra params (account id, redis, clickhouse,
logging, metrics) stay on CLI/env.
"""
from __future__ import annotations

from dataclasses import dataclass
from dataclasses import fields
from decimal import Decimal
from typing import Any


def _to_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value).replace(",", ""))


def _to_prefix_tuple(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        return tuple(item.strip() for item in value.split(",") if item.strip())
    return tuple(str(item) for item in value)


@dataclass(frozen=True)
class StrategyParams:
    """Scalar strategy-tuning parameters shared by live and backtest.

    Defaults mirror ``TargetModelPredictionsStrategyConfig`` /
    ``TargetQuantityStrategyConfig`` so an empty/partial YAML behaves exactly as
    the pre-config-file code did.
    """

    # Position sizing / rotation
    # NOTE: max_positions and timezone_name are intentionally NOT here — they are
    # consumed at startup before the strategy is built (universe query, log-file
    # naming), so they stay CLI/env args (--max-positions, --exchange-timezone).
    max_position_percent: float = 0.03
    stop_loss: float = 0.1
    trailing_take_profit: float = 0.0
    trailing_take_profit_start: float = 0.0
    auto_replan_enabled: bool = True
    price_limit_replan_windows: str | None = None
    scheduled_replan_times: tuple[str, ...] = ()
    task_orchestration_config: str = "configs/task_orchestration.yaml"
    min_listed_days: int = 120
    consecutive_up_limit_days: int = 3
    max_open_gap_up: float = 0.05
    holding_days: int = 10  # backtest rebalance cadence; unused by target-timer live path
    initial_cash: Decimal = Decimal("1000000")

    # Order lifecycle / cash gating
    resubmit_check_interval_secs: float = 0.5
    process_targets_interval_secs: float = 2.0
    submission_book_max_age_secs: float = 4.0
    cancel_book_max_age_secs: float = 4.0
    same_side_price_improvement_threshold: Decimal = Decimal("20")
    price_mismatch_cancel_delay_secs: float = 30.0
    partial_fill_cancel_grace_secs: float = 300.0
    partial_fill_notional_threshold: Decimal = Decimal("30000")
    small_leaves_notional_threshold: Decimal = Decimal("20000")
    price_trend_effect_enabled: bool = True
    price_trend_window_secs: float = 10.0
    price_trend_threshold_bps: float = 20.0
    price_trend_max_bps: float = 40.0
    price_trend_confirmation_strength: float = 0.5
    price_trend_book_max_age_secs: float = 2.0
    price_trend_min_timeout_multiplier: float = 0.3
    price_trend_max_offset_multiplier: float = 3.0
    cash_buffer_percent: float = 0.0
    target_cash_buffer_percent: float = 0.05
    order_slice_notional: Decimal = Decimal("300000")
    continuous_buy_min_notional: Decimal = Decimal("10000")
    limit_stop_mode: str = "freeze_symbol"
    leave_non_targets: bool = False  # -> exit_non_targets = not leave_non_targets
    stop_time: str = "14:55"

    # Target weight planning / risk manager
    target_weight_planner: str = "risk_manager"
    target_weight_planner_error_policy: str = "raise"
    local_exit_authoritative: bool = True
    risk_manager_base_url: str = "http://127.0.0.1:8000"
    risk_manager_risk_model_id: str = "cn_a_basic_constraints_integer_lots"
    alpha_model_id: str = ""  # experiment ID; required, set via strategy.yaml
    risk_manager_mode: str = "live"  # backtest configs set this to "backtest"
    risk_manager_timeout_secs: float = 10.0

    # Universe name filtering
    excluded_name_prefixes: tuple[str, ...] = ("*ST", "ST", "退市")

    # Exchange windows (timezone_name stays on CLI as --exchange-timezone)
    trading_windows: str = "09:29-11:30,13:00-14:55"
    exchange_trading_windows: str = "09:30-11:30,13:00-14:55"
    execution_windows: str = "14:30-14:55"
    exchange_execution_windows: str = "14:30-14:55"
    cancel_windows: str = "09:30-11:30,13:00-14:57"
    exchange_cancel_windows: str = "09:30-11:30,13:00-14:57"
    preopen_latency_execution_enabled: bool = False
    preopen_latency_max_advance_ms: int = 3000
    preopen_latency_fixed_advance_ms: int = 50

    # Opening call auction; independent of continuous execution windows.
    auction_enabled: bool = True
    auction_start_time: str = "09:24:01"
    auction_execution_time: str = "09:24:58"
    auction_submit_cutoff: str = "09:25:00"
    auction_buy_offset_bps: float = 80.0
    auction_sell_offset_bps: float = 50.0
    auction_participation_bps: tuple[float, ...] = ()
    auction_commission_rate: float = 0.000085
    auction_minimum_fee: float = 5.0
    auction_min_buy_notional: Decimal = Decimal("10000")
    auction_min_partial_sell_notional: Decimal = Decimal("10000")

    # Full-tick snapshot
    full_tick_refresh_secs: float = 1.0
    full_tick_prefetch_time: str = "09:27"

    # Whole-market (京沪深A) full-tick snapshot: fetched once at startup, at
    # whole_market_full_tick_time daily, then every whole_market_full_tick_interval_secs
    # while the whole-market refresh window is open. The final refresh deliberately
    # runs after the trading window ends; the recorder exports only after it succeeds.
    whole_market_full_tick_enabled: bool = True
    whole_market_full_tick_time: str = "09:26"
    whole_market_full_tick_interval_secs: float = 600.0
    whole_market_refresh_windows: str = "09:26-11:30,13:00-15:00"
    whole_market_final_refresh_time: str = "15:01"

    # Order tagging (live)
    order_id_tag: str = "001"

    # Logging sample rates
    trade_tick_log_sample_rate: float = 0.0
    # Depth is always logged at 09:20-09:35 and 14:55-15:05; this rate applies otherwise.
    order_book_depth_log_sample_rate: float = 0.0

    def __post_init__(self) -> None:
        from strategies.cancellation import validate_cancel_config
        from strategies.opening_auction import validate_auction_config
        from strategies.replan_triggers import (
            normalize_scheduled_replan_times,
            validate_price_limit_replan_windows,
        )

        if not isinstance(self.task_orchestration_config, str) or not self.task_orchestration_config.strip():
            raise ValueError("task_orchestration_config must name a configuration file; orchestration is required")
        validate_cancel_config(self)
        validate_auction_config(self)
        validate_price_limit_replan_windows(self.price_limit_replan_windows)
        object.__setattr__(self, "scheduled_replan_times",
                           normalize_scheduled_replan_times(self.scheduled_replan_times))
        if not isinstance(self.auto_replan_enabled, bool):
            raise ValueError("auto_replan_enabled must be a boolean")
        if int(self.consecutive_up_limit_days) < 0:
            raise ValueError("consecutive_up_limit_days must be non-negative")
        if not 0.0 <= float(self.max_open_gap_up) <= 1.0:
            raise ValueError("max_open_gap_up must be between 0 and 1")
        if float(self.submission_book_max_age_secs) < 0:
            raise ValueError("submission_book_max_age_secs must be non-negative")
        if float(self.cancel_book_max_age_secs) < 0:
            raise ValueError("cancel_book_max_age_secs must be non-negative")
        if self.same_side_price_improvement_threshold < 0:
            raise ValueError("same_side_price_improvement_threshold must be non-negative")
        if float(self.price_mismatch_cancel_delay_secs) < 0:
            raise ValueError("price_mismatch_cancel_delay_secs must be non-negative")
        if float(self.partial_fill_cancel_grace_secs) < 0:
            raise ValueError("partial_fill_cancel_grace_secs must be non-negative")
        if self.partial_fill_notional_threshold < 0:
            raise ValueError("partial_fill_notional_threshold must be non-negative")
        if self.small_leaves_notional_threshold < 0:
            raise ValueError("small_leaves_notional_threshold must be non-negative")
        minimum = Decimal(str(self.continuous_buy_min_notional))
        if not minimum.is_finite() or minimum < 0:
            raise ValueError("continuous_buy_min_notional must be finite and non-negative")
        if float(self.price_trend_window_secs) <= 0:
            raise ValueError("price_trend_window_secs must be positive")
        if float(self.price_trend_threshold_bps) < 0:
            raise ValueError("price_trend_threshold_bps must be non-negative")
        if float(self.price_trend_max_bps) <= float(self.price_trend_threshold_bps):
            raise ValueError("price_trend_max_bps must be greater than price_trend_threshold_bps")
        if not 0.0 <= float(self.price_trend_confirmation_strength) <= 1.0:
            raise ValueError("price_trend_confirmation_strength must be between 0 and 1")
        if float(self.price_trend_book_max_age_secs) < 0:
            raise ValueError("price_trend_book_max_age_secs must be non-negative")
        if not 0.0 < float(self.price_trend_min_timeout_multiplier) <= 1.0:
            raise ValueError("price_trend_min_timeout_multiplier must be in (0, 1]")
        if float(self.price_trend_max_offset_multiplier) < 1.0:
            raise ValueError("price_trend_max_offset_multiplier must be at least 1")
        if int(self.preopen_latency_max_advance_ms) < 0:
            raise ValueError("preopen_latency_max_advance_ms must be non-negative")
        if int(self.preopen_latency_fixed_advance_ms) < 0:
            raise ValueError("preopen_latency_fixed_advance_ms must be non-negative")

    @property
    def exit_non_targets(self) -> bool:
        """Whether to sell holdings absent from the latest target weights."""
        return not self.leave_non_targets

    def pretty(self, *, source: str | None = None) -> str:
        """Render the params as an aligned, boxed table for startup logging."""
        return "\n".join(self.pretty_lines(source=source))

    def pretty_lines(self, *, source: str | None = None) -> list[str]:
        """Return the boxed-table rendering as a list of lines.

        Emitting line-by-line lets a Nautilus ``Logger`` prefix each row with its
        timestamp/component instead of dumping one multi-line blob.
        """
        rows: list[tuple[str, str]] = []
        for f in fields(self):
            value = getattr(self, f.name)
            if isinstance(value, tuple):
                value = ", ".join(str(item) for item in value)
            rows.append((f.name, str(value)))
        # Include the derived flag so the effective config is visible at a glance.
        rows.append(("exit_non_targets (derived)", str(self.exit_non_targets)))

        key_width = max(len(key) for key, _ in rows)
        val_width = max(len(val) for _, val in rows)
        title = "StrategyParams"
        if source:
            title = f"{title} ({source})"
        inner_width = max(key_width + val_width + 3, len(title))

        border = "+" + "-" * (inner_width + 2) + "+"
        lines = [border, f"| {title.ljust(inner_width)} |", border]
        for key, val in rows:
            padded = f"{key.ljust(key_width)} : {val.ljust(val_width)}"
            lines.append(f"| {padded.ljust(inner_width)} |")
        lines.append(border)
        return lines

    def log(self, logger: Any, *, source: str | None = None) -> None:
        """Emit the boxed table to a Nautilus ``Logger`` (one ``info`` per line).

        ``logger`` is a ``nautilus_trader.common.component.Logger`` — e.g.
        ``node.get_logger()`` or ``Logger("StrategyParams")``.
        """
        from nautilus_trader.common.enums import LogColor

        for line in self.pretty_lines(source=source):
            logger.info(line, color=LogColor.CYAN)

    @classmethod
    def from_yaml(cls, path: str | None) -> "StrategyParams":
        """Load strategy params from a YAML file.

        Unknown keys raise ``ValueError`` (typos fail loudly). Missing keys fall
        back to the field defaults above. ``order_slice_notional`` /
        ``initial_cash`` are coerced to ``Decimal`` and ``excluded_name_prefixes``
        to a tuple.
        """
        if not path:
            raise ValueError(
                "No strategy config file provided. Pass --config <path> "
                "(or set STRATEGY_CONFIG_FILE).",
            )

        import yaml  # lazy: importing this dataclass must not require PyYAML

        with open(path, encoding="utf-8") as handle:
            raw = yaml.safe_load(handle) or {}
        if not isinstance(raw, dict):
            raise ValueError(f"Strategy config {path!r} must be a YAML mapping, got {type(raw).__name__}.")

        known = {f.name for f in fields(cls)}
        unknown = sorted(set(raw) - known)
        if unknown:
            raise ValueError(
                f"Unknown strategy config key(s) in {path!r}: {', '.join(unknown)}. "
                f"Known keys: {', '.join(sorted(known))}.",
            )

        data = dict(raw)
        for name in (
            "order_slice_notional",
            "continuous_buy_min_notional",
            "auction_min_buy_notional",
            "auction_min_partial_sell_notional",
            "initial_cash",
            "partial_fill_notional_threshold",
            "small_leaves_notional_threshold",
            "same_side_price_improvement_threshold",
        ):
            if name in data:
                data[name] = _to_decimal(data[name])
        if "excluded_name_prefixes" in data:
            data["excluded_name_prefixes"] = _to_prefix_tuple(data["excluded_name_prefixes"])
        if "auction_participation_bps" in data:
            bands = data["auction_participation_bps"]
            if not isinstance(bands, (list, tuple)):
                raise ValueError("auction_participation_bps must be a sequence")
            data["auction_participation_bps"] = tuple(bands)

        return cls(**data)
