from __future__ import annotations

import json
from datetime import date
from datetime import datetime
from datetime import timezone
from decimal import Decimal
from typing import Any
from typing import Iterable
from typing import Mapping
from typing import Sequence
from zoneinfo import ZoneInfo

from backtests.result_writers.live_records import AFTER_TRADING
from backtests.result_writers.live_records import BEFORE_AUCTION
from backtests.result_writers.live_records import BEFORE_TRADING
from backtests.result_writers.live_records import CONTINUOUS_TRADING
from backtests.result_writers.live_records import LiveAssetSnapshotRecord
from backtests.result_writers.live_records import LiveOrderEventRecord
from backtests.result_writers.live_records import LiveOrderDecisionRecord
from backtests.result_writers.live_records import LiveOrderRecord
from backtests.result_writers.live_records import LivePositionSnapshotRecord
from backtests.result_writers.live_records import LivePreopenLatencyProbeRecord
from backtests.result_writers.live_records import LiveStockTickSnapshotRecord
from backtests.result_writers.live_records import LiveTargetRecord
from backtests.result_writers.live_records import LiveTradeRecord
from backtests.result_writers.live_records import LiveWholeMarketSnapshotSummary
from backtests.result_writers.live_records import SOURCE_LIVE
from backtests.result_writers.live_records import WHOLE_MARKET
from strategies.position_cost import CostFill
from strategies.position_cost import PositionCheckpoint


CREATE_TARGET_PLAN_SQL = """
CREATE TABLE IF NOT EXISTS `live_target_plan` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `account_id` VARCHAR(64) NOT NULL,
  `trader_id` VARCHAR(64) NOT NULL,
  `trade_date` DATE NOT NULL,
  `request_id` VARCHAR(128) NOT NULL,
  `source` VARCHAR(24) NOT NULL,
  `status` VARCHAR(24) NOT NULL,
  `target_version` VARCHAR(128) NULL,
  `payload` JSON NOT NULL,
  `updated_at` DATETIME(6) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_plan_request` (`account_id`,`trader_id`,`request_id`),
  KEY `idx_plan_latest` (`account_id`,`trader_id`,`trade_date`,`status`,`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _json_dumps(value: Mapping[str, Any] | None) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=_json_default)


def _timestamp(value: datetime | None) -> datetime:
    return value or datetime.now()


REALTIME_ORDER_STATUS_COLUMNS = (
    "initialized_at",
    "denied_at",
    "emulated_at",
    "released_at",
    "submitted_at",
    "accepted_at",
    "rejected_at",
    "canceled_at",
    "expired_at",
    "triggered_at",
    "pending_update_at",
    "pending_cancel_at",
    "partially_filled_at",
    "filled_at",
)


class _SingleConnectionEngine:
    """
    Minimal engine shim wrapping one already-open DB-API connection.

    Used only by ``LiveSnapshotWriter.for_testing`` so tests can inject a mock
    connection while the runtime code still goes through the real
    ``raw_connection()`` -> cursor -> close path. ``raw_connection`` hands back the
    same underlying connection every time; ``close()`` on it is intercepted so
    returning a connection to this "pool" does not close the mock, matching how a
    real pool recycles connections.
    """

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def raw_connection(self):
        return _NonClosingConnection(self._connection)

    def dispose(self) -> None:
        close = getattr(self._connection, "close", None)
        if close is not None:
            close()


class _NonClosingConnection:
    """Proxy that forwards everything to the wrapped connection but no-ops ``close``."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def close(self) -> None:  # returning to the "pool" must not close the mock
        return None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)



# DDL kept alongside the writer so a fresh deployment can bootstrap the schema.
# All statements are idempotent (IF NOT EXISTS) and match the frozen record shapes
# in live_records.py. QMT authoritative columns carry no prefix; Nautilus
# comparison columns carry the nt_ prefix.
CREATE_TABLES_SQL = (
    """
CREATE TABLE IF NOT EXISTS `live_asset_snapshot` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `snapshot_type` VARCHAR(24)  NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `status`        VARCHAR(24)  NOT NULL DEFAULT 'ok',
  `total_asset`     DECIMAL(20,4) NULL,
  `market_value`    DECIMAL(20,4) NULL,
  `cash`            DECIMAL(20,4) NULL,
  `available_cash`  DECIMAL(20,4) NULL,
  `frozen_cash`     DECIMAL(20,4) NULL,
  `nt_equity`         DECIMAL(20,4) NULL,
  `nt_market_value`   DECIMAL(20,4) NULL,
  `nt_balance_total`  DECIMAL(20,4) NULL,
  `nt_balance_free`   DECIMAL(20,4) NULL,
  `nt_balance_locked` DECIMAL(20,4) NULL,
  `nt_unrealized_pnl` DECIMAL(20,4) NULL,
  `nt_realized_pnl`   DECIMAL(20,4) NULL,
  `source`        VARCHAR(24)  NOT NULL DEFAULT 'live',
  `qmt_raw`       JSON         NULL,
  `nt_raw`        JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_asset` (`account_id`,`trader_id`,`trade_date`,`snapshot_type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_position_snapshot` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `snapshot_type` VARCHAR(24)  NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `status`        VARCHAR(24)  NOT NULL DEFAULT 'ok',
  `instrument_id` VARCHAR(32)  NOT NULL,
  `stock_code`    VARCHAR(16)  NOT NULL,
  `volume`         BIGINT       NULL,
  `can_use_volume` BIGINT       NULL,
  `avg_price`      DECIMAL(20,4) NULL,
  `open_price`     DECIMAL(20,4) NULL,
  `close_price`    DECIMAL(20,4) NULL,
  `market_value`   DECIMAL(20,4) NULL,
  `nt_net_qty`        BIGINT       NULL,
  `nt_avg_px_open`    DECIMAL(20,4) NULL,
  `nt_market_value`   DECIMAL(20,4) NULL,
  `nt_last_price`     DECIMAL(20,4) NULL,
  `nt_unrealized_pnl` DECIMAL(20,4) NULL,
  `source`        VARCHAR(24)  NOT NULL DEFAULT 'live',
  `qmt_raw`       JSON         NULL,
  `nt_raw`        JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_position` (`account_id`,`trader_id`,`trade_date`,`snapshot_type`,`instrument_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_stock_tick_snapshot` (
  `id`                    BIGINT        NOT NULL AUTO_INCREMENT,
  `trade_date`            DATE          NOT NULL,
  `write_time`            DATETIME      NOT NULL,
  `snapshot_type`         VARCHAR(24)   NOT NULL,
  `instrument_id`         VARCHAR(32)   NOT NULL,
  `stock_code`            VARCHAR(16)   NOT NULL,
  `name`                  VARCHAR(64)   NULL,
  `market_status`         VARCHAR(24)   NULL,
  `last_price`            DECIMAL(20,4) NULL,
  `open`                  DECIMAL(20,4) NULL,
  `high`                  DECIMAL(20,4) NULL,
  `low`                   DECIMAL(20,4) NULL,
  `last_close`            DECIMAL(20,4) NULL,
  `amount`                DECIMAL(24,4) NULL,
  `volume`                BIGINT        NULL,
  `pvolume`               BIGINT        NULL,
  `open_int`              BIGINT        NULL,
  `last_settlement_price` DECIMAL(20,4) NULL,
  `created_at`            DATETIME      NOT NULL,
  `schema_version`        INT           NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_stock_tick` (`trade_date`,`snapshot_type`,`instrument_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_preopen_latency_probe` (
  `id`                    BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`            DATE         NOT NULL,
  `account_id`            VARCHAR(64)  NOT NULL,
  `trader_id`             VARCHAR(64)  NOT NULL,
  `source`                VARCHAR(32)  NOT NULL,
  `instrument_id`         VARCHAR(32)  NOT NULL,
  `ts_event_ns`           BIGINT       NOT NULL,
  `ts_init_ns`            BIGINT       NOT NULL,
  `observed_ns`           BIGINT       NOT NULL,
  `event_to_init_ms`      BIGINT       NOT NULL,
  `init_to_observed_ms`   BIGINT       NOT NULL,
  `applied_advance_ms`    BIGINT       NOT NULL,
  `fixed_advance_ms`      BIGINT       NOT NULL DEFAULT 0,
  `scheduled_time`        DATETIME(6)  NOT NULL,
  `created_at`            DATETIME(6)  NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_preopen_latency_probe` (`account_id`,`trader_id`,`trade_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_target_portfolio` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `snapshot_type` VARCHAR(24)  NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `signal_date`   DATE         NULL,
  `asset_snapshot_id` BIGINT   NULL,
  `position_snapshot_id` BIGINT NULL,
  `total_asset`   DECIMAL(20,4) NULL,
  `investable_asset` DECIMAL(20,4) NULL,
  `request_id`    VARCHAR(128) NULL,
  `target_version` VARCHAR(128) NULL,
  `status`        VARCHAR(24)  NOT NULL DEFAULT 'ok',
  `instrument_id` VARCHAR(32)  NOT NULL,
  `stock_code`    VARCHAR(16)  NOT NULL,
  `target_weight` DECIMAL(12,8) NULL,
  `open_price`    DECIMAL(20,4) NULL,
  `price_source`  VARCHAR(16)  NULL,
  `target_qty`    BIGINT       NULL,
  `current_qty`   BIGINT       NULL,
  `score`         DECIMAL(20,8) NULL,
  `expected_return` DECIMAL(20,8) NULL,
  `is_locked`     BOOLEAN      NULL,
  `reason`        VARCHAR(64)  NULL,
  `extra`         JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_target` (`account_id`,`trader_id`,`trade_date`,`signal_date`,`snapshot_type`,`instrument_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_order` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `client_order_id` VARCHAR(64) NOT NULL,
  `venue_order_id`  VARCHAR(64) NULL,
  `instrument_id` VARCHAR(32)  NOT NULL,
  `signal_date`   DATE         NULL,
  `stock_code`    VARCHAR(16)  NULL,
  `side`          VARCHAR(8)   NULL,
  `source`        VARCHAR(16)  NOT NULL DEFAULT 'live',
  `order_type`    VARCHAR(16)  NULL,
  `limit_price`   DECIMAL(20,4) NULL,
  `quantity`      BIGINT       NULL,
  `filled_qty`    BIGINT       NULL DEFAULT 0,
  `avg_fill_price` DECIMAL(20,4) NULL,
  `status`        VARCHAR(24)  NOT NULL,
  `target_qty`    BIGINT       NULL,
  `target_version` VARCHAR(128) NULL,
  `open_price`    DECIMAL(20,4) NULL,
  `book_snapshot` JSON         NULL,
  `reason`        VARCHAR(64)  NULL,
  `order_time`    DATETIME     NULL,
  `qmt_raw`       JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `updated_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order` (`account_id`,`trader_id`,`client_order_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_trade` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `trade_id`      VARCHAR(64)  NOT NULL,
  `client_order_id` VARCHAR(64) NOT NULL,
  `venue_order_id`  VARCHAR(64) NULL,
  `instrument_id` VARCHAR(32)  NOT NULL,
  `stock_code`    VARCHAR(16)  NULL,
  `side`          VARCHAR(8)   NULL,
  `source`        VARCHAR(16)  NOT NULL DEFAULT 'live',
  `price`         DECIMAL(20,4) NULL,
  `quantity`      BIGINT       NULL,
  `amount`        DECIMAL(20,4) NULL,
  `commission`    DECIMAL(20,4) NULL,
  `trade_time`    DATETIME     NULL,
  `strategy_id`   VARCHAR(128) NULL,
  `qmt_raw`       JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_trade` (`account_id`,`trader_id`,`trade_date`,`trade_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_order_realtime` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `client_order_id` VARCHAR(64) NOT NULL,
  `venue_order_id`  VARCHAR(64) NULL,
  `instrument_id` VARCHAR(32)  NOT NULL,
  `signal_date`   DATE         NULL,
  `stock_code`    VARCHAR(16)  NULL,
  `side`          VARCHAR(8)   NULL,
  `source`        VARCHAR(16)  NOT NULL DEFAULT 'live',
  `order_type`    VARCHAR(16)  NULL,
  `limit_price`   DECIMAL(20,4) NULL,
  `quantity`      BIGINT       NULL,
  `filled_qty`    BIGINT       NULL DEFAULT 0,
  `avg_fill_price` DECIMAL(20,4) NULL,
  `status`        VARCHAR(24)  NOT NULL,
  `initialized_at` DATETIME    NULL,
  `denied_at`      DATETIME    NULL,
  `emulated_at`    DATETIME    NULL,
  `released_at`    DATETIME    NULL,
  `submitted_at`   DATETIME    NULL,
  `accepted_at`    DATETIME    NULL,
  `rejected_at`    DATETIME    NULL,
  `canceled_at`    DATETIME    NULL,
  `expired_at`     DATETIME    NULL,
  `triggered_at`   DATETIME    NULL,
  `pending_update_at` DATETIME NULL,
  `pending_cancel_at` DATETIME NULL,
  `partially_filled_at` DATETIME NULL,
  `filled_at`      DATETIME    NULL,
  `target_qty`    BIGINT       NULL,
  `target_version` VARCHAR(128) NULL,
  `open_price`    DECIMAL(20,4) NULL,
  `book_snapshot` JSON         NULL,
  `reason`        VARCHAR(64)  NULL,
  `order_time`    DATETIME     NULL,
  `qmt_raw`       JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `updated_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order_realtime` (`account_id`,`trader_id`,`trade_date`,`client_order_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_order_event` (
  `id`                 BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`         DATE         NOT NULL,
  `account_id`         VARCHAR(64)  NOT NULL,
  `trader_id`          VARCHAR(64)  NOT NULL,
  `event_id`           VARCHAR(64)  NOT NULL,
  `event_type`         VARCHAR(32)  NOT NULL,
  `client_order_id`    VARCHAR(64)  NOT NULL,
  `venue_order_id`     VARCHAR(64)  NULL,
  `instrument_id`      VARCHAR(32)  NOT NULL,
  `stock_code`         VARCHAR(16)  NULL,
  `side`               VARCHAR(8)   NULL,
  `order_type`         VARCHAR(24)  NULL,
  `limit_price`        DECIMAL(20,4) NULL,
  `quantity`           BIGINT       NULL,
  `filled_qty`         BIGINT       NOT NULL DEFAULT 0,
  `avg_fill_price`     DECIMAL(20,4) NULL,
  `status`             VARCHAR(32)  NOT NULL,
  `trade_id`           VARCHAR(64)  NULL,
  `last_fill_price`    DECIMAL(20,4) NULL,
  `last_fill_qty`      BIGINT       NULL,
  `broker_event_time`  DATETIME(6)  NULL,
  `broker_event_ns`    BIGINT       NULL,
  `broker_time_kind`   VARCHAR(24)  NOT NULL,
  `local_event_time`   DATETIME(6)  NULL,
  `local_event_ns`     BIGINT       NULL,
  `local_received_time` DATETIME(6) NOT NULL,
  `persisted_at`       DATETIME(6)  NOT NULL,
  `reconciliation`     BOOLEAN      NOT NULL DEFAULT FALSE,
  `signal_date`        DATE         NULL,
  `target_qty`         BIGINT       NULL,
  `target_version`     VARCHAR(128) NULL,
  `reason`             TEXT         NULL,
  `book_snapshot`      JSON         NULL,
  `raw_info`           JSON         NULL,
  `schema_version`     INT          NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order_event` (`account_id`,`trader_id`,`event_id`),
  KEY `ix_order_event_stock_time`
      (`account_id`,`trader_id`,`trade_date`,`stock_code`,`local_received_time`),
  KEY `ix_order_event_client`
      (`account_id`,`trader_id`,`trade_date`,`client_order_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_order_decision` (
  `id`                      BIGINT        NOT NULL AUTO_INCREMENT,
  `trade_date`              DATE          NOT NULL,
  `account_id`              VARCHAR(64)   NOT NULL,
  `trader_id`               VARCHAR(64)   NOT NULL,
  `decision_id`             VARCHAR(64)   NOT NULL,
  `parent_decision_id`      VARCHAR(64)   NULL,
  `intent_id`               VARCHAR(64)   NOT NULL,
  `order_chain_id`          VARCHAR(64)   NULL,
  `client_order_id`         VARCHAR(64)   NULL,
  `trigger_client_order_id` VARCHAR(64)   NULL,
  `decision_type`           VARCHAR(32)   NOT NULL,
  `decision_status`         VARCHAR(24)   NOT NULL,
  `reason_code`             VARCHAR(64)   NOT NULL,
  `instrument_id`           VARCHAR(32)   NOT NULL,
  `stock_code`              VARCHAR(16)   NULL,
  `side`                    VARCHAR(8)    NULL,
  `signal_date`             DATE          NULL,
  `target_version`          VARCHAR(128)  NULL,
  `target_qty`              BIGINT        NULL,
  `current_qty`             BIGINT        NULL,
  `delta_qty`               BIGINT        NULL,
  `order_qty`               BIGINT        NULL,
  `order_price`             DECIMAL(20,4) NULL,
  `policy_name`             VARCHAR(64)   NULL,
  `context_version`         INT           NOT NULL DEFAULT 1,
  `context`                 JSON          NULL,
  `decision_time`           DATETIME(6)   NOT NULL,
  `decision_ns`             BIGINT        NOT NULL,
  `persisted_at`            DATETIME(6)   NOT NULL,
  `schema_version`          INT           NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order_decision` (`account_id`,`trader_id`,`decision_id`),
  KEY `ix_decision_client`
      (`account_id`,`trader_id`,`trade_date`,`client_order_id`,`decision_time`),
  KEY `ix_decision_trigger`
      (`account_id`,`trader_id`,`trade_date`,`trigger_client_order_id`),
  KEY `ix_decision_chain`
      (`account_id`,`trader_id`,`trade_date`,`order_chain_id`,`decision_time`),
  KEY `ix_decision_intent`
      (`account_id`,`trader_id`,`trade_date`,`intent_id`,`decision_time`),
  KEY `ix_decision_stock_time`
      (`account_id`,`trader_id`,`trade_date`,`stock_code`,`decision_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_trade_realtime` (
  `id`            BIGINT       NOT NULL AUTO_INCREMENT,
  `trade_date`    DATE         NOT NULL,
  `write_time`    DATETIME     NOT NULL,
  `account_id`    VARCHAR(64)  NOT NULL,
  `trader_id`     VARCHAR(64)  NOT NULL,
  `trade_id`      VARCHAR(64)  NOT NULL,
  `client_order_id` VARCHAR(64) NOT NULL,
  `venue_order_id`  VARCHAR(64) NULL,
  `instrument_id` VARCHAR(32)  NOT NULL,
  `stock_code`    VARCHAR(16)  NULL,
  `side`          VARCHAR(8)   NULL,
  `source`        VARCHAR(16)  NOT NULL DEFAULT 'live',
  `price`         DECIMAL(20,4) NULL,
  `quantity`      BIGINT       NULL,
  `amount`        DECIMAL(20,4) NULL,
  `commission`    DECIMAL(20,4) NULL,
  `trade_time`    DATETIME     NULL,
  `strategy_id`   VARCHAR(128) NULL,
  `qmt_raw`       JSON         NULL,
  `created_at`    DATETIME     NOT NULL,
  `schema_version` INT         NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_trade_realtime` (`account_id`,`trader_id`,`trade_date`,`trade_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
    """
CREATE TABLE IF NOT EXISTS `live_task_action` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `trade_date` DATE NOT NULL,
  `account_id` VARCHAR(64) NOT NULL,
  `trader_id` VARCHAR(64) NOT NULL,
  `instance_id` VARCHAR(36) NOT NULL,
  `sequence` BIGINT NOT NULL,
  `action_ns` BIGINT NOT NULL,
  `task_id` VARCHAR(64) NOT NULL,
  `run_id` VARCHAR(64) NOT NULL,
  `action` VARCHAR(40) NOT NULL,
  `reason` TEXT NOT NULL,
  `target_version` VARCHAR(128) NULL,
  `evidence` JSON NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_task_action` (`account_id`, `trader_id`, `instance_id`, `sequence`),
  KEY `ix_task_action_day` (`account_id`, `trader_id`, `trade_date`, `action_ns`),
  KEY `ix_task_action_task` (`account_id`, `trader_id`, `trade_date`, `task_id`, `action_ns`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
""",
)


class LiveSnapshotWriter:
    """
    Persist live daily snapshots (assets, positions, held-stock ticks), frozen
    portfolio targets, broker-authoritative order/trade snapshots, and real-time
    Nautilus order/trade events into the ``live_*`` MySQL schema. Broker snapshots use
    ``live_order`` / ``live_trade``; event-stream records use the separate
    ``live_order_realtime`` / ``live_trade_realtime`` tables.

    Kept independent of the backtest ``backtest_*`` writer: the live tables carry a
    snapshot_type and account/trader identity rather than an experiment id, and hold
    both QMT authoritative fields (unprefixed) and Nautilus comparison fields (nt_).
    All writes use ``ON DUPLICATE KEY UPDATE`` so re-running before/after-trading is
    idempotent and order status updates overwrite prior rows.
    """

    _target_portfolio_table = "live_target_portfolio"

    def __init__(
        self,
        engine=None,
        connect_kwargs: Mapping[str, Any] | None = None,
        commit: bool = True,
        create_tables: bool = True,
        logger: Any | None = None,
        target_portfolio_table: str = "live_target_portfolio",
    ) -> None:
        self._logger = logger
        self._target_portfolio_table = self._validated_identifier(target_portfolio_table)
        # Keep the connect kwargs for reference/debugging. The engine below builds
        # each pooled connection from them via pymysql; the pool (not this class)
        # owns connection lifecycle and health.
        self._connect_kwargs = dict(connect_kwargs or {})
        # A SQLAlchemy engine wrapping a thread-safe QueuePool over pymysql. Every DB
        # op checks out its own connection and returns it, so concurrent callers on
        # different threads (e.g. a LiveClock timer thread vs. the node event loop)
        # never share a socket. This is what fixes the "Packet sequence number wrong"
        # protocol corruption that a single shared pymysql connection suffered under
        # concurrent access.
        self._engine = engine or self._create_engine(self._connect_kwargs)
        self._commit = commit
        if create_tables:
            self.create_tables()

    @classmethod
    def from_pymysql_kwargs(
        cls,
        *,
        logger: Any,
        target_portfolio_table: str = "live_target_portfolio",
        create_tables: bool = True,
        **connect_kwargs: Any,
    ) -> "LiveSnapshotWriter":
        return cls(
            connect_kwargs=connect_kwargs,
            logger=logger,
            target_portfolio_table=target_portfolio_table,
            create_tables=create_tables,
        )

    @classmethod
    def for_testing(
        cls,
        connection: Any,
        commit: bool = False,
        logger: Any | None = None,
        target_portfolio_table: str = "live_target_portfolio",
    ) -> "LiveSnapshotWriter":
        """
        Build a writer around an already-constructed (mock) connection without touching
        a live DB. The connection is wrapped in a minimal single-connection engine shim
        so the runtime code path (``raw_connection()`` -> cursor -> close) is exercised
        exactly as it is against a real pool.
        """
        writer = cls.__new__(cls)
        writer._logger = logger
        writer._connect_kwargs = {}
        writer._engine = _SingleConnectionEngine(connection)
        writer._commit = commit
        writer._target_portfolio_table = writer._validated_identifier(target_portfolio_table)
        return writer

    def set_logger(self, logger: Any) -> None:
        """Attach a runtime logger, typically the Nautilus node/actor logger."""
        self._logger = logger

    def _log_info(self, message: str, *args: Any) -> None:
        self._logger.info(message % args if args else message)

    def _log_warning(self, message: str, *args: Any) -> None:
        self._logger.warning(message % args if args else message)

    @staticmethod
    def _create_engine(connect_kwargs: Mapping[str, Any], *, pool_size: int = 5, max_overflow: int = 5):
        try:
            import pymysql  # noqa: F401  (validates the driver is importable)
        except ImportError as exc:
            raise ImportError("pymysql is required to write live snapshots to MySQL") from exc
        try:
            from sqlalchemy import create_engine
            from sqlalchemy.pool import QueuePool
        except ImportError as exc:
            raise ImportError(
                "sqlalchemy is required to write live snapshots to MySQL"
            ) from exc

        kwargs = dict(connect_kwargs)

        def _creator():
            import pymysql

            return pymysql.connect(**kwargs)

        # `mysql+pymysql://` only supplies the dialect (so pool_pre_ping can issue a
        # dialect-appropriate liveness check); the actual connection comes from
        # `_creator`, reusing the exact pymysql kwargs the caller passed. pool_pre_ping
        # transparently discards a connection the server closed while idle and opens a
        # fresh one on checkout, replacing the old hand-rolled reconnect logic.
        return create_engine(
            "mysql+pymysql://",
            creator=_creator,
            poolclass=QueuePool,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_pre_ping=True,
            pool_recycle=3600,
        )

    def execution_audit_writer(self) -> "LiveSnapshotWriter":
        kwargs = {**self._connect_kwargs, "connect_timeout": 2, "read_timeout": 2, "write_timeout": 2}
        return LiveSnapshotWriter(
            engine=self._create_engine(kwargs, pool_size=1, max_overflow=0),
            create_tables=False,
        )

    def close(self) -> None:
        dispose = getattr(self._engine, "dispose", None)
        if dispose is not None:
            dispose()
        self._engine = None

    def create_tables(self) -> None:
        self._execute(CREATE_TARGET_PLAN_SQL, ())
        for statement in CREATE_TABLES_SQL:
            if "CREATE TABLE IF NOT EXISTS `live_target_portfolio`" in statement:
                statement = statement.replace(
                    "`live_target_portfolio`",
                    self._target_table_sql,
                )
            self._execute(statement, ())
        self._ensure_target_columns()
        self._ensure_position_columns()
        self._ensure_order_columns()
        self._ensure_realtime_order_columns()
        self._ensure_trade_columns()
        self._ensure_trade_indexes()
        self._ensure_stock_tick_columns()
        self._ensure_preopen_latency_columns()
        self._ensure_target_indexes()
        self.initialize_target_plan_archive()

    def create_target_table(self) -> None:
        self._execute(CREATE_TARGET_PLAN_SQL, ())
        statement = next(
            value
            for value in CREATE_TABLES_SQL
            if "CREATE TABLE IF NOT EXISTS `live_target_portfolio`" in value
        )
        self._execute(
            statement.replace("`live_target_portfolio`", self._target_table_sql),
            (),
        )
        self._ensure_target_columns()
        self._ensure_target_indexes()
        self.initialize_target_plan_archive()

    def initialize_target_plan_archive(self) -> None:
        """One-time, idempotent conversion of pre-archive target projections."""
        rows = self._query(
            "SELECT t.`account_id`,t.`trader_id`,t.`trade_date`,t.`signal_date`,"
            "t.`snapshot_type`,t.`target_version`,t.`reason`,t.`instrument_id`,t.`target_qty`,t.`extra` "
            f"FROM {self._target_table_sql} t WHERE NOT EXISTS (SELECT 1 FROM `live_target_plan` p "
            "WHERE p.`account_id`=t.`account_id` AND p.`trader_id`=t.`trader_id` "
            "AND p.`trade_date`=t.`trade_date`) ORDER BY t.`id`", (),
        )
        groups: dict[tuple, list] = {}
        for row in rows:
            account, trader, day, signal, snapshot = row[:5]
            groups.setdefault((account, trader, day, signal, snapshot), []).append(row)
        chosen: dict[tuple, tuple] = {}
        for key in groups:
            scope = key[:3]
            if scope not in chosen or key[4] == BEFORE_TRADING:
                chosen[scope] = key
        for scope, key in chosen.items():
            batch = groups[key]
            version = batch[-1][5] or f"migrated-{key[2]}"
            quantities = {row[7]: int(row[8]) for row in batch if row[8] is not None}
            extras = {}
            for row in batch:
                extra = row[9]
                extras[row[7]] = json.loads(extra) if isinstance(extra, str) else extra or {}
            payload = {"request_id": f"migration-{key[2]}", "source": "migration",
                       "status": "committed", "trading_date": str(key[2]),
                       "quantities": quantities, "version": version,
                       "reason": batch[-1][6] or "loaded_target",
                       "signal_date": str(key[3]) if key[3] else None, "target_extra": extras}
            self.write_planning_attempt(scope[0], scope[1], key[2], payload)

    def write_planning_attempt(self, account_id: str, trader_id: str, trade_date: date,
                               payload: dict[str, Any], records: Sequence[LiveTargetRecord] = (),
                               *, execution_timezone: str = "Asia/Shanghai") -> None:
        """Commit the archive and its current projection on the same connection."""
        updated_at = datetime.now(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)
        row = {"account_id": account_id, "trader_id": trader_id, "trade_date": trade_date,
               "request_id": payload["request_id"], "source": payload["source"],
               "status": payload["status"], "target_version": payload.get("version"),
               "payload": _json_dumps({**payload, "execution_timezone": execution_timezone}),
               "updated_at": updated_at}
        sql, params = self._upsert_command("live_target_plan", row,
                                           key_columns=("account_id", "trader_id", "request_id"))
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(sql, params)
                if payload["status"] == "committed" and payload["source"] != "migration":
                    # Replace the entire current projection, including removed
                    # names and an empty target. Historical versions stay archived.
                    cursor.execute(f"DELETE FROM {self._target_table_sql} WHERE `account_id`=%s "
                                   "AND `trader_id`=%s AND `trade_date`=%s", (account_id, trader_id, trade_date))
                    if records:
                        target_rows = [self._target_row(record) for record in records]
                        target_sql, _ = self._upsert_command(
                            self._target_portfolio_table, target_rows[0],
                            key_columns=("account_id", "trader_id", "trade_date", "signal_date",
                                         "snapshot_type", "instrument_id"), preserve_columns=("created_at",))
                        cursor.executemany(target_sql, [tuple(value.values()) for value in target_rows])
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def load_auction_quantity_snapshot(self, account_id: str, trader_id: str,
                                       trade_date: date, model_id: str) -> dict[str, Any] | None:
        rows = self._query(
            "SELECT `payload` FROM `live_target_plan` WHERE `account_id`=%s AND `trader_id`=%s "
            "AND `trade_date`=%s AND JSON_UNQUOTE(JSON_EXTRACT(`payload`, "
            "'$.inputs.auction_quantity_snapshot_model'))=%s ORDER BY `id` ASC LIMIT 1",
            (account_id, trader_id, trade_date, model_id),
        )
        if not rows:
            return None
        payload = rows[0][0]
        return json.loads(payload) if isinstance(payload, str) else dict(payload)

    def load_committed_target_plan(self, account_id: str, trader_id: str,
                                   trade_date: date) -> dict[str, Any] | None:
        rows = self._query("SELECT `payload` FROM `live_target_plan` WHERE `account_id`=%s "
                           "AND `trader_id`=%s AND `trade_date`=%s AND `status`='committed' "
                           "ORDER BY `id` DESC LIMIT 1", (account_id, trader_id, trade_date))
        if not rows:
            return None
        result = rows[0][0]
        result = json.loads(result) if isinstance(result, str) else dict(result)
        if result.get("signal_date"):
            result["signal_date"] = date.fromisoformat(result["signal_date"])
        return result



    def load_strategy_today_fills(self, account_id: str, trader_id: str, trade_date: date,
                                 strategy_id: str) -> list[dict[str, Any]]:
        """Load actual trades by ID; reconciliation-only event rows are audit data."""
        audit_rows = self._query(
            "SELECT `trade_id`,`instrument_id`,MAX(`reconciliation`=FALSE) FROM `live_order_event` "
            "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s "
            "AND `event_type`='OrderFilled' AND `trade_id` IS NOT NULL "
            "GROUP BY `trade_id`,`instrument_id`", (account_id, trader_id, trade_date),
        )
        reconciliation_only = {(str(tid), iid) for tid, iid, actual in audit_rows if not actual}
        trades = {}
        for table in ("live_trade", "live_trade_realtime"):
            rows = self._query(f"SELECT t.`trade_id`,t.`instrument_id`,t.`side`,t.`quantity` FROM `{table}` t "
                               "WHERE t.`account_id`=%s AND t.`trader_id`=%s AND t.`trade_date`=%s "
                               "AND t.`strategy_id`=%s AND t.`side` IN ('buy','sell') AND t.`quantity`>0",
                               (account_id, trader_id, trade_date, strategy_id))
            # Broker snapshots contain actual venue trades. Retain them even if
            # their real fill was replayed only through reconciliation on restart.
            trades.update({str(row[0]): row[1:] for row in rows
                           if table == "live_trade" or (str(row[0]), row[1]) not in reconciliation_only})
        return [{"trade_id": tid, "instrument_id": iid, "side": side, "quantity": quantity}
                for tid, (iid, side, quantity) in trades.items()]

    def initialize_strategy_trade_scope(self, account_id: str, trader_id: str, strategy_id: str) -> None:
        """Assign old records under the deployment's one-strategy-per-account invariant."""
        for table in ("live_trade", "live_trade_realtime"):
            self._execute(f"UPDATE `{table}` SET `strategy_id`=%s WHERE `account_id`=%s "
                          "AND `trader_id`=%s AND `strategy_id` IS NULL", (strategy_id, account_id, trader_id))

    def load_position_cost_history(
        self, account_id: str, trader_id: str, strategy_id: str, trading_date: date,
        instrument_ids: list[str], timezone_name: str,
    ) -> tuple[dict[str, list[PositionCheckpoint]], dict[str, list[CostFill]]]:
        """Load flat anchors, subsequent position checks and persisted executions."""
        if not instrument_ids:
            return {}, {}
        marks = ", ".join(["%s"] * len(instrument_ids))
        scoped = (account_id, trader_id)
        rows = self._query(
            f"""
            SELECT s.trade_date, s.snapshot_type, p.instrument_id, p.volume, p.status, p.source
            FROM live_asset_snapshot s
            LEFT JOIN live_position_snapshot p
              ON p.account_id=s.account_id AND p.trader_id=s.trader_id
             AND p.trade_date=s.trade_date AND p.snapshot_type=s.snapshot_type
             AND p.instrument_id IN ({marks})
            WHERE s.account_id=%s AND s.trader_id=%s AND s.status='ok' AND s.source=%s
              AND ((s.snapshot_type=%s AND s.trade_date<=%s AND TIME(s.write_time)<'09:25:00')
                OR (s.snapshot_type=%s AND s.trade_date<%s AND TIME(s.write_time)>='15:00:00'))
              AND (s.market_value=0 OR EXISTS (
                   SELECT 1 FROM live_position_snapshot v
                   WHERE v.account_id=s.account_id AND v.trader_id=s.trader_id
                     AND v.trade_date=s.trade_date AND v.snapshot_type=s.snapshot_type
                     AND v.status='ok' AND v.source=s.source AND v.volume>0))
            """,
            (*instrument_ids, *scoped, SOURCE_LIVE, BEFORE_AUCTION, trading_date,
             AFTER_TRADING, trading_date),
        )
        snapshots: dict[tuple[date, bool], dict[str, int | None]] = {}
        for day, snapshot_type, iid, volume, status, source in rows:
            positions = snapshots.setdefault((day, snapshot_type == AFTER_TRADING), {})
            if iid is not None:
                positions[iid] = int(volume) if status == "ok" and source == SOURCE_LIVE and volume is not None else None
        checkpoints: dict[str, list[PositionCheckpoint]] = {}
        starts = {}
        for iid in instrument_ids:
            points = [
                PositionCheckpoint(day, after_close, positions.get(iid, 0))
                for (day, after_close), positions in snapshots.items()
                if positions.get(iid, 0) is not None
            ]
            anchor = max((point for point in points if point.quantity == 0), default=None)
            if anchor is not None:
                checkpoints[iid] = [point for point in points if point >= anchor]
                starts[iid] = anchor
        if not starts:
            return checkpoints, {}

        marks = ", ".join(["%s"] * len(starts))
        scope = (*scoped, min(point.trade_date for point in starts.values()), trading_date, *starts)
        audit_rows = self._query(
            f"""
            SELECT trade_date, instrument_id, trade_id, MAX(reconciliation=FALSE),
                   MIN(CASE WHEN reconciliation=FALSE AND broker_time_kind='trade_time'
                            THEN broker_event_ns END)
            FROM live_order_event
            WHERE account_id=%s AND trader_id=%s AND trade_date BETWEEN %s AND %s
              AND instrument_id IN ({marks}) AND event_type='OrderFilled' AND trade_id IS NOT NULL
            GROUP BY trade_date, instrument_id, trade_id
            """,
            scope,
        )
        audit = {(day, iid, str(tid)): (actual, ts) for day, iid, tid, actual, ts in audit_rows}
        trades: dict[tuple[date, str, str], CostFill] = {}
        local_timezone = ZoneInfo(timezone_name)
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        for table in ("live_trade", "live_trade_realtime"):
            trade_rows = self._query(
                f"""
                SELECT trade_date, instrument_id, trade_id, side, quantity, price, trade_time
                FROM `{table}`
                WHERE account_id=%s AND trader_id=%s AND trade_date BETWEEN %s AND %s
                  AND instrument_id IN ({marks}) AND strategy_id=%s
                """,
                (*scope, strategy_id),
            )
            for day, iid, trade_id, side, quantity, price, trade_time in trade_rows:
                if (day, False) < (starts[iid].trade_date, starts[iid].after_close):
                    continue
                key = day, iid, str(trade_id)
                actual, timestamp_ns = audit.get(key, (True, None))
                if table == "live_trade_realtime" and not actual:
                    continue
                if timestamp_ns is None and trade_time is not None:
                    delta = trade_time.replace(tzinfo=local_timezone) - epoch
                    timestamp_ns = ((delta.days * 86400 + delta.seconds) * 10**9
                                    + delta.microseconds * 1000)
                fill = CostFill(day, str(trade_id), timestamp_ns, side,
                                None if quantity is None else Decimal(quantity),
                                None if price is None else Decimal(price))
                existing = trades.get(key)
                if existing is None:
                    trades[key] = fill
                elif (existing.side, existing.quantity, existing.price) != (fill.side, fill.quantity, fill.price):
                    # A duplicate with conflicting economics makes the replay unverifiable.
                    trades[key] = CostFill(day, str(trade_id), timestamp_ns, None, None, None)
                elif existing.timestamp_ns is None:
                    trades[key] = fill
        fills: dict[str, list[CostFill]] = {}
        for (_, iid, _), fill in trades.items():
            fills.setdefault(iid, []).append(fill)
        return checkpoints, fills

    @property
    def _target_table_sql(self) -> str:
        return self._quote_identifier(self._target_portfolio_table)

    def _ensure_target_columns(self) -> None:
        """
        Add columns introduced after the table was first created. ``CREATE TABLE IF NOT
        EXISTS`` never alters an existing table, so older deployments miss the newer
        target columns; add them idempotently. Failures only warn (best-effort).
        """
        additions = {
            "position_snapshot_id": "BIGINT NULL",
            "investable_asset": "DECIMAL(20,4) NULL",
            "price_source": "VARCHAR(16) NULL",
            "current_qty": "BIGINT NULL",
            "expected_return": "DECIMAL(20,8) NULL",
            "is_locked": "BOOLEAN NULL",
        }
        try:
            existing = {
                str(row[0])
                for row in self._query(f"SHOW COLUMNS FROM {self._target_table_sql}", ())
            }
        except Exception:
            return
        for column, ddl in additions.items():
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE {self._target_table_sql} ADD COLUMN `{column}` {ddl}",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_position_columns(self) -> None:
        """
        Add position columns introduced after the initial live_position_snapshot
        deployment. Best-effort only.
        """
        additions = {
            "open_price": "DECIMAL(20,4) NULL",
            "close_price": "DECIMAL(20,4) NULL",
        }
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_position_snapshot`", ())
            }
        except Exception:
            return
        for column, ddl in additions.items():
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE `live_position_snapshot` ADD COLUMN `{column}` {ddl}",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_stock_tick_columns(self) -> None:
        """
        Add tick-snapshot columns introduced after the initial
        live_stock_tick_snapshot deployment. Best-effort only.
        """
        additions = {
            "name": "VARCHAR(64) NULL",
        }
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_stock_tick_snapshot`", ())
            }
        except Exception:
            return
        for column, ddl in additions.items():
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE `live_stock_tick_snapshot` ADD COLUMN `{column}` {ddl}",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_preopen_latency_columns(self) -> None:
        """Add latency-audit columns introduced after the probe table."""
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_preopen_latency_probe`", ())
            }
        except Exception:
            return
        if "fixed_advance_ms" in existing:
            return
        try:
            self._execute(
                "ALTER TABLE `live_preopen_latency_probe` "
                "ADD COLUMN `fixed_advance_ms` BIGINT NOT NULL DEFAULT 0 "
                "AFTER `applied_advance_ms`",
                (),
            )
        except Exception:
            pass

    def _ensure_order_columns(self) -> None:
        """
        Add order columns introduced after the initial live_order deployment.
        Failures only warn implicitly via the caller's best-effort behavior.
        """
        additions = {
            "signal_date": "DATE NULL",
            "target_qty": "BIGINT NULL",
            "open_price": "DECIMAL(20,4) NULL",
            "book_snapshot": "JSON NULL",
            # Distinguishes QMT after-close backfilled rows (``fallback``) from live
            # msgbus rows (``live``).
            "source": "VARCHAR(16) NOT NULL DEFAULT 'live'",
            # QMT-recorded委托时间.
            "order_time": "DATETIME NULL",
        }
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_order`", ())
            }
        except Exception:
            return
        if "target_weight" in existing and "target_qty" not in existing:
            try:
                self._execute(
                    "ALTER TABLE `live_order` CHANGE COLUMN `target_weight` `target_qty` BIGINT NULL",
                    (),
                )
                existing.remove("target_weight")
                existing.add("target_qty")
            except Exception:
                # Fall back to the additive path below when rename/type-change is not allowed.
                pass
        for column, ddl in additions.items():
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE `live_order` ADD COLUMN `{column}` {ddl}",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_trade_columns(self) -> None:
        """Add strategy attribution and existing source columns idempotently."""
        for table in ("live_trade", "live_trade_realtime"):
            columns = self._query("SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                                  "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s "
                                  "AND COLUMN_NAME='strategy_id'", (table,))
            if not columns:
                self._execute(f"ALTER TABLE `{table}` ADD COLUMN `strategy_id` VARCHAR(128) NULL", ())
        additions = {
            # See _ensure_order_columns: marks QMT-reconstructed rows.
            "source": "VARCHAR(16) NOT NULL DEFAULT 'live'",
        }
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_trade`", ())
            }
        except Exception:
            return
        for column, ddl in additions.items():
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE `live_trade` ADD COLUMN `{column}` {ddl}",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_realtime_order_columns(self) -> None:
        """Add per-status event timestamps to the real-time order table."""
        try:
            existing = {
                str(row[0])
                for row in self._query("SHOW COLUMNS FROM `live_order_realtime`", ())
            }
        except Exception:
            return
        for column in REALTIME_ORDER_STATUS_COLUMNS:
            if column in existing:
                continue
            try:
                self._execute(
                    f"ALTER TABLE `live_order_realtime` ADD COLUMN `{column}` DATETIME NULL",
                    (),
                )
            except Exception:
                # Concurrent add or insufficient privilege — leave as-is.
                pass

    def _ensure_trade_indexes(self) -> None:
        """Keep broker trade identity scoped to its trading date."""
        expected = ("account_id", "trader_id", "trade_date", "trade_id")
        try:
            rows = self._query("SHOW INDEX FROM `live_trade`", ())
        except Exception:
            return
        current = tuple(
            str(row[4])
            for row in sorted(
                (row for row in rows if len(row) >= 5 and str(row[2]) == "uk_trade"),
                key=lambda row: int(row[3]),
            )
        )
        if current == expected:
            return
        try:
            if current:
                self._execute("ALTER TABLE `live_trade` DROP INDEX `uk_trade`", ())
            self._execute(
                "ALTER TABLE `live_trade` ADD UNIQUE KEY `uk_trade` "
                "(`account_id`,`trader_id`,`trade_date`,`trade_id`)",
                (),
            )
        except Exception:
            # Concurrent DDL or insufficient privilege — leave as-is.
            pass

    def _ensure_target_indexes(self) -> None:
        """
        Keep the target table unique key aligned with the phase-aware write path.

        Early deployments keyed ``live_target_portfolio`` only by
        ``(account_id, trader_id, trade_date, signal_date, instrument_id)``, which lets
        a later ``continuous_trading`` write overwrite the earlier ``before_trading``
        row for the same instrument. The recorder and readers both treat snapshot phase
        as part of the identity, so include ``snapshot_type`` in ``uk_target``.
        """
        expected = (
            "account_id",
            "trader_id",
            "trade_date",
            "signal_date",
            "snapshot_type",
            "instrument_id",
        )
        try:
            rows = self._query(f"SHOW INDEX FROM {self._target_table_sql}", ())
        except Exception:
            return
        current = tuple(
            str(row[4])
            for row in sorted(
                (row for row in rows if len(row) >= 5 and str(row[2]) == "uk_target"),
                key=lambda row: int(row[3]),
            )
        )
        if current == expected:
            return
        try:
            if current:
                self._execute(f"ALTER TABLE {self._target_table_sql} DROP INDEX `uk_target`", ())
            self._execute(
                f"ALTER TABLE {self._target_table_sql} "
                "ADD UNIQUE KEY `uk_target` "
                "(`account_id`,`trader_id`,`trade_date`,`signal_date`,`snapshot_type`,`instrument_id`)",
                (),
            )
        except Exception:
            # Concurrent DDL or insufficient privilege — leave as-is.
            pass

    # ---- writes --------------------------------------------------------------

    def write_asset_snapshot(self, record: LiveAssetSnapshotRecord) -> int:
        """Upsert one asset snapshot; return its row id (for target association)."""
        self._upsert_many(
            "live_asset_snapshot",
            [self._asset_row(record)],
            key_columns=("account_id", "trader_id", "trade_date", "snapshot_type"),
            preserve_columns=("created_at",),
        )
        row_id = self.asset_snapshot_id(
            record.account_id,
            record.trader_id,
            record.trade_date,
            record.snapshot_type,
        )
        return row_id or 0

    def write_position_snapshots(self, records: Sequence[LivePositionSnapshotRecord]) -> None:
        self._upsert_many(
            "live_position_snapshot",
            [self._position_row(record) for record in records],
            key_columns=(
                "account_id",
                "trader_id",
                "trade_date",
                "snapshot_type",
                "instrument_id",
            ),
            preserve_columns=("created_at",),
        )

    def write_stock_tick_snapshots(
        self,
        records: Sequence[LiveStockTickSnapshotRecord],
    ) -> None:
        self._upsert_many(
            "live_stock_tick_snapshot",
            [self._stock_tick_row(record) for record in records],
            key_columns=("trade_date", "snapshot_type", "instrument_id"),
            preserve_columns=("created_at",),
        )

    def write_preopen_latency_probe(self, record: LivePreopenLatencyProbeRecord) -> None:
        """Persist the first probe for an account/day without replacing it."""
        self._execute(
            "INSERT IGNORE INTO `live_preopen_latency_probe` "
            "(`trade_date`,`account_id`,`trader_id`,`source`,`instrument_id`,"
            "`ts_event_ns`,`ts_init_ns`,`observed_ns`,`event_to_init_ms`,"
            "`init_to_observed_ms`,`applied_advance_ms`,`fixed_advance_ms`,"
            "`scheduled_time`,`created_at`) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                record.trade_date,
                record.account_id,
                record.trader_id,
                record.source,
                record.instrument_id,
                record.ts_event_ns,
                record.ts_init_ns,
                record.observed_ns,
                record.event_to_init_ms,
                record.init_to_observed_ms,
                record.applied_advance_ms,
                record.fixed_advance_ms,
                record.scheduled_time,
                _timestamp(record.created_at),
            ),
        )

    def replace_whole_market_tick_snapshots(
        self,
        records: Sequence[LiveStockTickSnapshotRecord],
    ) -> None:
        """Atomically replace this snapshot's whole-market rows for one date."""
        if not records:
            return
        trade_date = records[0].trade_date
        instrument_ids = sorted({record.instrument_id for record in records})
        rows = [self._stock_tick_row(record) for record in records]
        columns = list(rows[0].keys())
        sql = (
            "INSERT INTO `live_stock_tick_snapshot` "
            f"({', '.join(self._quote_identifier(column) for column in columns)}) "
            f"VALUES ({', '.join(['%s'] * len(columns))}) "
            "ON DUPLICATE KEY UPDATE "
            + ", ".join(
                f"{self._quote_identifier(column)} = VALUES({self._quote_identifier(column)})"
                for column in columns
                if column not in ("trade_date", "snapshot_type", "instrument_id", "created_at")
            )
        )
        params = [tuple(row[column] for column in columns) for row in rows]
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    "DELETE FROM `live_stock_tick_snapshot` "
                    "WHERE `trade_date`=%s AND `snapshot_type`=%s "
                    f"AND `instrument_id` IN ({', '.join(['%s'] * len(instrument_ids))})",
                    (trade_date, WHOLE_MARKET, *instrument_ids),
                )
                cursor.executemany(sql, params)
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def write_target_portfolios(self, records: Sequence[LiveTargetRecord]) -> None:
        self._upsert_many(
            self._target_portfolio_table,
            [self._target_row(record) for record in records],
            key_columns=(
                "account_id",
                "trader_id",
                "trade_date",
                "signal_date",
                "snapshot_type",
                "instrument_id",
            ),
            preserve_columns=("created_at",),
        )

    def upsert_order(self, record: LiveOrderRecord) -> None:
        self._upsert_many(
            "live_order",
            [self._order_row(record)],
            key_columns=("account_id", "trader_id", "client_order_id"),
            preserve_columns=("created_at",),
            coalesce_columns=("signal_date",),
        )

    def upsert_realtime_order(
        self,
        record: LiveOrderRecord,
        status_time: datetime,
    ) -> None:
        row = self._order_row(record)
        row.update({column: None for column in REALTIME_ORDER_STATUS_COLUMNS})
        status_column = f"{record.status}_at"
        if status_column in REALTIME_ORDER_STATUS_COLUMNS:
            row[status_column] = status_time
        self._upsert_many(
            "live_order_realtime",
            [row],
            key_columns=("account_id", "trader_id", "trade_date", "client_order_id"),
            preserve_columns=("created_at",),
            coalesce_columns=("signal_date",),
            set_once_columns=REALTIME_ORDER_STATUS_COLUMNS,
        )

    def write_realtime_order_event(
        self,
        event_record: LiveOrderEventRecord,
        order_record: LiveOrderRecord,
        status_time: datetime,
        trade_record: LiveTradeRecord | None = None,
    ) -> None:
        """Atomically append an event and update its derived real-time summaries."""
        event_row = self._order_event_row(event_record)
        event_columns = list(event_row)
        event_sql = (
            "INSERT INTO `live_order_event` "
            f"({', '.join(self._quote_identifier(column) for column in event_columns)}) "
            f"VALUES ({', '.join(['%s'] * len(event_columns))}) "
            "ON DUPLICATE KEY UPDATE `event_id` = VALUES(`event_id`)"
        )
        event_params = tuple(event_row[column] for column in event_columns)

        order_row = self._order_row(order_record)
        order_row.update({column: None for column in REALTIME_ORDER_STATUS_COLUMNS})
        status_column = f"{order_record.status}_at"
        if status_column in REALTIME_ORDER_STATUS_COLUMNS:
            order_row[status_column] = status_time
        order_sql, order_params = self._upsert_command(
            "live_order_realtime",
            order_row,
            key_columns=("account_id", "trader_id", "trade_date", "client_order_id"),
            preserve_columns=("created_at",),
            coalesce_columns=("signal_date",),
            set_once_columns=REALTIME_ORDER_STATUS_COLUMNS,
        )

        trade_command: tuple[str, tuple[Any, ...]] | None = None
        if trade_record is not None:
            trade_command = self._upsert_command(
                "live_trade_realtime",
                self._trade_row(trade_record),
                key_columns=("account_id", "trader_id", "trade_date", "trade_id"),
                preserve_columns=("created_at",),
                coalesce_columns=("strategy_id",),
            )

        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(event_sql, event_params)
                # A replayed UUID means the original transaction already committed.
                # Do not let an old replay regress the latest-order summary.
                if cursor.rowcount == 0:
                    self._commit_if_needed(connection)
                    return
                cursor.execute(order_sql, order_params)
                if trade_command is not None:
                    cursor.execute(*trade_command)
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def write_order_decision(self, record: LiveOrderDecisionRecord) -> None:
        """Append one idempotent strategy decision without mutating order facts."""
        row = self._order_decision_row(record)
        columns = list(row)
        sql = (
            "INSERT INTO `live_order_decision` "
            f"({', '.join(self._quote_identifier(column) for column in columns)}) "
            f"VALUES ({', '.join(['%s'] * len(columns))}) "
            "ON DUPLICATE KEY UPDATE `decision_id` = VALUES(`decision_id`)"
        )
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(sql, tuple(row[column] for column in columns))
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def write_task_action(self, row: Mapping[str, Any]) -> None:
        values = {**row, "evidence": _json_dumps(row["evidence"])}
        columns = ", ".join(self._quote_identifier(column) for column in values)
        placeholders = ", ".join(["%s"] * len(values))
        self._execute(
            f"INSERT INTO `live_task_action` ({columns}) VALUES ({placeholders}) "
            "ON DUPLICATE KEY UPDATE `sequence` = VALUES(`sequence`)",
            tuple(values.values()),
        )

    def upsert_trade(self, record: LiveTradeRecord) -> None:
        self._upsert_many(
            "live_trade",
            [self._trade_row(record)],
            key_columns=("account_id", "trader_id", "trade_date", "trade_id"),
            preserve_columns=("created_at",),
            coalesce_columns=("strategy_id",),
        )

    def upsert_realtime_trade(self, record: LiveTradeRecord) -> None:
        self._upsert_many(
            "live_trade_realtime",
            [self._trade_row(record)],
            key_columns=("account_id", "trader_id", "trade_date", "trade_id"),
            preserve_columns=("created_at",),
            coalesce_columns=("strategy_id",),
        )

    # ---- reads (restart-safe loading / idempotency) --------------------------

    def asset_snapshot_id(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        snapshot_type: str,
        fallback_to_continuous: bool = False,
    ) -> int | None:
        for snapshot_type_candidate in self._snapshot_type_candidates(
            snapshot_type,
            fallback_to_continuous=fallback_to_continuous,
        ):
            rows = self._query(
                "SELECT `id` FROM `live_asset_snapshot` "
                "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s AND `snapshot_type`=%s "
                "LIMIT 1",
                (account_id, trader_id, trade_date, snapshot_type_candidate),
            )
            if rows:
                return int(rows[0][0])
        return None

    def has_asset_snapshot(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        snapshot_type: str,
        fallback_to_continuous: bool = False,
    ) -> bool:
        return self.asset_snapshot_id(
            account_id,
            trader_id,
            trade_date,
            snapshot_type,
            fallback_to_continuous=fallback_to_continuous,
        ) is not None

    def has_position_snapshot(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        snapshot_type: str,
        fallback_to_continuous: bool = False,
    ) -> bool:
        for snapshot_type_candidate in self._snapshot_type_candidates(
            snapshot_type,
            fallback_to_continuous=fallback_to_continuous,
        ):
            rows = self._query(
                "SELECT 1 FROM `live_position_snapshot` "
                "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s AND `snapshot_type`=%s "
                "LIMIT 1",
                (account_id, trader_id, trade_date, snapshot_type_candidate),
            )
            if rows:
                return True
        return False

    def load_before_auction_stock_codes(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
    ) -> list[str]:
        """Return stocks held before auction fills, including names sold at auction."""
        sql = (
            "SELECT DISTINCT `stock_code` FROM `live_position_snapshot` "
            "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s "
            "AND `snapshot_type`='before_auction' "
            "AND `stock_code` IS NOT NULL AND `stock_code` <> ''"
        )
        rows = self._query(sql, (account_id, trader_id, trade_date))
        return sorted({str(row[0]).strip() for row in rows if row and str(row[0]).strip()})

    def target_signal_dates_for_date(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
    ) -> dict[str, date]:
        """Return unambiguous per-stock target signal dates for one trading day."""
        rows = self._query(
            f"""
            SELECT `stock_code`, `signal_date`
            FROM {self._target_table_sql}
            WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s
              AND `signal_date` IS NOT NULL
            """,
            (account_id, trader_id, trade_date),
        )
        dates_by_stock: dict[str, set[date]] = {}
        for stock_code, signal_date in rows:
            if not stock_code or signal_date is None:
                continue
            dates_by_stock.setdefault(str(stock_code), set()).add(signal_date)
        return {
            stock_code: next(iter(dates))
            for stock_code, dates in dates_by_stock.items()
            if len(dates) == 1
        }

    def load_whole_market_snapshot_summary(
        self,
        trade_date: date,
        instrument_ids: Sequence[str] | None = None,
    ) -> LiveWholeMarketSnapshotSummary:
        if instrument_ids is None:
            sql = (
                "SELECT COUNT(*), "
                "SUM(`last_price` IS NOT NULL AND `last_price` > 0), "
                "MIN(`schema_version`), MAX(`write_time`) "
                "FROM `live_stock_tick_snapshot` "
                "WHERE `trade_date`=%s AND `snapshot_type`=%s"
            )
            params: tuple[Any, ...] = (trade_date, WHOLE_MARKET)
        else:
            ids = sorted(set(instrument_ids))
            if not ids:
                return LiveWholeMarketSnapshotSummary(0, 0, None, None)
            placeholders = ", ".join(["%s"] * len(ids))
            sql = (
                "SELECT COUNT(*), "
                "SUM(`last_price` IS NOT NULL AND `last_price` > 0), "
                "MIN(`schema_version`), MAX(`write_time`) "
                "FROM `live_stock_tick_snapshot` "
                "WHERE `trade_date`=%s AND `snapshot_type`=%s "
                f"AND `instrument_id` IN ({placeholders})"
            )
            params = (trade_date, WHOLE_MARKET, *ids)
        rows = self._query(sql, params)
        row = rows[0] if rows else (0, 0, None, None)
        return LiveWholeMarketSnapshotSummary(
            row_count=int(row[0] or 0),
            valid_last_price_count=int(row[1] or 0),
            min_schema_version=None if row[2] is None else int(row[2]),
            max_write_time=row[3],
        )

    def load_held_stock_codes_for_seeding(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
    ) -> list[str]:
        """
        Return held stock codes to fold into the initial universe so their
        ``last_close`` gets seeded from ClickHouse.

        Prefers today's ``before_trading`` snapshot; when that snapshot has not
        been written yet (e.g. an early-session start), falls back to the most
        recent prior trading date's ``after_trading`` snapshot. Only held rows
        (``volume > 0``) are considered so flat/closed positions are excluded.
        """
        before = self._query(
            "SELECT DISTINCT `stock_code` FROM `live_position_snapshot` "
            "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s "
            "AND `snapshot_type`=%s "
            "AND `volume` IS NOT NULL AND `volume` > 0 "
            "AND `stock_code` IS NOT NULL AND `stock_code` <> ''",
            (account_id, trader_id, trade_date, BEFORE_TRADING),
        )
        codes = self._distinct_codes(before)
        if codes:
            return codes
        # Fall back to the latest prior-date after_trading snapshot.
        prior = self._query(
            "SELECT `stock_code` FROM `live_position_snapshot` "
            "WHERE `account_id`=%s AND `trader_id`=%s "
            "AND `snapshot_type`=%s AND `trade_date` < %s "
            "AND `volume` IS NOT NULL AND `volume` > 0 "
            "AND `stock_code` IS NOT NULL AND `stock_code` <> '' "
            "AND `trade_date` = ("
            "  SELECT MAX(`trade_date`) FROM `live_position_snapshot` "
            "  WHERE `account_id`=%s AND `trader_id`=%s "
            "  AND `snapshot_type`=%s AND `trade_date` < %s"
            ")",
            (
                account_id,
                trader_id,
                AFTER_TRADING,
                trade_date,
                account_id,
                trader_id,
                AFTER_TRADING,
                trade_date,
            ),
        )
        return self._distinct_codes(prior)

    def load_preopen_latency_probe(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
    ) -> LivePreopenLatencyProbeRecord | None:
        rows = self._query(
            "SELECT `source`,`instrument_id`,`ts_event_ns`,`ts_init_ns`,`observed_ns`,"
            "`event_to_init_ms`,`init_to_observed_ms`,`applied_advance_ms`,"
            "`fixed_advance_ms`,"
            "`scheduled_time`,`created_at` FROM `live_preopen_latency_probe` "
            "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s LIMIT 1",
            (account_id, trader_id, trade_date),
        )
        if not rows:
            return None
        row = rows[0]
        return LivePreopenLatencyProbeRecord(
            trade_date=trade_date,
            account_id=account_id,
            trader_id=trader_id,
            source=str(row[0]),
            instrument_id=str(row[1]),
            ts_event_ns=int(row[2]),
            ts_init_ns=int(row[3]),
            observed_ns=int(row[4]),
            event_to_init_ms=int(row[5]),
            init_to_observed_ms=int(row[6]),
            applied_advance_ms=int(row[7]),
            fixed_advance_ms=int(row[8]),
            scheduled_time=row[9],
            created_at=row[10],
        )

    @staticmethod
    def _distinct_codes(rows: Sequence[Any]) -> list[str]:
        return sorted({str(row[0]).strip() for row in rows if row and str(row[0]).strip()})


    def load_recent_target_dates(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        cutoff_trade_date: date,
        stock_codes: Sequence[str],
    ) -> dict[str, date]:
        """
        Resolve, per stock, the most recent ``trade_date`` that carried a positive
        target (``target_qty > 0``) within the window ``[cutoff_trade_date, trade_date)``
        — i.e. excluding today. Unlocked rows qualify directly; locked rows qualify
        only when the target is an increase over ``current_qty``. ``before_trading`` rows
        win over other snapshot types on the same date. Returns
        ``{stock_code: recent_target_date}``; stocks with no qualifying row are absent.

        Used to populate the risk-manager request's ``recent_buy_date`` /
        ``recent_holding_days`` for currently-held positions.
        """
        codes = [str(code) for code in stock_codes if code]
        if not codes:
            return {}
        placeholders = ", ".join(["%s"] * len(codes))
        # Per (stock_code), take the latest trade_date; within a tie on date, prefer
        # before_trading (snapshot_type ordering weight 0) over other snapshot types (1).
        sql = (
            "SELECT `stock_code`, MAX(`trade_date`) AS recent_target_date "
            f"FROM {self._target_table_sql} "
            "WHERE `account_id`=%s AND `trader_id`=%s "
            "AND `trade_date` >= %s AND `trade_date` < %s "
            "AND `target_qty` IS NOT NULL AND `target_qty` > 0 "
            "AND ((`is_locked` IS NULL or `is_locked` != TRUE) OR (`is_locked` = TRUE AND `target_qty` > `current_qty`)) "
            f"AND `stock_code` IN ({placeholders}) "
            "GROUP BY `stock_code`"
        )
        params: tuple[Any, ...] = (
            account_id,
            trader_id,
            cutoff_trade_date,
            trade_date,
            *codes,
        )
        rows = self._query(sql, params)
        result: dict[str, date] = {}
        for row in rows:
            stock_code = str(row[0])
            recent = row[1]
            if recent is None:
                continue
            if isinstance(recent, datetime):
                recent = recent.date()
            elif not isinstance(recent, date):
                recent = datetime.strptime(str(recent), "%Y-%m-%d").date()
            result[stock_code] = recent
        return result

    def load_position_span_start_dates(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        cutoff_trade_date: date,
        stock_codes: Sequence[str],
    ) -> dict[str, date]:
        """Find flat-to-held dates for stocks that the caller currently holds.

        Use the pre-auction snapshot when available on a date, followed by the
        pre-trading snapshot. Compare it with closing holdings on historical days
        and the caller's live holdings on the requested date.
        """
        codes = [str(code) for code in stock_codes if code]
        if not codes:
            return {}
        placeholders = ", ".join(["%s"] * len(codes))
        # A flat account has no position rows. Its zero broker market value confirms
        # a valid empty opening snapshot.
        opening_snapshots = """
            SELECT trade_date, snapshot_type FROM live_position_snapshot
            WHERE account_id=%s AND trader_id=%s AND snapshot_type IN (%s, %s)
              AND source=%s AND status='ok'
            UNION
            SELECT trade_date, snapshot_type FROM live_asset_snapshot
            WHERE account_id=%s AND trader_id=%s AND snapshot_type IN (%s, %s)
              AND source=%s AND status='ok' AND market_value=0
        """
        # before_auction sorts first when both snapshots exist on the same date.
        opening_days = (
            f"WITH opening_snapshots AS ({opening_snapshots}), opening_days AS ("
            "SELECT trade_date, MIN(snapshot_type) AS snapshot_type "
            "FROM opening_snapshots GROUP BY trade_date"
            ") "
        )
        opening_params = (account_id, trader_id, BEFORE_AUCTION, BEFORE_TRADING, SOURCE_LIVE)
        sql = (
            f"{opening_days}"
            "SELECT a.`stock_code`, MAX(a.`trade_date`) AS span_start_date "
            "FROM `live_position_snapshot` a "
            "LEFT JOIN opening_days d ON d.trade_date=a.trade_date "
            "LEFT JOIN `live_position_snapshot` b "
            "  ON b.`account_id`=a.`account_id` AND b.`trader_id`=a.`trader_id` "
            " AND b.`trade_date`=a.`trade_date` AND b.`stock_code`=a.`stock_code` "
            " AND b.`snapshot_type`=COALESCE(d.snapshot_type, %s) "
            " AND b.`volume` > 0 "
            "WHERE a.`account_id`=%s AND a.`trader_id`=%s "
            "AND a.`snapshot_type`=%s AND a.`volume` > 0 "
            "AND a.`trade_date` >= %s AND a.`trade_date` < %s "
            f"AND a.`stock_code` IN ({placeholders}) "
            "AND b.`id` IS NULL "
            "AND (d.trade_date IS NOT NULL OR NOT EXISTS "
            " (SELECT 1 FROM opening_days first_auction "
            "  WHERE first_auction.snapshot_type=%s AND first_auction.trade_date <= a.trade_date)) "
            "GROUP BY a.`stock_code`"
        )
        params: tuple[Any, ...] = (
            *opening_params,
            *opening_params,
            BEFORE_TRADING,
            account_id,
            trader_id,
            AFTER_TRADING,
            cutoff_trade_date,
            trade_date,
            *codes,
            BEFORE_AUCTION,
        )
        rows = self._query(sql, params)
        result: dict[str, date] = {}
        for row in rows:
            stock_code = str(row[0])
            span_start = row[1]
            if span_start is None:
                continue
            if isinstance(span_start, datetime):
                span_start = span_start.date()
            elif not isinstance(span_start, date):
                span_start = datetime.strptime(str(span_start), "%Y-%m-%d").date()
            result[stock_code] = span_start

        today_opening = self._query(
            f"{opening_days}"
            "SELECT p.stock_code FROM opening_days d "
            "LEFT JOIN live_position_snapshot p ON p.trade_date=d.trade_date "
            " AND p.account_id=%s AND p.trader_id=%s AND p.snapshot_type=d.snapshot_type "
            " AND p.source=%s AND p.status='ok' AND p.volume > 0 "
            "WHERE d.trade_date=%s",
            (*opening_params, *opening_params, account_id, trader_id, SOURCE_LIVE, trade_date),
        )
        if today_opening:
            opening_codes = {row[0] for row in today_opening}
            result.update((code, trade_date) for code in codes if code not in opening_codes)
        return result

    def latest_asset_snapshot_value(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        prev_trade_date: date | None = None,
        column: str = "total_asset",
    ) -> Any:
        """
        Resolve a persisted asset value by input priority: today's before_trading →
        today's continuous_trading → the previous trading day's after_trading. Returns
        None when no snapshot exists at any tier.
        """
        column_sql = self._quote_identifier(column)
        for account, trader, day, snapshot_type in self._input_snapshot_tiers(
            account_id, trader_id, trade_date, prev_trade_date,
        ):
            rows = self._query(
                f"SELECT {column_sql} FROM `live_asset_snapshot` "
                "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s AND `snapshot_type`=%s "
                f"AND {column_sql} IS NOT NULL LIMIT 1",
                (account, trader, day, snapshot_type),
            )
            if rows and rows[0][0] is not None:
                return rows[0][0]
        return None

    def latest_position_snapshot_id(
        self,
        account_id: str,
        trader_id: str,
        trade_date: date,
        prev_trade_date: date | None = None,
    ) -> int | None:
        """
        Resolve a position-snapshot batch anchor id by the same input priority as
        ``latest_asset_snapshot_value``. The table stores one row per instrument with no
        batch column, so the smallest id for the winning (date, snapshot_type) group is
        returned as the anchor linking a target back to the positions it was built from.
        """
        for account, trader, day, snapshot_type in self._input_snapshot_tiers(
            account_id, trader_id, trade_date, prev_trade_date,
        ):
            rows = self._query(
                "SELECT MIN(`id`) FROM `live_position_snapshot` "
                "WHERE `account_id`=%s AND `trader_id`=%s AND `trade_date`=%s AND `snapshot_type`=%s",
                (account, trader, day, snapshot_type),
            )
            if rows and rows[0][0] is not None:
                return int(rows[0][0])
        return None

    @staticmethod
    def _input_snapshot_tiers(
        account_id: str,
        trader_id: str,
        trade_date: date,
        prev_trade_date: date | None,
    ) -> list[tuple[str, str, date, str]]:
        tiers = [
            (account_id, trader_id, trade_date, BEFORE_TRADING),
            (account_id, trader_id, trade_date, CONTINUOUS_TRADING),
        ]
        if prev_trade_date is not None:
            tiers.append((account_id, trader_id, prev_trade_date, AFTER_TRADING))
        return tiers

    @staticmethod
    def _snapshot_type_candidates(snapshot_type: str, fallback_to_continuous: bool) -> tuple[str, ...]:
        if fallback_to_continuous and snapshot_type == BEFORE_TRADING:
            return (BEFORE_TRADING, CONTINUOUS_TRADING)
        return (snapshot_type,)

    # ---- row builders --------------------------------------------------------

    @staticmethod
    def _asset_row(record: LiveAssetSnapshotRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "snapshot_type": record.snapshot_type,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "status": record.status,
            "total_asset": record.total_asset,
            "market_value": record.market_value,
            "cash": record.cash,
            "available_cash": record.available_cash,
            "frozen_cash": record.frozen_cash,
            "nt_equity": record.nt_equity,
            "nt_market_value": record.nt_market_value,
            "nt_balance_total": record.nt_balance_total,
            "nt_balance_free": record.nt_balance_free,
            "nt_balance_locked": record.nt_balance_locked,
            "nt_unrealized_pnl": record.nt_unrealized_pnl,
            "nt_realized_pnl": record.nt_realized_pnl,
            "source": record.source,
            "qmt_raw": _json_dumps(record.qmt_raw),
            "nt_raw": _json_dumps(record.nt_raw),
            "created_at": _timestamp(record.created_at),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _position_row(record: LivePositionSnapshotRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "snapshot_type": record.snapshot_type,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "status": record.status,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "volume": record.volume,
            "can_use_volume": record.can_use_volume,
            "avg_price": record.avg_price,
            "open_price": record.open_price,
            "close_price": record.close_price,
            "market_value": record.market_value,
            "nt_net_qty": record.nt_net_qty,
            "nt_avg_px_open": record.nt_avg_px_open,
            "nt_market_value": record.nt_market_value,
            "nt_last_price": record.nt_last_price,
            "nt_unrealized_pnl": record.nt_unrealized_pnl,
            "source": record.source,
            "qmt_raw": _json_dumps(record.qmt_raw),
            "nt_raw": _json_dumps(record.nt_raw),
            "created_at": _timestamp(record.created_at),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _stock_tick_row(record: LiveStockTickSnapshotRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "snapshot_type": record.snapshot_type,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "name": record.name,
            "market_status": record.market_status,
            "last_price": record.last_price,
            "open": record.open,
            "high": record.high,
            "low": record.low,
            "last_close": record.last_close,
            "amount": record.amount,
            "volume": record.volume,
            "pvolume": record.pvolume,
            "open_int": record.open_int,
            "last_settlement_price": record.last_settlement_price,
            "created_at": _timestamp(record.created_at),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _target_row(record: LiveTargetRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "snapshot_type": record.snapshot_type,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "signal_date": record.signal_date,
            "asset_snapshot_id": record.asset_snapshot_id,
            "position_snapshot_id": record.position_snapshot_id,
            "total_asset": record.total_asset,
            "investable_asset": record.investable_asset,
            "request_id": record.request_id,
            "target_version": record.target_version,
            "status": record.status,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "target_weight": record.target_weight,
            "open_price": record.open_price,
            "price_source": record.price_source,
            "target_qty": record.target_qty,
            "current_qty": record.current_qty,
            "score": record.score,
            "expected_return": record.expected_return,
            "is_locked": record.is_locked,
            "reason": record.reason,
            "extra": _json_dumps(record.extra),
            "created_at": _timestamp(record.created_at),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _order_row(record: LiveOrderRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "client_order_id": record.client_order_id,
            "venue_order_id": record.venue_order_id,
            "instrument_id": record.instrument_id,
            "signal_date": record.signal_date,
            "stock_code": record.stock_code,
            "side": record.side,
            "source": record.source,
            "order_type": record.order_type,
            "limit_price": record.limit_price,
            "quantity": record.quantity,
            "filled_qty": record.filled_qty,
            "avg_fill_price": record.avg_fill_price,
            "status": record.status,
            "target_qty": record.target_qty,
            "target_version": record.target_version,
            "open_price": record.open_price,
            "book_snapshot": _json_dumps(record.book_snapshot),
            "reason": record.reason,
            "order_time": record.order_time,
            "qmt_raw": _json_dumps(record.qmt_raw),
            "created_at": _timestamp(record.created_at),
            "updated_at": _timestamp(record.updated_at),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _order_event_row(record: LiveOrderEventRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "event_id": record.event_id,
            "event_type": record.event_type,
            "client_order_id": record.client_order_id,
            "venue_order_id": record.venue_order_id,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "side": record.side,
            "order_type": record.order_type,
            "limit_price": record.limit_price,
            "quantity": record.quantity,
            "filled_qty": record.filled_qty,
            "avg_fill_price": record.avg_fill_price,
            "status": record.status,
            "trade_id": record.trade_id,
            "last_fill_price": record.last_fill_price,
            "last_fill_qty": record.last_fill_qty,
            "broker_event_time": record.broker_event_time,
            "broker_event_ns": record.broker_event_ns,
            "broker_time_kind": record.broker_time_kind,
            "local_event_time": record.local_event_time,
            "local_event_ns": record.local_event_ns,
            "local_received_time": record.local_received_time,
            "persisted_at": record.persisted_at,
            "reconciliation": record.reconciliation,
            "signal_date": record.signal_date,
            "target_qty": record.target_qty,
            "target_version": record.target_version,
            "reason": record.reason,
            "book_snapshot": _json_dumps(record.book_snapshot),
            "raw_info": _json_dumps(record.raw_info),
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _order_decision_row(record: LiveOrderDecisionRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "decision_id": record.decision_id,
            "parent_decision_id": record.parent_decision_id,
            "intent_id": record.intent_id,
            "order_chain_id": record.order_chain_id,
            "client_order_id": record.client_order_id,
            "trigger_client_order_id": record.trigger_client_order_id,
            "decision_type": record.decision_type,
            "decision_status": record.decision_status,
            "reason_code": record.reason_code,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "side": record.side,
            "signal_date": record.signal_date,
            "target_version": record.target_version,
            "target_qty": record.target_qty,
            "current_qty": record.current_qty,
            "delta_qty": record.delta_qty,
            "order_qty": record.order_qty,
            "order_price": record.order_price,
            "policy_name": record.policy_name,
            "context_version": record.context_version,
            "context": _json_dumps(record.context),
            "decision_time": record.decision_time,
            "decision_ns": record.decision_ns,
            "persisted_at": record.persisted_at,
            "schema_version": record.schema_version,
        }

    @staticmethod
    def _trade_row(record: LiveTradeRecord) -> dict[str, Any]:
        return {
            "trade_date": record.trade_date,
            "write_time": record.write_time,
            "account_id": record.account_id,
            "trader_id": record.trader_id,
            "trade_id": record.trade_id,
            "client_order_id": record.client_order_id,
            "venue_order_id": record.venue_order_id,
            "instrument_id": record.instrument_id,
            "stock_code": record.stock_code,
            "side": record.side,
            "source": record.source,
            "price": record.price,
            "quantity": record.quantity,
            "amount": record.amount,
            "commission": record.commission,
            "trade_time": record.trade_time,
            "qmt_raw": _json_dumps(record.qmt_raw),
            "created_at": _timestamp(record.created_at),
            "schema_version": record.schema_version,
            "strategy_id": record.strategy_id,
        }

    # ---- low-level SQL (mirrors MySQLResultWriter) ---------------------------

    def _upsert_many(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        key_columns: Sequence[str],
        preserve_columns: Sequence[str] = (),
        coalesce_columns: Sequence[str] = (),
        set_once_columns: Sequence[str] = (),
    ) -> None:
        if not rows:
            return
        sql, _ = self._upsert_command(
            table,
            rows[0],
            key_columns=key_columns,
            preserve_columns=preserve_columns,
            coalesce_columns=coalesce_columns,
            set_once_columns=set_once_columns,
        )
        columns = list(rows[0])
        params = [tuple(row[column] for column in columns) for row in rows]
        self._executemany(sql, params)

    def _upsert_command(
        self,
        table: str,
        row: Mapping[str, Any],
        *,
        key_columns: Sequence[str],
        preserve_columns: Sequence[str] = (),
        coalesce_columns: Sequence[str] = (),
        set_once_columns: Sequence[str] = (),
    ) -> tuple[str, tuple[Any, ...]]:
        columns = list(row)
        updates = []
        skipped_columns = set(key_columns).union(preserve_columns)
        for column in columns:
            if column in skipped_columns:
                continue
            quoted_column = self._quote_identifier(column)
            if column in coalesce_columns:
                updates.append(
                    f"{quoted_column} = COALESCE(VALUES({quoted_column}), {quoted_column})"
                )
            elif column in set_once_columns:
                updates.append(
                    f"{quoted_column} = COALESCE({quoted_column}, VALUES({quoted_column}))"
                )
            else:
                updates.append(f"{quoted_column} = VALUES({quoted_column})")
        sql = (
            f"INSERT INTO {self._quote_identifier(table)} "
            f"({', '.join(self._quote_identifier(column) for column in columns)}) "
            f"VALUES ({', '.join(['%s'] * len(columns))}) "
            f"ON DUPLICATE KEY UPDATE {', '.join(updates)}"
        )
        return sql, tuple(row[column] for column in columns)

    def _query(self, sql: str, params: Sequence[Any]) -> list[tuple[Any, ...]]:
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(sql, params)
                return list(cursor.fetchall())
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()  # returns the connection to the pool

    def _execute(self, sql: str, params: Sequence[Any]) -> None:
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(sql, params)
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def _executemany(self, sql: str, params: Iterable[Sequence[Any]]) -> None:
        materialized = list(params)
        connection = self._engine.raw_connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.executemany(sql, materialized)
                self._commit_if_needed(connection)
            except Exception:
                self._rollback_if_needed(connection)
                raise
            finally:
                self._close_cursor(cursor)
        finally:
            connection.close()

    def _commit_if_needed(self, connection: Any) -> None:
        if self._commit:
            connection.commit()

    def _rollback_if_needed(self, connection: Any) -> None:
        if not self._commit:
            return
        rollback = getattr(connection, "rollback", None)
        if rollback is not None:
            rollback()

    @staticmethod
    def _close_cursor(cursor) -> None:
        close = getattr(cursor, "close", None)
        if close is not None:
            close()

    @staticmethod
    def _validated_identifier(value: str) -> str:
        value = str(value).strip()
        LiveSnapshotWriter._quote_identifier(value)
        return value

    @staticmethod
    def _quote_identifier(value: str) -> str:
        if not value.replace("_", "").isalnum():
            raise ValueError(f"Unsafe MySQL identifier: {value}")
        return f"`{value}`"
