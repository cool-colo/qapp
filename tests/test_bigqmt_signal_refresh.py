from __future__ import annotations

import os
import sys
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock
from unittest.mock import patch

import pandas as pd
import pytest

from backtests.data_providers import ClickHouseConnectionConfig
from backtests.data_providers import PredictionDataBundle
from backtests.data_providers import PredictionSignal
from lives import live_bigqmt_target_model_predictions as live
from lives._target_model_node import LiveTargetModelPredictionsStrategy
from lives.control_server import LiveControlServer
from strategies.model_prediction_targets import TargetModelPredictionsStrategy
from tests.test_opening_auction import replay_fixture


TODAY = pd.Timestamp("2026-07-08 09:22", tz="Asia/Shanghai")
EXPECTED = date(2026, 7, 7)
OLDER = date(2026, 7, 6)


def bundle(code="000001.SZ", signal_date=EXPECTED):
    return PredictionDataBundle(
        signals_by_date={signal_date: [PredictionSignal(signal_date, code, 0.9, 1)]},
        prediction_ranks_by_date={signal_date: {code: 1}},
        universe=[code], trading_dates=[OLDER, EXPECTED, TODAY.date()],
        listed_dates={}, st_by_date={}, suspended_by_date={}, instrument_names={},
        prediction_rows=1, selected_rows=1,
    )


@pytest.fixture
def loader():
    argv = [
        "live", "--config", "configs/strategy.yaml", "--account-id", "TEST", "--all-stocks",
        "--predictions-database", "models", "--predictions-table", "scores",
        "--backup-predictions-table", "alternate",
    ]
    with (
        patch.dict(os.environ, {"MODEL_BACKUP_PREDICTIONS_TABLE": "env_table"}, clear=True),
        patch.object(live, "load_env"), patch.object(sys, "argv", argv),
    ):
        args = live.parse_args()
    loader = live.BigQmtPredictionDataLoader(
        args, ClickHouseConnectionConfig(), broker_source=SimpleNamespace(venue="BIGQMT"),
    )
    loader.prediction_provider = MagicMock()
    loader.daily_data_provider = MagicMock()
    loader.daily_data_provider.load.return_value = ()
    with patch.object(live.legacy, "rolling_request_dates", return_value=("2026-06-01", "2026-08-01", TODAY)):
        yield loader


@pytest.mark.parametrize("failure", [RuntimeError("unavailable"), bundle(signal_date=OLDER)])
def test_backup_and_next_load_retries_primary(loader, failure):
    loader.prediction_provider.load.side_effect = [failure, bundle("000002.SZ"), bundle()]
    backup = loader.load(extra_stock_codes={"000003.SZ"}, trading_history_days=3)
    assert backup.signal_snapshot.source == "backup"
    assert backup.signal_snapshot.database == "models"
    assert backup.stock_codes == ["000002.SZ", "000003.SZ"]
    assert backup.bundle.prediction_ranks_by_date[EXPECTED] == {"000002.SZ": 1}
    assert loader.load().signal_snapshot.source == "primary"
    requests = [call.args[0] for call in loader.prediction_provider.load.call_args_list]
    assert [request.predictions_table for request in requests] == ["scores", "alternate", "scores"]
    assert requests[1].trading_history_days == 3
    assert loader.args.predictions_table == "scores"


def test_primary_without_backup_and_no_history(loader):
    loader.args.backup_predictions_table = None
    loader.prediction_provider.load.side_effect = RuntimeError("unavailable")
    with pytest.raises(RuntimeError, match="Prediction load failed"):
        loader.load()
    loader.prediction_provider.load.assert_called_once()


def test_backup_inherits_database_from_qualified_primary(loader):
    loader.args.predictions_database = None
    loader.args.predictions_table = "models.scores"
    loader.prediction_provider.load.side_effect = [bundle(), bundle(signal_date=OLDER), bundle()]
    primary = loader.load().signal_snapshot
    assert (primary.database, primary.table) == ("models", "scores")
    backup = loader.load().signal_snapshot
    assert (backup.database, backup.table) == ("models", "alternate")
    assert loader.prediction_provider.load.call_args.args[0].predictions_database == "models"


def test_cold_start_keeps_history_without_publishing_stale_signals(loader):
    loader.prediction_provider.load.side_effect = [bundle(signal_date=OLDER), RuntimeError("offline")]
    context = loader.load()
    assert OLDER.isoformat() in context.signals_by_date
    server = LiveControlServer(None, SimpleNamespace(signal_snapshot=context.signal_snapshot))
    payload = server._strategy_signals_payload()
    assert payload["signal_source"] == "none"
    assert payload["signal_date"] is None and payload["signal_loaded_at"] is None
    assert payload["signals"] == []


@pytest.fixture
def live_strategy(loader):
    engine, strategy, _, _ = replay_fixture(strategy_type=lambda config: LiveTargetModelPredictionsStrategy(
        config, refresh_context=loader.load, pre_auction_refresh=True, event_reporter=MagicMock(),
    ))
    try:
        strategy.clock.set_time(TODAY.value - 60_000_000_000)
        strategy._execution_reconciliation = MagicMock()
        with patch.object(strategy, "refresh_target_instruments"):
            yield strategy, LiveControlServer(engine, strategy)
    finally:
        engine.dispose()


def test_pre_auction_refresh_switches_trading_and_web_together(loader, live_strategy):
    strategy, server = live_strategy
    loader.args.backup_predictions_database = "other_models"
    backup = bundle("000002.SZ")
    backup.signals_by_date[TODAY.date()] = [PredictionSignal(TODAY.date(), "000002.SZ", 1.0, 2)]
    loader.prediction_provider.load.side_effect = [
        bundle(), RuntimeError("offline"), backup, bundle(signal_date=OLDER), RuntimeError("offline"), bundle(),
    ]
    strategy._refresh_target_model_data("test", (9, 10))
    assert server._strategy_info_payload()["signal_source"] == "primary"
    with patch.object(TargetModelPredictionsStrategy, "on_start"):
        strategy.on_start()
    timer = strategy._PRE_AUCTION_REFRESH_ALERT
    assert strategy.clock.next_time_ns(timer) == TODAY.value
    for handler in strategy.clock.advance_time(TODAY.value):
        handler.handle()
    assert strategy.clock.next_time_ns(timer) == (TODAY + pd.Timedelta(days=1)).value
    assert strategy._prediction_ranks_by_date[EXPECTED] == {"000002.SZ": 1}
    info = server._strategy_info_payload()
    signals = server._strategy_signals_payload()
    assert info["signal_source"] == "backup"
    assert info["predictions_database"] == "other_models"
    assert info["predictions_table"] == "alternate"
    assert info["signal_date"] == EXPECTED.isoformat()
    assert info["signal_loaded_at"]
    assert all(signals[key] == info[key] for key in strategy.signal_snapshot.metadata())
    assert [row["stock_code"] for row in signals["signals"]] == ["000002.SZ"]
    assert signals["signals"][0]["rank"] == 1
    event, status, details = strategy._event_reporter.report.call_args.args
    assert (event, status, details["signal_source"]) == (timer, "success", "backup")

    strategy._refresh_target_model_data("test", (9, 22))
    assert strategy._event_reporter.report.call_args.args[1] == "failed"
    assert server._strategy_signals_payload() == signals
    assert strategy._prediction_ranks_by_date[EXPECTED] == {"000002.SZ": 1}
    strategy._refresh_target_model_data("test", (9, 22))
    assert server._strategy_info_payload()["predictions_table"] == "scores"
    assert strategy._prediction_ranks_by_date[EXPECTED] == {"000001.SZ": 1}


def test_qmt_does_not_schedule_pre_auction_refresh(live_strategy):
    strategy, _ = live_strategy
    strategy._pre_auction_refresh = False
    with patch.object(TargetModelPredictionsStrategy, "on_start"):
        strategy.on_start()
    assert strategy._PRE_AUCTION_REFRESH_ALERT not in strategy.clock.timer_names
