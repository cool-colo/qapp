from datetime import date
import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from backtests.target_model_predictions.run_backtest import parse_args
from backtests.data_providers.clickhouse import ClickHouseConnectionConfig
from backtests.data_providers.clickhouse_model_predictions import ClickHouseModelPredictionDataProvider
from backtests.target_model_predictions import validate_replay
from backtests.target_model_predictions.replay_data_quality import DailyQuality, check_sessions
from backtests.time_range import BacktestTimeRange
from backtests.target_model_predictions.replay_comparison import compare_runs, differences
from backtests.target_model_predictions.replay_audit import RecordedOptimizer, record_input_digest
from strategies.model_target_planners.risk_manager import RiskManagerModelTargetPlanner
from strategies.model_target_planners.base import ModelTargetPlanningRequest
from tests.test_opening_auction import replay_fixture


DAY = date(2026, 12, 10)
CODE = '000001.SZ'
ROW = dict(symbol=CODE, usable_count=1, auctions=1, duplicates=0, invalid=0,
           raw_count=1, valuation_count=0, two_sided_count=0, bid_only_count=0,
           ask_only_count=0, price_only_count=0,
           first_ns=1796865600000000000, last_ns=1796865600000000000)


@pytest.mark.parametrize('bad', [dict(duplicates=1), dict(auctions=2), dict(invalid=1)])
def test_quality_rejects_ambiguous_day_before_limiting_snapshot(tmp_path, bad):
    audit = DailyQuality(tmp_path)
    with pytest.raises(ValueError, match='Tick quality'):
        audit.check(DAY, {CODE}, set(), [{**ROW, **bad}])
    assert 'error' in (tmp_path / 'daily_data_quality.csv').read_text().splitlines()[1]


def test_middle_day_missing_cannot_be_hidden_by_other_sessions(tmp_path):
    audit = DailyQuality(tmp_path)
    audit.check(DAY, {CODE}, set(), [ROW])
    with pytest.raises(ValueError, match='missing entire'):
        audit.check(date(2026, 12, 11), {CODE}, set(), [])
    audit.check(date(2026, 12, 14), {CODE}, {CODE}, [])
    audit.enter(date(2026, 12, 14), {CODE})
    with pytest.raises(ValueError, match='Missing held'):
        audit.enter(DAY, {'000002.SZ'})


def test_unusable_is_not_missing_raw(tmp_path):
    quality = DailyQuality(tmp_path)
    quality.check(DAY, {CODE}, set(), [{**ROW, 'usable_count': 0, 'auctions': 0}])
    quality.enter(DAY, {CODE})
    assert quality.rows[DAY]['no_usable_quote'] == CODE
    assert not quality.rows[DAY]['missing_raw']


def test_coverage_distinguishes_single_sided_and_mark_only_observations(tmp_path):
    quality = DailyQuality(tmp_path)
    quality.check(DAY, {CODE}, set(), [dict(ROW, auctions=0, raw_count=3, usable_count=3,
                                           valuation_count=3, price_only_count=1,
                                           bid_only_count=1, ask_only_count=1)])
    quality.enter(DAY, {CODE})
    report = quality.rows[DAY]
    assert report['held_with_data_count'] == 1 and report['data_quality'] == 'ok'
    assert report['valuation_count'] == report['tick_count'] == 3
    assert report['two_sided_count'] == 0
    assert report['bid_only_count'] == report['ask_only_count'] == report['price_only_count'] == 1


def test_listing_dates_are_independent_of_name_snapshot():
    provider = ClickHouseModelPredictionDataProvider(ClickHouseConnectionConfig(), metadata_asof=DAY)
    listing = dict(stock_code=CODE, first_listing='2026-12-11', last_listing='2026-12-11')
    with patch.object(provider, '_fetch', side_effect=[[listing], []]) as fetch:
        dates, names = provider._instrument_metadata([CODE], DAY, date(2026, 12, 14))
    assert dates == {CODE: date(2026, 12, 11)} and not names
    assert 'sys_from' not in fetch.call_args_list[0].args[0]
    assert 'sys_from' in fetch.call_args_list[1].args[0]
    live = ClickHouseModelPredictionDataProvider(ClickHouseConnectionConfig())
    with patch.object(live, '_fetch', return_value=[]) as fetch:
        assert live._instrument_metadata([CODE], DAY, DAY) == ({}, {})
    fetch.assert_called_once()


def test_quality_skips_closed_hours_and_rejects_zero_usable_ticks():
    days = [date(2026, 12, day) for day in (9, 10, 11)]
    bundle = SimpleNamespace(trading_dates=days, suspended_by_date={},
                             signals_by_date={day: [SimpleNamespace(stock_code=CODE)] for day in days})
    provider = Mock(delay_ns=200_000_000)
    provider.coverage.return_value = [ROW]
    window = BacktestTimeRange.parse('2026-12-10 15:30', '2026-12-11 10:30')
    quality = check_sessions(provider, bundle, {CODE}, window, None)
    assert list(quality.rows) == [days[-1]]
    provider.coverage.assert_called_once()
    for start, end in [('11:31', '13:00'), ('09:15', '09:15:00.200'), ('09:26', '09:29')]:
        with pytest.raises(ValueError, match='No usable'):
            check_sessions(provider, bundle, {CODE}, BacktestTimeRange.parse(f'{DAY} {start}', f'{DAY} {end}'), None)
    provider.coverage.assert_called_once()
    provider.coverage.return_value = [{**ROW, 'usable_count': 0, 'auctions': 0}]
    with pytest.raises(ValueError, match='No usable'):
        check_sessions(provider, bundle, {CODE}, window, None)


def test_validator_accepts_default_strategy_and_task_fields(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    config = tmp_path / 'strategy.yaml'
    config.write_text('{}')
    tasks = tmp_path / 'configs/task_orchestration.yaml'
    tasks.parent.mkdir()
    tasks.write_text('schema_version: 2')
    args = ['validate', '--config', str(config), '--root', 'experiment', '--start', str(DAY),
            '--end', '2026-12-14', '--predictions-table', 'fixture', '--preflight-only']
    def preflight(command, **kwargs):
        output = tmp_path / 'experiment/preflight'
        output.mkdir()
        (output / 'daily_data_quality.csv').write_text('tick_count\n1\n1\n1\n')
    with patch('sys.argv', args), patch.object(validate_replay, 'git', return_value=''), \
            patch.object(validate_replay.subprocess, 'run', side_effect=preflight):
        validate_replay.main()
    parsed = validate_replay.OrchestrationConfig.load('experiment/configs/task_orchestration.yaml')
    assert parsed.exposure.windows == '09:36-09:59'
    assert parsed.tasks['exposure_correction'].enabled


def test_operator_publication_default_and_suppression():
    engine, host, _, _ = replay_fixture()
    bridge = host.orchestration
    try:
        bridge.started = True
        with patch.object(bridge.engine, 'tick') as tick, patch.object(bridge, 'execution_state', return_value={'ok': True}) as publish:
            bridge._tick()
            assert bridge.state()['execution'] == {'ok': True}
            bridge.publish_operator_state = False
            bridge._tick()
            assert tick.call_count == 2
            publish.assert_called_once()
    finally:
        bridge.started = False
        engine.dispose()


def test_identical_events_alone_do_not_certify_historical_inputs(tmp_path):
    for name in ['full', 'stream_all_15m', 'stream_active_1m', 'stream_active_15m', 'stream_active_60m']:
        folder = tmp_path / name
        folder.mkdir()
        (folder / 'audit.jsonl').write_text(json.dumps(dict(date=str(DAY), kind='portfolio', data={}, time_ns=1)))
        (folder / 'replay_metrics.json').write_text('{}')
        if name != 'full':
            record_input_digest(folder, 'a' * 64)
    assert not compare_runs(tmp_path)
    assert 'unverified' in (tmp_path / 'validation_report.md').read_text()
    record_input_digest(tmp_path / 'full', 'b' * 64)
    assert not compare_runs(tmp_path)
    (tmp_path / 'full/inputs.sha256').write_text('a' * 64)
    assert compare_runs(tmp_path)


def test_input_digest_requires_matching_recording_without_overwrite(tmp_path):
    source = tmp_path / 'full'
    source.mkdir()
    with pytest.raises(FileNotFoundError):
        record_input_digest(tmp_path, 'changed', source)
    record_input_digest(source, 'original')
    with pytest.raises(ValueError, match='digest differs'):
        record_input_digest(tmp_path, 'changed', source)
    record_input_digest(tmp_path, 'original', source)
    with pytest.raises(FileExistsError):
        record_input_digest(source, 'changed')
    assert (source / 'inputs.sha256').read_text() == 'original\n'


def test_replay_does_not_use_response_for_changed_request(tmp_path):
    base = tmp_path / 'base'
    base.mkdir()
    (base / 'optimizer.jsonl').write_text(json.dumps(dict(request_id='original', request={}, response={})))
    planner = RiskManagerModelTargetPlanner('http://127.0.0.1:1', 'risk', 'alpha', 'backtest', log=Mock())
    replay = RecordedOptimizer(planner, tmp_path, base)
    request = ModelTargetPlanningRequest(DAY, None, [], [Mock()], [], 0, 0)
    try:
        with patch.object(replay, '_payload', return_value={'request_id': 'original', 'trade_date': str(DAY)}):
            with pytest.raises(ValueError, match='differs'):
                replay.plan(request)
        with pytest.raises(ValueError, match='differs'):
            replay.verify()
        assert (tmp_path / 'request_mismatch.json').exists()
    finally:
        replay.output.close()


def test_diff_detects_sub_cent_and_missing_order():
    event = dict(kind='order', date=str(DAY), time_ns=1, data=dict(price='10.00001'))
    key = str(DAY), 'order'
    rows = list(differences({key: [event, event]}, {key: [dict(event, data=dict(price='10.00002'))]}))
    assert rows[0]['field'] == '.data.price'
    assert rows[1]['actual'] is None


@pytest.mark.parametrize('args', [['--tick-stream-universe', 'all'], ['--tick-batch-minutes', '0'],
                                  ['--replay-audit'], ['--replay-optimizer-from', 'unknown']])
def test_reject_unsafe_cli_combinations(args):
    with patch('sys.argv', ['run', '--config', 'configs/strategy.yaml', *args]), pytest.raises(SystemExit):
        parse_args()
