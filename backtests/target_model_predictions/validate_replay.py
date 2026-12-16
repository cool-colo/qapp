"""Run isolated, read-only comparisons of the three tick replay paths."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import yaml

from strategies.strategy_params import StrategyParams
from trading_orchestration.configuration.orchestration_config import OrchestrationConfig


def git(*args, cwd=None):
    return subprocess.check_output(['git', *args], cwd=cwd).decode().strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    parser.add_argument('--predictions-table', required=True)
    parser.add_argument('--predictions-database', default='default')
    parser.add_argument('--config', type=Path, default=Path('configs/strategy.yaml'))
    parser.add_argument('--preflight-only', action='store_true')
    args = parser.parse_args()
    root = args.root.resolve()
    configs = root / 'configs'
    root.mkdir(parents=True, exist_ok=False)
    configs.mkdir()
    params = StrategyParams.from_yaml(str(args.config))
    config = yaml.safe_load(args.config.read_text()) or {}
    OrchestrationConfig.load(params.task_orchestration_config)
    tasks = yaml.safe_load(Path(params.task_orchestration_config).read_text())
    tasks.setdefault('exposure', {}).update(enabled=True, windows='09:36-09:59')
    tasks.setdefault('tasks', {}).setdefault('exposure_correction', {})['enabled'] = True
    task_path = configs / 'task_orchestration.yaml'
    task_path.write_text(yaml.safe_dump(tasks, sort_keys=False))
    config.update(risk_manager_mode='backtest', task_orchestration_config=str(task_path),
                  execution_windows='10:00-10:30', exchange_execution_windows='10:00-10:30',
                  cancel_windows='09:36-10:30', exchange_cancel_windows='09:36-10:30', stop_time='10:30')
    path = configs / 'strategy.yaml'
    path.write_text(yaml.safe_dump(config, sort_keys=False))
    OrchestrationConfig.load(StrategyParams.from_yaml(str(path)).task_orchestration_config)
    common = [sys.executable, '-m', 'backtests.target_model_predictions.run_backtest',
              '--config', str(path), '--tick-table', 'ricequant_stock_tick', '--all-stocks',
              '--start', args.start + ' 09:20', '--end', args.end + ' 10:30', '--daily-window', '09:20-10:30',
              '--predictions-table', args.predictions_table, '--predictions-database', args.predictions_database,
              '--exchange-timezone', 'Asia/Shanghai', '--starting-cash', '1000000', '--log-level', 'ERROR',
              '--skip-reports', '--replay-audit']
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(('MODEL_', 'TARGET_MODEL_', 'BACKTEST_'))}
    environment.update(PYTHONHASHSEED='0', PYTHONUNBUFFERED='1', BACKTEST_RESULT_WRITE_ENABLED='0')
    files = [Path(name) for name in git('ls-files', '--modified', '--others', '--exclude-standard',
                                        '--', 'backtests', 'strategies', 'trading_orchestration', 'tests').splitlines()]
    manifest = dict(commit=git('rev-parse', 'HEAD'), interpreter=sys.version,
                    nautilus=git('rev-parse', 'HEAD', cwd=environment.get('NAUTILUS_TRADER_PATH', '../nautilus_trader')),
                    sha256={str(file): hashlib.sha256(file.read_bytes()).hexdigest()
                            for file in [*files, path, task_path, args.config] if file.is_file()}, commands={})

    def run(name, *options):
        command = [*common, '--report-dir', str(root / name), *options]
        manifest['commands'][name] = command
        (root / 'manifest.json').write_text(json.dumps(manifest, indent=2))
        print(name, flush=True)
        with (root / f'{name}.log').open('x') as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=environment, check=True)

    run('preflight', '--load-only', '--tick-streaming')
    with (root / 'preflight/daily_data_quality.csv').open() as source:
        sessions = list(csv.DictReader(source))
    if len(sessions) != 3 or any(not int(row['tick_count']) for row in sessions):
        raise ValueError('Three trading days with usable data required')
    count = sum(int(row['tick_count']) for row in sessions)
    available = next(int(line.split()[1]) for line in Path('/proc/meminfo').read_text().splitlines()
                     if line.startswith('MemAvailable:'))
    print(f'{count} ticks, available {available} KiB', flush=True)
    if args.preflight_only:
        return
    if count * 12 + 2_000_000 > available // 2:
        raise MemoryError('Full three-day replay exceeds conservative memory budget')
    run('full')
    if (root / 'full/inputs.sha256').read_bytes() != (root / 'preflight/inputs.sha256').read_bytes():
        raise ValueError('Historical inputs changed after preflight')
    for universe, minutes in [('all', 15), ('active', 1), ('active', 15), ('active', 60)]:
        run(f'stream_{universe}_{minutes}m', '--tick-streaming', '--tick-stream-universe', universe,
            '--tick-batch-minutes', str(minutes), '--replay-optimizer-from', str(root / 'full'))
    from backtests.target_model_predictions.replay_comparison import compare_runs
    if not compare_runs(root):
        raise SystemExit('Divergent replay results; inspect comparison/')


if __name__ == '__main__':
    main()
