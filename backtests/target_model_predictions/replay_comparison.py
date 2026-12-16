from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from itertools import zip_longest
import json
from pathlib import Path
import re


def read_events(path):
    groups = defaultdict(list)
    with path.open() as source:
        for line in source:
            row = json.loads(line)
            groups[row['date'], row['kind']].append(row)
    if not groups or not any(kind == 'portfolio' for _, kind in groups):
        raise ValueError(f'Incomplete audit: {path}')
    return groups


def first_difference(left, right, path=''):
    if isinstance(left, dict) and isinstance(right, dict):
        for key in sorted(left.keys() | right.keys()):
            if key not in left or key not in right or left[key] != right[key]:
                return first_difference(left.get(key), right.get(key), f'{path}.{key}')
    if isinstance(left, list) and isinstance(right, list):
        for index, (before, after) in enumerate(zip_longest(left, right)):
            if before != after:
                return first_difference(before, after, f'{path}[{index}]')
    return dict(field=path, expected=left, actual=right)


def differences(left, right):
    for day, kind in sorted(left.keys() | right.keys()):
        before = left.get((day, kind), [])
        after = right.get((day, kind), [])
        for index, (expected, actual) in enumerate(zip_longest(before, after)):
            if expected != actual:
                event = expected or actual
                yield dict(date=day, kind=kind, index=index, time_ns=event['time_ns'],
                           instrument_id=event['data'].get('instrument_id'),
                           task=event['data'].get('record', {}).get('task_id'),
                           **first_difference(expected, actual))


def write_rows(path, rows, fields):
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def compare_runs(root):
    folder = root / 'comparison'
    folder.mkdir(exist_ok=True)
    names = ['full', 'stream_all_15m', 'stream_active_1m', 'stream_active_15m', 'stream_active_60m']
    fingerprints = {}
    for name in names:
        path = root / name / 'inputs.sha256'
        fingerprints[name] = path.read_text().strip() if path.is_file() else ''
    invalid = [name for name, digest in fingerprints.items() if not re.fullmatch('[0-9a-f]{64}', digest)]
    inputs_match = not invalid and len(set(fingerprints.values())) == 1
    input_status = 'matched' if inputs_match else 'different'
    if invalid:
        input_status = 'unverified; missing or invalid fingerprint: ' + ', '.join(invalid)
    events = {name: read_events(root / name / 'audit.jsonl') for name in names}
    metrics = [dict(mode=name, **{key: value for key, value in
               json.loads((root / name / 'replay_metrics.json').read_text()).items() if key != 'phases'})
               for name in names]
    write_rows(root / 'performance_summary.csv', metrics, sorted(set().union(*(row.keys() for row in metrics))))
    summary, daily, diffs = {}, [], defaultdict(list)
    for base, other in [('full', name) for name in names[1:]] + [('stream_all_15m', name) for name in names[2:]]:
        key = f'{base} vs {other}'
        rows = sorted(differences(events[base], events[other]), key=lambda row: row['time_ns'])
        summary[key] = dict(differences=len(rows), first=rows[0] if rows else None)
        for day in sorted({day for day, kind in events[base].keys() | events[other].keys()}):
            daily.append(dict(pair=key, date=day, differences=sum(row['date'] == day for row in rows)))
        for row in rows:
            diffs[row['kind']].append(dict(pair=key, **row))
    write_rows(folder / 'daily_equivalence.csv', daily, ['pair', 'date', 'differences'])
    for kind in ['planning', 'task', 'target', 'order', 'fill', 'session']:
        with (folder / f'{kind}_diff.jsonl').open('w') as handle:
            for row in diffs[kind]:
                handle.write(json.dumps(row, ensure_ascii=False) + '\n')
    write_rows(folder / 'portfolio_diff.csv', diffs['portfolio'],
               ['pair', 'date', 'kind', 'index', 'time_ns', 'instrument_id', 'task', 'field', 'expected', 'actual'])
    (folder / 'summary.json').write_text(json.dumps(summary, indent=2, ensure_ascii=False))
    (root / 'validation_report.md').write_text(f'# Replay validation\n\nHistorical inputs: {input_status}\n\n' + '\n'.join(
        f"- {key}: {value['differences']} differences" for key, value in summary.items()) + '\n')
    return inputs_match and not any(value['differences'] for value in summary.values())


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('root', type=Path)
    raise SystemExit(0 if compare_runs(parser.parse_args().root) else 1)
