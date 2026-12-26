#!/usr/bin/env python3
"""Independent exact-arithmetic Oracle for the rp-4g numeric CPU corpus.

This checks accounting, not Node protocol compatibility or measured CPU gains.
The reference imports no candidate modules and uses Fraction arithmetic. The
candidate receives JSONL via argv subprocess, never a shell or live daemon PID.
"""

import argparse
from collections import Counter
from fractions import Fraction
import json
import math
from pathlib import Path
import subprocess
import sys

CORPUS = Path(__file__).resolve().parent / 'fixtures' / 'daemon_cpu_traces.json'
CANDIDATE = Path(__file__).resolve().with_name('bench_daemon_cpu.py')


def reference(trace):
    times = [Fraction(str(s['wall_seconds'])) for s in trace['snapshots']]
    window = times[-1] - times[0]
    root = trace['root']['pid'], trace['root']['start_ticks']
    points = [{(p['pid'], p['start_ticks']): p for p in s['processes']}
              for s in trace['snapshots']]
    root_missing = [root not in point for point in points]
    result = {
        'schema_version': 1, 'measurement_kind': trace['measurement_kind'],
        'cpu_convention': 'one logical core = 100%',
        'window_seconds': float(window), 'sample_count': len(times),
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['accounting_prototype_not_performance_acceptance']},
    }
    for scope in ('daemon', 'descendants', 'daemon_tree'):
        keys = set().union(*(point.keys() for point in points))
        if scope == 'daemon':
            keys &= {root}
        elif scope == 'descendants':
            keys -= {root}
        issues = Counter()
        # Establish which observation intervals can be used before processing
        # individual lifetimes. No CPU bridges an absent/failed observation.
        intervals = []
        for i in range(len(points) - 1):
            if not trace['snapshots'][i]['complete'] or not trace['snapshots'][i+1]['complete']:
                issues['incomplete_snapshot'] += 1
            elif root_missing[i] or root_missing[i+1]:
                issues['root_identity_missing'] += 1
            else:
                intervals.append(i)
        user = system = 0
        for key in keys:
            for i in intervals:
                a, b = points[i].get(key), points[i+1].get(key)
                if a is None and b is not None:
                    issues['process_appeared'] += 1
                elif a is not None and b is None:
                    issues['process_disappeared'] += 1
                elif a is not None and b is not None:
                    if b['user_ticks'] < a['user_ticks'] or b['system_ticks'] < a['system_ticks']:
                        issues['counter_regressed'] += 1
                    else:
                        user += b['user_ticks'] - a['user_ticks']
                        system += b['system_ticks'] - a['system_ticks']
        rss = [sum(row['rss_bytes'] for key, row in point.items() if key in keys)
               for missing, point in zip(root_missing, points) if not missing]
        seconds = Fraction(user + system, trace['ticks_per_second'])
        pct = float(100 * seconds / window)
        result[scope] = {
            'coverage': 'root_process' if scope == 'daemon' else 'sampled_processes_only',
            'complete': not issues, 'issues': dict(issues),
            'user_seconds': float(Fraction(user, trace['ticks_per_second'])),
            'system_seconds': float(Fraction(system, trace['ticks_per_second'])),
            'observed_cpu_seconds': float(seconds), 'observed_cpu_pct': pct,
            'cpu_mean_pct': pct if not issues else None,
            'rss_peak_bytes': max(rss, default=None),
        }
    return result


def equivalent(left, right):
    if type(left) in (int, float) and type(right) in (int, float):
        return math.isfinite(left) and math.isfinite(right) and math.isclose(left, right, rel_tol=1e-10, abs_tol=1e-10)
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(equivalent(left[k], right[k]) for k in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(equivalent(a, b) for a, b in zip(left, right))
    return type(left) is type(right) and left == right


def run(corpus=CORPUS, command=None):
    data = json.loads(corpus.read_text())
    cases = data['cases']
    if data.get('schema_version') != 1 or not 1 <= len(cases) <= 100:
        raise ValueError('invalid_cpu_corpus')
    expected = {}
    for case in cases:
        case_id = case['id']
        if not isinstance(case_id, str) or case_id in expected:
            raise ValueError('duplicate_cpu_corpus_id')
        report = reference(case['trace'])
        anchors = {'daemon_cpu_pct': report['daemon']['cpu_mean_pct'],
                   'tree_cpu_pct': report['daemon_tree']['cpu_mean_pct'],
                   'tree_observed_cpu_pct': report['daemon_tree']['observed_cpu_pct'],
                   'tree_rss_peak_bytes': report['daemon_tree']['rss_peak_bytes']}
        if not case.get('expected') or any(not equivalent(anchors[k], v) for k, v in case['expected'].items()):
            raise ValueError('cpu_reference_anchor_mismatch')
        expected[case_id] = report
    wire = ''.join(json.dumps({'id': c['id'], 'trace': c['trace']}) + '\n' for c in cases)
    process = subprocess.run(command or [sys.executable, '-B', str(CANDIDATE), 'candidate'],
                             input=wire, capture_output=True, text=True, timeout=15, check=False)
    if process.returncode != 0 or len(process.stdout) > 2 * 1024 * 1024:
        raise ValueError('cpu_candidate_failed')
    actual = {}
    for line in process.stdout.splitlines():
        item = json.loads(line)
        if item['id'] in actual:
            raise ValueError('duplicate_cpu_candidate_id')
        actual[item['id']] = item['report']
    if not equivalent(expected, actual):
        raise ValueError('cpu_oracle_mismatch')
    return {'schema_version': 1, 'measurement_kind': 'cpu_accounting_oracle',
            'cases': len(cases), 'passed': True,
            'acceptance': {'eligible': False, 'passed': False},
            'perf_gain': None, 'mem_reduction': None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=CORPUS)
    parser.add_argument('--candidate', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    try:
        report = run(args.corpus, args.candidate)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        print(json.dumps({'error': 'cpu_oracle_failed'}), file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0


if __name__ == '__main__':
    sys.exit(main())
