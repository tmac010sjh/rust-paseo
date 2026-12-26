#!/usr/bin/env python3
"""Independent Fraction oracle for numeric wait4 lifecycle traces.

The reference does not import candidate accounting code. Candidate cases are sent
as JSONL to bench_daemon_cpu_lifecycle.py through argv, with no shell.
"""

import argparse
from fractions import Fraction
import json
import math
from pathlib import Path
import subprocess
import sys

CORPUS = Path(__file__).resolve().parent / 'fixtures' / 'daemon_cpu_lifecycles.json'
CANDIDATE = Path(__file__).resolve().with_name('bench_daemon_cpu_lifecycle.py')


def reference(trace):
    records = trace['records']
    roots = [row for row in records if row['is_root']]
    total_user = sum(row['user_us'] for row in records)
    total_system = sum(row['system_us'] for row in records)
    before, after = trace['children_usage_before'], trace['children_usage_after']
    delta = {key: after[key] - before[key] for key in ('user_us', 'system_us')}
    consistent = all(value >= 0 and abs(delta[key] - value) <= len(records)
                     for key, value in (('user_us', total_user), ('system_us', total_system)))
    issues = set(trace['collection_issues'])
    if not roots:
        issues.add('root_exit_record_missing')
    if not trace['all_children_reaped']:
        issues.add('children_not_fully_reaped')
    if not consistent:
        issues.add('kernel_usage_mismatch')
    complete = not issues
    window = Fraction(str(trace['window_seconds']))

    def scope(rows):
        user = Fraction(sum(row['user_us'] for row in rows), 1_000_000)
        system = Fraction(sum(row['system_us'] for row in rows), 1_000_000)
        cpu = user + system
        return {
            'user_seconds': float(user), 'system_seconds': float(system),
            'observed_cpu_seconds': float(cpu),
            'observed_cpu_pct': float(100 * cpu / window),
            'cpu_mean_pct': float(100 * cpu / window) if complete else None,
        }

    totals = scope(records)
    root = scope(roots) if roots else None
    adopted = scope([row for row in records if not row['is_root']])
    return {
        'complete': complete, 'issues': sorted(issues), 'total': totals,
        'root_wait4_inclusive': root, 'adopted_wait4_subtrees': adopted,
        'kernel_usage_delta': delta, 'kernel_usage_matches': consistent,
        'root_exit_code': roots[0]['exit_code'] if roots else None,
        'timed_out': trace['timed_out'], 'stdout_truncated': trace['stdout_truncated'],
        'workload_successful': (complete and bool(roots) and roots[0]['exit_code'] == 0
                                and not trace['timed_out'] and not trace['stdout_truncated']),
        'rss_peak_bytes': None,
        'max_reaped_ru_maxrss_kib': max((row['maxrss_kib'] for row in records), default=None),
    }


def equivalent(actual, expected):
    if isinstance(expected, dict):
        return (isinstance(actual, dict) and actual.keys() >= expected.keys()
                and all(equivalent(actual[key], value) for key, value in expected.items()))
    if isinstance(expected, list):
        return actual == expected
    if isinstance(expected, float):
        return type(actual) in (int, float) and math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-12)
    return actual == expected


def run(corpus=CORPUS):
    document = json.loads(Path(corpus).read_text())
    if document.get('schema_version') != 1 or not document.get('cases'):
        raise ValueError('invalid_lifecycle_corpus')
    payload = ''.join(json.dumps(row, allow_nan=False) + '\n' for row in document['cases'])
    completed = subprocess.run([sys.executable, '-B', str(CANDIDATE), 'candidate'],
                               input=payload, text=True, capture_output=True, timeout=10,
                               check=True)
    by_id = {}
    for line in completed.stdout.splitlines():
        row = json.loads(line)
        if row.get('id') in by_id:
            raise ValueError('duplicate_candidate_lifecycle_id')
        by_id[row['id']] = row['report']
    results = []
    for case in document['cases']:
        identifier = case['id']
        actual = by_id.pop(identifier, None)
        expected = reference(case['trace'])
        results.append({'id': identifier, 'passed': actual is not None
                        and equivalent(actual, expected)})
    if by_id:
        raise ValueError('unexpected_candidate_lifecycle_id')
    return {'measurement_kind': 'cpu_lifecycle_accounting_oracle',
            'cases': len(results), 'passed': all(row['passed'] for row in results),
            'results': results, 'acceptance': {'eligible': False, 'passed': False}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=CORPUS)
    args = parser.parse_args()
    result = run(args.corpus)
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
