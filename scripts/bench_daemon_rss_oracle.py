#!/usr/bin/env python3
"""Independent offline numeric Oracle for the RSS analyser's actual CLI.

Uses Decimal bucket boundaries/normal equations and fixed expected verdicts.
Does not import benchlib.rss or infer wire/workload compatibility from a series.
"""

import argparse
from decimal import Decimal, DecimalException, localcontext
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile

from benchlib.process import isolated_env

HERE = Path(__file__).resolve().parent
MAX_CORPUS_BYTES = 64 * 1024 * 1024


def reject_constant(_):
    raise ValueError('nonfinite_oracle_json')


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_oracle_key')
        result[key] = value
    return result


def decimal(value):
    return Decimal(str(value))


def median(values):
    ordered = sorted(values)
    middle = len(ordered) // 2
    return (ordered[middle] if len(ordered) % 2 else
            (ordered[middle - 1] + ordered[middle]) / 2)


def reference_metrics(case):
    """Independent normal equations, including large translated finite ages."""
    with localcontext() as context:
        # JSON numbers accepted by the candidate are finite binary64-range
        # values or integers in that range. Squared absolute centers and very
        # small bucket widths need more than Decimal's default 28 digits.
        context.prec = 2048
        return _reference_metrics(case)


def _reference_metrics(case):
    """Small fixed corpus reference; validation/failure semantics are tested separately."""
    rows, policy = case['samples'], case['policy']
    load = [row for row in rows if row['phase'] == 'load']
    idle = [row for row in rows if row['phase'] == 'idle']
    cooldown = [row for row in rows if row['phase'] == 'cooldown']
    width = decimal(policy['bucket_seconds'])
    complete = (len(load) >= 2 and all(row['rss_mib'] is not None for row in load)
                and all(decimal(b['t_seconds']) - decimal(a['t_seconds'])
                        <= decimal(policy['max_gap_seconds']) for a, b in zip(load, load[1:])))
    centers, medians = [], []
    if len(load) >= 2:
        end = decimal(load[-1]['t_seconds'])
        count = int((end - decimal(load[0]['t_seconds'])) / (2 * width))
        if count > len(load) // 2:
            count, complete = 0, False
        for index in range(count):
            left = end - (count - index) * width
            right = left + width
            bucket = [row for row in load if left <= decimal(row['t_seconds']) < right
                      or (index == count - 1 and decimal(row['t_seconds']) == right)]
            values = [decimal(row['rss_mib']) for row in bucket if row['rss_mib'] is not None]
            if len(bucket) < 2 or len(values) != len(bucket):
                complete = False
            centers.append((left + right) / 120)
            medians.append(median(values) if len(values) == len(bucket) and len(values) >= 2 else None)
    slope = drift = None
    if complete and len(medians) >= 3:
        n = Decimal(len(centers))
        numerator = n * sum(x * y for x, y in zip(centers, medians)) - sum(centers) * sum(medians)
        denominator = n * sum(x * x for x in centers) - sum(centers) ** 2
        slope = float(numerator / denominator)
        drift = float(medians[-1] - medians[0])
    tail = []
    cooldown_complete = (len(cooldown) >= 2 and all(row['rss_mib'] is not None for row in cooldown)
                         and all(decimal(b['t_seconds']) - decimal(a['t_seconds'])
                                 <= decimal(policy['max_gap_seconds'])
                                 for a, b in zip(cooldown, cooldown[1:])))
    if cooldown_complete:
        cutoff = decimal(cooldown[-1]['t_seconds']) - decimal(policy['cooldown_tail_seconds'])
        if decimal(cooldown[0]['t_seconds']) <= cutoff:
            tail = [row['rss_mib'] for row in cooldown if decimal(row['t_seconds']) >= cutoff]
    peak = max((row['rss_mib'] for row in load if row['rss_mib'] is not None), default=None)
    initial = max((row['rss_mib'] for row in idle if row['rss_mib'] is not None), default=None)
    tail_max = max(tail) if tail and all(value is not None for value in tail) else None
    return {
        'slope_mib_per_min': slope, 'drift_mib': drift,
        'bucket_medians': [float(value) if value is not None else None for value in medians],
        'initial_idle_max_mib': initial, 'load_peak_mib': peak,
        'cooldown_tail_max_mib': tail_max,
        'released_mib': peak - tail_max if peak is not None and tail_max is not None else None,
        'residual_mib': tail_max - initial if tail_max is not None and initial is not None else None,
    }


def same_number(left, right):
    if left is None or right is None:
        return left is right
    return (type(left) in (int, float) and type(right) in (int, float)
            and math.isfinite(left) and math.isfinite(right)
            and math.isclose(left, right, rel_tol=1e-9, abs_tol=1e-8))


def compare_case(case, report):
    reference = reference_metrics(case)
    actual = {**report['recovery'],
              'slope_mib_per_min': report['steady_load']['slope_mib_per_min'],
              'drift_mib': report['steady_load']['drift_mib']}
    differences = []
    for key, expected in reference.items():
        if key == 'bucket_medians':
            values = [bucket['rss_median_mib'] for bucket in report['steady_load']['buckets']]
            equal = len(values) == len(expected) and all(same_number(a, b) for a, b in zip(values, expected))
        else:
            equal = same_number(actual.get(key), expected)
        if not equal:
            differences.append(key)
    expected = case['expected']
    for key in ('complete', 'passed'):
        if report['assessment'].get(key) is not expected[key]:
            differences.append(f'assessment.{key}')
    if report['steady_load']['status'] != expected['status']:
        differences.append('status')
    if report['acceptance'] != {'eligible': False, 'passed': False,
                                'reasons': ['offline_series_not_workload_acceptance']}:
        differences.append('acceptance')
    if report['perf_gain'] is not None or report['mem_reduction'] is not None:
        differences.append('unmeasured_gain')
    return differences


def run(corpus_path):
    with corpus_path.open('rb') as stream:
        data = stream.read(MAX_CORPUS_BYTES + 1)
    if len(data) > MAX_CORPUS_BYTES:
        raise ValueError('rss_oracle_input_limit')
    corpus = json.loads(data, parse_constant=reject_constant, object_pairs_hook=unique_object)
    cases = corpus['cases']
    ids = [case['id'] for case in cases]
    if not cases or len(set(ids)) != len(ids):
        raise ValueError('invalid_oracle_corpus')
    data = ''.join(json.dumps({key: case[key] for key in ('id', 'policy', 'samples')},
                              allow_nan=False) + '\n' for case in cases)
    # Only the checked-in local candidate is invoked; no arbitrary shell commands.
    with tempfile.TemporaryDirectory(prefix='paseo-rss-oracle-') as directory:
        child = subprocess.run([sys.executable, '-B', str(HERE / 'bench_daemon_rss.py'), 'candidate'],
                               input=data, text=True, capture_output=True, timeout=30,
                               env=isolated_env(Path(directory)), cwd=directory)
    if child.returncode:
        raise ValueError('rss_candidate_failed')
    indexed = {}
    for line in child.stdout.splitlines():
        item = json.loads(line)
        if item['id'] not in ids or item['id'] in indexed:
            raise ValueError('invalid_candidate_response')
        indexed[item['id']] = item['report']
    if set(indexed) != set(ids):
        raise ValueError('incomplete_candidate_response')
    differences = [{'id': case['id'], 'metrics': result} for case in cases
                   if (result := compare_case(case, indexed[case['id']]))]
    return {'schema_version': 1, 'measurement_kind': 'offline_rss_numeric_oracle',
            'cases': len(cases), 'passed': not differences, 'differences': differences,
            'acceptance': {'eligible': False, 'passed': False},
            'metrics_note': 'Synthetic series; independent Decimal metrics plus fixed verdicts. '
                            'No daemon, model, protocol or performance acceptance.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', type=Path, default=HERE / 'fixtures/daemon_rss_series.json')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    try:
        report = run(args.corpus)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=args.output.parent,
                                                 prefix=f'.{args.output.name}.', suffix='.tmp',
                                                 delete=False) as stream:
                    temporary = Path(stream.name)
                    json.dump(report, stream, indent=2, allow_nan=False)
                    stream.write('\n')
                temporary.replace(args.output)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
        print(json.dumps(report, indent=2, allow_nan=False))
        return 0 if report['passed'] else 1
    except (OSError, ValueError, TypeError, KeyError, OverflowError, UnicodeError,
            RecursionError, DecimalException, subprocess.TimeoutExpired):
        print(json.dumps({'schema_version': 1, 'error': 'rss_oracle_failed'}))
        return 1


if __name__ == '__main__':
    sys.exit(main())
