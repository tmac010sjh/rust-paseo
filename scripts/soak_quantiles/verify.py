#!/usr/bin/env python3
"""Serial, offline CLI regression for docs/prd/rp-8d-soak-quantiles.md."""

from bisect import bisect_left
from collections import defaultdict
from copy import deepcopy
import json
import math
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
ARCHIVE = HERE.parents[1] / 'crates/paseo-providers/validation/w22-results.json'
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
from benchlib.model import BenchConfig, MAX_SAMPLES, OPERATIONS, RequestStats


def recorded(values, failures=()):
    stats = RequestStats(offered=len(values) + len(failures))
    for value in values:
        stats.success(0, value / 2000, value / 1000)
    for error in failures:
        stats.failure(error)
    return stats.report(2)


def native(backend='rust', number=1):
    base = 20 if backend == 'node' else 0
    requests = {'cold_start': recorded([base + number])}
    for family in ('cli', 'persistent'):
        base += 4
        values = [base + number + index for index in range(len(OPERATIONS))]
        failures = ('timeout', 'request_failed', 'overload') if family == 'cli' else ()
        requests[family] = recorded(values, failures)
        for op, value in zip(OPERATIONS, values):
            requests[f'{family}.{op}'] = recorded([value], failures if op == 'logs' else ())
    return dict(schema_version=1, measurement_kind='paseo_release_benchmark',
                backend=backend, config=BenchConfig.quick().to_dict(), round=number,
                requests=requests)


def window(number, values, timeouts=0, **kwargs):
    n = len(values)
    bucket = dict(offered=n + timeouts, succeeded=n, timeouts=timeouts, errors=0, overload=0,
                  samples_truncated=False, latency_samples_ms=values)
    row = dict(schema='soak-window-v1', backend='rust', operation='cli.logs', window=number,
               bucket=bucket)
    return row | kwargs


def histogram(number, bounds, bins, **kwargs):
    row = window(number, [], **kwargs)
    bucket = row['bucket']
    del bucket['latency_samples_ms']
    bucket.update(offered=sum(bins), succeeded=sum(bins),
                  latency_histogram_delta_ms=dict(boundsMs=bounds, buckets=bins, count=sum(bins)))
    return row


class Offline(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=HERE, prefix='verify-')
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)

    def write(self, doc, name='input.json'):
        path = self.home / name
        if path.suffix == '.jsonl':
            with path.open('w') as out:
                for row in doc:
                    print(json.dumps(row), file=out)
        else:
            path.write_text(doc if isinstance(doc, str) else json.dumps(doc))
        return path

    def cli(self, *files, expected=None, code=0):
        args = [sys.executable, '-B', str(HERE / 'analyze.py')]
        if expected is not None:
            args.extend(['--expect-windows', str(expected)])
        process = subprocess.run([*args, *files], cwd=self.home, text=True, capture_output=True,
                                 env={'HOME': str(self.home), 'TMPDIR': str(self.home)}, timeout=20)
        self.assertEqual(process.returncode, code, (process.stderr[:240], process.stdout[:240]))
        self.assertEqual(process.stderr, '')
        self.assertNotIn('latency_samples_ms', process.stdout)
        self.assertNotIn('PRIVATE-MARKER', process.stdout)
        self.assertNotIn(str(self.home), process.stdout)
        result = json.loads(process.stdout)
        if code == 2:
            self.assertEqual(set(result), {'error'})  # no partial P99 on bad evidence
        else:
            self.assertIs(result['coverage_complete'], code == 0)
        return result

    def lines(self, docs, **kwargs):
        return self.cli(self.write(docs, 'input.jsonl'), **kwargs)

    def check_exact(self, report, values, tight=True):
        self.assertEqual(report['samples'], len(values))
        if not values:
            self.assertIsNone(report['p99'])
            return
        rank = math.ceil(0.99 * len(values))  # independent oracle on small vectors
        actual = sorted(values)[rank - 1]
        p99 = report['p99']
        self.assertEqual(p99['rank'], rank)
        self.assertLessEqual(p99['lower_ms'], actual)
        if p99['upper_ms'] is not None:
            self.assertLessEqual(actual, p99['upper_ms'])
        if tight:
            self.assertLessEqual(p99['upper_ms'] - p99['lower_ms'], max(2**-10, actual / 64))

    def test_real_w22_archive(self):
        raw = json.loads(ARCHIVE.read_bytes())
        rows = {(r['implementation'], r['provider'] + '.turn', r['round']): r['latencies_ms']
                for r in raw['records']}
        report = self.cli(ARCHIVE)
        self.assertEqual((report['expected_windows'], len(report['groups'])), (3, 4))
        for group in report['groups']:
            values = []
            for item in group['windows']:
                samples = rows[group['backend'], group['operation'], item['window']]
                self.check_exact(item, samples)
                values.extend(samples)
            self.assertEqual(len(values), 3000)
            self.check_exact(group['observed'], values)
            self.assertIsNone(group['observed']['timeouts'])
        del raw['records'][-1]['latencies_ms']
        self.assertEqual(self.cli(self.write(raw), code=2)['error'], 'raw_turns_required')

    def test_native_groups_and_replay(self):
        rows = [native(target, n) for n in (2, 1) for target in ('rust', 'node')]
        doc = dict(schema_version=1, backend='compare', complete=True, results=rows)
        report = self.cli(self.write(doc), self.write(rows[0], 'repeat.json'), expected=2)
        self.assertEqual(len(report['groups']), 18)  # exclude overlapping family totals
        for group in report['groups']:
            op, target = group['operation'], group['backend']
            values = [r['requests'][op]['latency_samples_ms'][0] for r in rows if r['backend'] == target]
            self.check_exact(group['observed'], values)
            self.assertEqual(group['duplicate_shards'], int(target == 'rust'))
            for key in ('timeouts', 'errors', 'overload'):
                self.assertEqual(group['observed'][key], 2 if op == 'cli.logs' else 0)
        del rows[0]['requests']['cli.inspect']
        report = self.cli(self.write(doc), code=1)
        gaps = [(g['backend'], g['operation'], g['missing_windows'])
                for g in report['groups'] if g['missing_windows']]
        self.assertEqual(gaps, [('rust', 'cli.inspect', [2])])

    def test_skew_reordering_and_duplicate_windows(self):
        # Local P99s 2 and 500. Combined rank 9901 is 300, neither local P99.
        big = [2] * 9900 + [300] * 100
        a = window(1, big, 7, shard=1, shards=2)
        b = window(1, [500], 1, shard=2, shards=2)
        c = window(2, [1] * 8)
        docs = [b, c, a, c, b, a]
        report = self.lines(docs)
        self.assertEqual(self.lines(reversed(docs)), report)
        group, = report['groups']
        self.assertEqual(group['duplicate_shards'], 3)
        self.check_exact(group['windows'][0], big + [500])
        self.check_exact(group['observed'], big + [500] + [1] * 8)
        self.assertEqual(group['observed']['p99']['lower_ms'], 300)
        self.assertEqual(group['observed']['timeouts'], 8)
        self.assertFalse(report['end_declared'])

    def test_gaps_partial_and_timeouts(self):
        docs = [window(4, [4], shard=2, shards=3), window(2, [4]), window(3, [], 5),
                window(1, [], 2, operation='cold_start')]
        groups = {g['operation']: g for g in self.lines(docs, expected=5, code=1)['groups']}
        cold, logs = groups['cold_start'], groups['cli.logs']
        self.assertEqual(cold['missing_windows'], [2, 3, 4, 5])
        self.check_exact(cold['observed'], [])
        self.assertEqual(cold['observed']['timeouts'], 2)
        self.assertEqual(logs['missing_windows'], [1, 5])
        self.assertEqual(logs['partial_windows'], [4])
        self.assertEqual(logs['windows'][-1]['received_shards'], 1)
        self.assertIsNone(logs['windows'][1]['p99'])
        self.check_exact(logs['observed'], [4, 4])
        self.assertEqual(logs['observed']['timeouts'], 5)

    def test_mixed_histogram_exact_oracle(self):
        rng = random.Random(804)
        by_window, rows = defaultdict(list), []
        for number in range(1, 51):
            for shard in (1, 2, 3):
                samples = [rng.random() * 91 for _ in range(rng.randint(1, 400))]
                by_window[number].extend(samples)
                if shard == 1:
                    rows.append(window(number, samples, shard=1, shards=3))
                else:
                    bounds = [1, 10, 25, 75, 90] if shard == 2 else [0.17, 55.3, 78.2, 98.5]
                    bins = [0] * (len(bounds) + 1)
                    for value in samples:
                        bins[bisect_left(bounds, value)] += 1
                    rows.append(histogram(number, bounds, bins, shard=shard, shards=3))
        rng.shuffle(rows)
        group, = self.lines(rows)['groups']
        for item in group['windows']:
            self.check_exact(item, by_window[item['window']], tight=False)
        self.check_exact(group['observed'], [v for arr in by_window.values() for v in arr], tight=False)

    def test_large_counts_and_overflow(self):
        n = 10**18 + 1
        before = n * 99 // 100
        rows = [histogram(1, [1, 5], [before, n - before, 0]),
                histogram(2, [1, 5], [99, 0, 1]), histogram(3, [1, 5], [98, 0, 2]),
                window(4, [0]), window(5, [2**21])]
        group, = self.lines(rows)['groups']
        p = [row['p99'] for row in group['windows']]
        self.assertEqual(p[0], dict(rank=before + 1, lower_ms=1, upper_ms=5))
        self.assertEqual(p[1], dict(rank=99, lower_ms=0, upper_ms=1))
        self.assertEqual(p[2], dict(rank=99, lower_ms=5, upper_ms=None))
        self.assertEqual(p[3], dict(rank=1, lower_ms=0, upper_ms=0))
        self.assertIsNone(p[4]['upper_ms'])

    def test_refuse_conflict_even_in_same_bin(self):
        a = window(1, [1.001])
        for b in (window(1, [1.002]), window(1, [1.001], 1), window(1, [1.001], shards=2)):
            self.lines([a, window(2, [8]), b], code=2)

    def test_refuse_summary_truncation_and_mixed_load(self):
        original = native()
        stripped = deepcopy(original)
        del stripped['requests']['cli.logs']['latency_samples_ms']  # service and P99 remain
        self.assertEqual(self.cli(self.write(stripped), code=2)['error'], 'raw_or_histogram_required')
        truncated = native()
        truncated['requests']['cli.logs'] = recorded([1] * (MAX_SAMPLES + 1))
        self.assertEqual(self.cli(self.write(truncated), code=2)['error'], 'incomplete_samples')
        other = native(number=2)
        other['config']['duration'] += 1
        for docs in ([original, other], [original, window(2, [1])], [dict(original, complete=False)]):
            self.lines(docs, code=2)

    def test_invalid_inputs_fail_closed(self):
        raw = window(1, [1])
        bad = [dict(raw, bucket=raw['bucket'] | change) for change in (
            {'offered': 5}, {'timeouts': True}, {'errors': -1}, {'latency_samples_ms': []},
            {'samples_truncated': True}, {'latency_histogram_delta_ms': {}},
        )]
        bad.extend(window(1, [v]) for v in (True, -0.1, math.nan, math.inf, 'PRIVATE-MARKER'))
        bad.extend([dict(raw, window=0), dict(raw, shard=2), dict(raw, operation='PRIVATE-MARKER'),
                    histogram(1, [1, 1], [1, 2, 3]), histogram(1, [1, 2], [1, 2]),
                    histogram(1, [1], [-1, 2]), histogram(1, [2], [False, 1]),
                    '{"x":1,"x":2}', '{"unfinished":', {'p99_ms': 3}])
        wrong = histogram(1, [5], [1, 0])
        wrong['bucket']['latency_histogram_delta_ms']['count'] = 2
        for index, item in enumerate([*bad, wrong]):
            with self.subTest(case=index):
                self.cli(self.write(item), code=2)

    def test_long_stream_and_limits(self):
        values = [(n % 1801) / 31 for n in range(4096)]
        rows = (window(i, [v]) for i, v in enumerate(values, 1))
        group, = self.lines(rows, expected=len(values))['groups']
        self.assertEqual(len(group['windows']), len(values))
        self.check_exact(group['observed'], values)
        open_rows = (window(i, [1], shards=2) for i in range(1, 130))
        self.assertEqual(self.lines(open_rows, code=2)['error'], 'too_many_open_windows')
        self.cli(self.write(native()), expected=65536, code=2)
        self.lines([window(65537, [1])], code=2)
        path = self.home / 'oversize.json'
        with path.open('wb') as out:
            out.truncate(32 * 1024 * 1024 + 1)
        self.assertEqual(self.cli(path, code=2)['error'], 'document_too_large')


if __name__ == '__main__':
    unittest.main(verbosity=2)
