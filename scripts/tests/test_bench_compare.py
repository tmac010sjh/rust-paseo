"""A failed target must still produce an honest paired comparison report."""
import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_high_concurrency import compare_reports
from benchlib.model import OPERATIONS


def result(backend):
    requests = {bucket: {'latency': {'p50_ms': 2.0, 'p99_ms': 4.0}}
                for bucket in ['persistent', 'cli', 'cold_start'] +
                [f'{family}.{op}' for family in ('persistent', 'cli') for op in OPERATIONS]}
    return {'backend': backend, 'requests': requests, 'throughput_rps': 70,
            'resources': {'daemon_idle': {'rss_max_mib': 20},
                          'daemon_load': {'rss_max_mib': 40, 'vmhwm_mib': 42,
                                          'cpu_mean_pct': 30}},
            'self_test_passed': True, 'acceptance': {'eligible': True, 'passed': True}}


class ComparisonTests(unittest.TestCase):
    def test_timeout_and_missing_samples_preserve_failure_without_fake_gain(self):
        rows = [result(backend) for _ in range(3) for backend in ('node', 'rust')]
        failed = rows[2]
        failed['self_test_passed'] = failed['acceptance']['passed'] = False
        failed['requests']['persistent']['latency'] = {'p50_ms': None, 'p99_ms': None}
        failed['requests']['persistent.logs']['latency'] = {'p50_ms': None, 'p99_ms': None}
        failed['resources']['daemon_load']['cpu_mean_pct'] = None
        report = compare_reports(rows)
        self.assertTrue(report['acceptance']['eligible'])
        self.assertFalse(report['acceptance']['passed'])
        self.assertIsNone(report['summary']['node']['persistent_p99_ms'])
        self.assertIsNone(report['summary']['node']['by_operation']['persistent.logs']['p50_ms'])
        self.assertIsNone(report['summary']['node']['daemon_cpu_pct'])
        self.assertIsNone(report['perf_gain'])
        self.assertIsNone(report['mem_reduction'])
        self.assertEqual(report['summary']['rust']['persistent_p99_ms'], 4)

    def test_slow_command_is_visible_and_three_pairs_are_required(self):
        rows = [result('node'), result('rust')]
        rows[1]['requests']['persistent.logs']['latency']['p99_ms'] = 80
        rows[1]['acceptance']['passed'] = False
        report = compare_reports(rows)
        self.assertEqual(report['summary']['rust']['persistent_p50_ms'], 2)
        self.assertEqual(report['summary']['rust']['by_operation']['persistent.logs']['p99_ms'], 80)
        self.assertEqual(report['summary']['rust']['load_vmhwm_mib'], 42)
        self.assertFalse(report['acceptance']['eligible'])
        self.assertFalse(report['acceptance']['passed'])
        report = compare_reports(copy.deepcopy(rows) * 3)
        self.assertTrue(report['acceptance']['eligible'])
        self.assertFalse(report['acceptance']['passed'])

    def test_unpaired_targets_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'unpaired_comparison'):
            compare_reports([result('rust')])
