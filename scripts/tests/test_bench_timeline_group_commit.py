"""P2 comparisons preserve failed rounds and never invent missing P99 samples."""
import contextlib
import copy
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_timeline_group_commit import measure, summarize


def result():
    return {
        'requests': {key: {'latency': {'p99_ms': 12.0},
                           'latency_samples_ms': [12.0], 'service_samples_ms': [10.0]}
                     for key in ('cli.logs', 'persistent.logs')},
        'resources': {'daemon_idle': {'rss_max_mib': 20.0},
                      'daemon_load': {'rss_max_mib': 30.0}},
        'self_test_passed': True,
    }


class PairTests(unittest.IsolatedAsyncioTestCase):
    def args(self, root, rounds=1):
        return SimpleNamespace(duration=10, rounds=rounds, baseline_dir=root,
                               candidate_dir=root, baseline_revision='before',
                               candidate_revision='after', output=root / 'report.json')

    async def test_failure_keeps_prior_rounds_without_exception_text(self):
        with tempfile.TemporaryDirectory() as temporary:
            args = self.args(Path(temporary))
            with patch('bench_timeline_group_commit.run_benchmark',
                       side_effect=[result(), RuntimeError('private subprocess detail')]), \
                 contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(RuntimeError):
                    await measure(args)
            report = json.loads(args.output.read_text())
            self.assertFalse(report['complete'])
            self.assertEqual(len(report['results']), 1)
            self.assertEqual(report['failure'], {'case': 'candidate', 'round': 1,
                                                'error_type': 'RuntimeError'})
            self.assertNotIn('private subprocess detail', args.output.read_text())
            self.assertNotIn('latency_samples_ms', report['results'][0]['report']['requests']['cli.logs'])

    async def test_missing_samples_save_finished_but_failed_comparison(self):
        failed = result()
        failed['self_test_passed'] = False
        failed['requests']['cli.logs']['latency']['p99_ms'] = None
        failed['resources']['daemon_load']['rss_max_mib'] = None
        with tempfile.TemporaryDirectory() as temporary:
            args = self.args(Path(temporary), rounds=2)
            # Alternating pairs: baseline/candidate, then candidate/baseline.
            with patch('bench_timeline_group_commit.run_benchmark',
                       side_effect=[result(), failed, result(), result()]), \
                 contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, 'benchmark_integrity_failed'):
                    await measure(args)
            report = json.loads(args.output.read_text())
            self.assertTrue(report['complete'])
            self.assertEqual([row['case'] for row in report['results']],
                             ['baseline', 'candidate', 'candidate', 'baseline'])
            self.assertEqual(report['summary']['baseline']['cli_logs_p99_ms'], 12)
            self.assertIsNone(report['summary']['candidate']['cli_logs_p99_ms'])
            self.assertIsNone(report['summary']['candidate']['load_rss_mib'])
            self.assertFalse(report['summary']['candidate']['integrity_passed'])

    def test_valid_rounds_compute_medians_without_changing_input(self):
        rows = [result() for _ in range(3)]
        rows[1]['requests']['cli.logs']['latency']['p99_ms'] = 5.0
        rows[2]['requests']['cli.logs']['latency']['p99_ms'] = 40.0
        original = copy.deepcopy(rows)
        self.assertEqual(summarize(rows)['cli_logs_p99_ms'], 12.0)
        self.assertEqual(rows, original)
