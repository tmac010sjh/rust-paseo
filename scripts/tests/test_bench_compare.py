"""A failed target must still produce an honest paired comparison report."""
import asyncio
import copy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_high_concurrency import compare_reports, run_with_progress
from benchlib.model import BenchConfig, OPERATIONS


def result(backend):
    requests = {bucket: {'latency': {'p50_ms': 2.0, 'p99_ms': 4.0}}
                for bucket in ['persistent', 'cli', 'cold_start'] +
                [f'{family}.{op}' for family in ('persistent', 'cli') for op in OPERATIONS]}
    return {'backend': backend, 'requests': requests, 'throughput_rps': 70,
            'resources': {'daemon_idle': {'rss_max_mib': 20},
                          'daemon_load': {'rss_max_mib': 40, 'vmhwm_mib': 42,
                                          'cpu_mean_pct': 30}},
            'self_test_passed': True, 'acceptance': {'eligible': True, 'passed': True}}


class ProgressTests(unittest.IsolatedAsyncioTestCase):
    async def check_ticker_cleanup(self, fail):
        ticked = asyncio.Event()
        cancelled = asyncio.Event()
        events = []
        sleeps = []

        class Target:
            stage = 'measuring'

        async def fake_sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) > 1:
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    cancelled.set()
                    raise

        def capture(event, backend, round_index, stage, elapsed):
            events.append((event, backend, round_index, stage))
            if event == 'benchmark_progress':
                ticked.set()

        async def benchmark(*_):
            await ticked.wait()
            if fail:
                raise RuntimeError('fixed_failure')
            return {'passed': True}

        with patch('bench_high_concurrency.asyncio.sleep', side_effect=fake_sleep), \
             patch('bench_high_concurrency.progress', side_effect=capture), \
             patch('bench_high_concurrency.run_benchmark', side_effect=benchmark):
            if fail:
                with self.assertRaisesRegex(RuntimeError, 'fixed_failure'):
                    await run_with_progress(Target(), BenchConfig.quick(), 'rust', 2)
            else:
                result = await run_with_progress(Target(), BenchConfig.quick(), 'rust', 2)
                self.assertEqual(result, {'passed': True})
        self.assertTrue(cancelled.is_set(), 'ticker must be cancelled and awaited')
        self.assertEqual(sleeps, [30, 30])
        self.assertEqual(events[0], ('benchmark_start', 'rust', 2, 'not_started'))
        self.assertEqual(events[1], ('benchmark_progress', 'rust', 2, 'measuring'))
        self.assertEqual(len(events), 2 if fail else 3)
        if not fail:
            self.assertEqual(events[2], ('benchmark_complete', 'rust', 2, 'stopped'))

    async def test_ticker_progress_and_cleanup_after_success(self):
        await self.check_ticker_cleanup(False)

    async def test_ticker_is_cleaned_up_when_benchmark_fails(self):
        await self.check_ticker_cleanup(True)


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
