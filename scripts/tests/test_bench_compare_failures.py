"""Compare must retain startup failures and safely reach the remaining targets.

All transports/processes here are isolated offline fixtures, not daemon metrics.
"""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_high_concurrency import execute, save
from benchlib.model import BenchConfig
from benchlib.target import FixtureTarget


class CompareFailureTests(unittest.IsolatedAsyncioTestCase):
    async def run_case(self, failure):
        targets, calls, checkpoints = [], [], []
        # Give the healthy TCP fixture several 20 Hz ticks even if spawning
        # the CLI briefly stalls the event loop. Keep all integrity checks.
        config = replace(BenchConfig.quick(), duration=0.4, warmup=0,
                         idle_seconds=0.03, connections=1, agents=1,
                         cold_runs=1, short_rate=1, timeout=0.5)

        class OwnedTarget(FixtureTarget):
            def __init__(self, backend):
                super().__init__()
                self.backend = backend
                self.stage = 'start_daemon'
                self.diagnostics = {}
                self.require_first_events = backend == 'node' and failure == 'first_events'

            async def start(self, config):
                calls.append(self.backend)
                await super().start(config)
                if self.backend == 'node':
                    if failure == 'startup':
                        raise RuntimeError('token=private; /home/secret')
                    if failure == 'cancelled':
                        raise asyncio.CancelledError
                    if failure == 'cleanup':
                        raise RuntimeError('startup_failed')

            async def begin_streams(self):
                self.stage = 'first_events'

            async def connect(self, agent):
                session = await super().connect(agent)
                if self.require_first_events:
                    async def missing():
                        await asyncio.Future()
                    session.next_event = missing
                return session

            def source_diagnostics(self):
                return {'0': {'healthy': True, 'phase': 'emitting', 'emitted': 10}}

            async def stop(self):
                await super().stop()
                if self.backend == 'node' and failure == 'cleanup':
                    raise RuntimeError('cleanup_failed')

        def create(backend, *_):
            target = OwnedTarget(backend)
            targets.append(target)
            return target

        def checkpoint(path, report):
            save(path, report)
            checkpoints.append(json.loads(path.read_text()))

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'compare.json'
            with patch('bench_high_concurrency.ReleaseTarget', side_effect=create), \
                 patch('bench_high_concurrency.save', side_effect=checkpoint), \
                 patch('bench_high_concurrency.progress'):
                if failure == 'cancelled':
                    with self.assertRaises(asyncio.CancelledError):
                        await execute(config, 'compare', 3, path)
                    self.assertFalse(path.exists())
                elif failure == 'cleanup':
                    with self.assertRaisesRegex(RuntimeError, 'cleanup_failed'):
                        await execute(config, 'compare', 3, path)
                else:
                    report = await execute(config, 'compare', 3, path)
                    self.assertTrue(report['complete'])
                    self.assertEqual(len(report['results']), 6)
                    self.assertFalse(report['acceptance']['eligible'])
                    self.assertFalse(report['acceptance']['passed'])
                    self.assertIsNone(report['perf_gain'])
                    self.assertIsNone(report['mem_reduction'])
                    self.assertEqual(calls, ['node', 'rust'] * 3)
                    self.assertEqual(report['summary']['node']['completed_rounds'], 0)
                    self.assertEqual(report['summary']['rust']['completed_rounds'], 3)
                    self.assertIsNone(report['summary']['node']['persistent_p99_ms'])
                    self.assertIsNone(report['summary']['node']['idle_rss_mib'])
                    for index, row in enumerate(report['results']):
                        self.assertEqual(row['round'], index // 2 + 1)
                        if row['backend'] == 'node':
                            self.assertEqual(row['error'], 'benchmark_failed')
                            self.assertFalse(row['self_test_passed'])
                            self.assertIsNone(row['elapsed_seconds'])
                            if failure == 'first_events':
                                evidence = row['stream_diagnostics']['by_subscription']['0']
                                self.assertIsNone(evidence['first_seq'])
                                self.assertIn('first_event_timeout', evidence['error_codes'])
                        else:
                            self.assertNotIn('error', row)
                            self.assertTrue(row['self_test_passed'], row['acceptance']['checks'])
                    # The original exception is checkpointed before another target starts.
                    first = checkpoints[0]
                    self.assertFalse(first['complete'])
                    self.assertEqual(first['failed_backend'], 'node')
                    self.assertEqual(first['results'], [])
                    self.assertEqual(json.loads(path.read_text()), report)
                if failure in ('cancelled', 'cleanup'):
                    self.assertEqual(calls, ['node'])
                for report in checkpoints:
                    self.assertNotIn('private', json.dumps(report))
                    self.assertNotIn('/home/secret', json.dumps(report))
        for target in targets:
            self.assertFalse(target.root.exists())
            self.assertIsNotNone(target.process.returncode)
            self.assertEqual(target.cleanup_completed, failure != 'cleanup')

    async def test_startup_failure_retained_across_three_pairs(self):
        await self.run_case('startup')

    async def test_first_event_timeout_retained_across_three_pairs(self):
        await self.run_case('first_events')

    async def test_cleanup_failure_stops_before_next_target(self):
        await self.run_case('cleanup')

    async def test_cancellation_cleans_up_and_stops_comparison(self):
        await self.run_case('cancelled')


if __name__ == '__main__':
    unittest.main()
