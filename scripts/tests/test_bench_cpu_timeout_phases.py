"""Preserve the timeout verdict while separating work that was never dispatched."""

import asyncio
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from bench_daemon_cpu_audit import audit_requests
from benchlib.cpu_report import request_view
from benchlib.load import offer_load
from benchlib.model import BenchConfig
from test_bench_cpu_audit import run_with_samples


class TimingTests(unittest.IsolatedAsyncioTestCase):
    async def test_dispatch_after_deadline_never_starts_a_call(self):
        cfg = BenchConfig(duration=.01, connections=1, agents=1, timeout=2)
        # No method exists on either object. Invoking either would fail the test.
        stats, _ = await offer_load(object(), [object()], cfg, cfg.duration,
                                    start=asyncio.get_running_loop().time() - 3)
        for key in ('cli', 'cli.logs', 'persistent', 'persistent.logs'):
            result = stats[key].report(1)
            self.assertEqual(result['timeouts'], 1)
            self.assertEqual(result['error_codes'], {'timeout': 1})
            self.assertEqual(result['timeout_phases'],
                             {'before_dispatch': 1, 'awaiting_result': 0, 'late_result': 0})
            self.assertIsNone(result['latency']['p99_ms'])

    async def test_late_completion_and_raised_timeout_remain_failures(self):
        loop = asyncio.get_running_loop()
        now = loop.time
        offset = 0

        class Target:
            async def cli(self, *_):
                nonlocal offset
                offset += 3  # Return after the deadline before the timer can run.

            async def request(self, *_):
                raise TimeoutError

        cfg = BenchConfig(duration=.01, connections=1, agents=1, timeout=2)
        with patch.object(loop, 'time', lambda: now() + offset):
            stats, _ = await offer_load(Target(), [Target()], cfg, cfg.duration)
        self.assertEqual(stats['cli'].report(1)['timeout_phases']['late_result'], 1)
        self.assertEqual(stats['cli'].succeeded, 0)
        # Also exercise a prompt timer exception.
        target = Target()
        target.cli = target.request
        stats, _ = await offer_load(target, [target], cfg, cfg.duration)
        self.assertEqual(stats['cli'].report(1)['timeout_phases']['awaiting_result'], 1)
        self.assertEqual(stats['cli'].timeouts, 1)


class PhaseEvidenceTests(unittest.TestCase):
    def test_absent_is_unknown_and_fields_must_reconcile(self):
        old = {'timeouts': 1}
        self.assertNotIn('timeout_phases', request_view(old))
        parts = dict(before_dispatch=0, awaiting_result=1, late_result=0)
        self.assertEqual(request_view(dict(old, timeout_phases=parts))['timeout_phases'], parts)
        for bad in ({}, dict(parts, another_field=0), dict(parts, late_result=1),
                    dict(parts, awaiting_result=True), dict(parts, before_dispatch=None)):
            with self.assertRaises(ValueError):
                request_view(dict(old, timeout_phases=bad))

    def test_offline_recomputation_rejects_misclassified_operation(self):
        doc = run_with_samples()
        for row in doc['requests'].values():
            row['timeout_phases'] = dict(before_dispatch=0, awaiting_result=0, late_result=0)
        for key in ('cli', 'cli.logs'):
            row = doc['requests'][key]
            row['succeeded'] -= 1
            row['latency_samples_ms'].pop()
            row['service_samples_ms'].pop()
            row['timeouts'] = 1
            row['timeout_phases']['before_dispatch'] = 1
        doc['throughput_rps'] = 20999 / doc['elapsed_seconds']
        audit_requests(doc)
        doc['requests']['cli.logs']['timeout_phases'].update(before_dispatch=0, awaiting_result=1)
        with self.assertRaises(ValueError):
            audit_requests(doc)
