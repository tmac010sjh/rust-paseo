"""Real subreaper reuse: hot collectors, always cold CLI processes."""

import asyncio
import base64
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.cpu_lifecycle import (LifecycleWorkers, _cancelled_ledger, account_lifecycle,
                                    run_owned_tree_async, summarize_collector_usage,
                                    summarize_lifecycle_reports)
from benchlib.process import isolated_env, run_owned_with_lifecycle


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory(prefix='rp4g-worker-')
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = isolated_env(self.root)
        self.workers = LifecycleWorkers(self.root, self.env)
        self.addAsyncCleanup(self.workers.close)
        await self.workers.prepare()

    async def invoke(self, code):
        return await run_owned_tree_async([sys.executable, '-B', '-c', code],
                                          cwd=self.root, env=self.env, workers=self.workers)

    async def test_pid_and_kernel_ledger_boundaries(self):
        code = 'import json,os; print(json.dumps([os.getpid(), os.getppid()]))'
        first, second = await self.invoke(code), await self.invoke(code)
        pid1, parent1 = json.loads(first.stdout)
        pid2, parent2 = json.loads(second.stdout)
        self.assertNotEqual(pid1, pid2)
        self.assertEqual(parent1, parent2)
        self.assertEqual(parent1, self.workers.idle[0].pid)
        self.assertEqual(first.trace['children_usage_after'], second.trace['children_usage_before'])
        for result in (first, second):
            self.assertTrue(result.report['kernel_usage_matches'])
            self.assertTrue(result.report['workload_successful'])
            self.assertEqual(len(result.trace['records']), 1)
        # /proc limits RUSAGE_SELF to ticks. If both calls returned the lifetime
        # usage, the sum would include Python startup twice.
        fields = Path(f'/proc/{parent1}/stat').read_text().rsplit(')', 1)[1].split()
        import os
        observed = (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')
        charged = sum(sum(result.collector_usage.values()) for result in (first, second)) / 1e6
        self.assertLessEqual(charged, observed + 2 / os.sysconf('SC_CLK_TCK'))
        await self.workers.close()
        self.assertFalse(Path(f'/proc/{parent1}').exists())

    async def test_short_exits_match_kernel_and_reject_changed_usage(self):
        for _ in range(100):
            result = await run_owned_tree_async(['/usr/bin/true'], cwd=self.root, env=self.env,
                                                workers=self.workers)
            self.assertEqual(result.report['root_exit_code'], 0)
            self.assertTrue(result.trace['all_children_reaped'])
            self.assertTrue(result.report['workload_successful'], result.report['issues'])
            self.assertTrue(result.report['kernel_usage_matches'])
        # Reconciliation must still catch a discrepancy beyond one us per row.
        trace = result.trace
        trace['children_usage_after']['user_us'] += 3
        rejected = account_lifecycle(trace)
        self.assertFalse(rejected['workload_successful'])
        self.assertIn('kernel_usage_mismatch', rejected['issues'])

    async def test_overlapping_requests_do_not_serialize(self):
        # Each real CLI waits on the other. A single queued collector cannot
        # produce either success. No networking or external daemon involved.
        def code(own, peer):
            return f'''from pathlib import Path
import os, time
Path('{own}').touch()
until = time.monotonic() + 5
while not Path('{peer}').exists():
    assert time.monotonic() < until
    time.sleep(0.01)
print(os.getppid())'''
        first, second = await asyncio.gather(self.invoke(code('a', 'b')), self.invoke(code('b', 'a')))
        self.assertNotEqual(first.stdout, second.stdout)
        self.assertTrue(all(row.report['workload_successful'] for row in (first, second)))
        self.assertEqual(len(self.workers.idle), 2)

    async def test_nonzero_exit_retires_worker_and_next_cli_works(self):
        original = self.workers.idle[0]
        result = await self.invoke('raise SystemExit(7)')
        self.assertFalse(result.report['workload_successful'])
        self.assertEqual(result.trace['records'][0]['exit_code'], 7)
        self.assertEqual(original.returncode, 0)
        self.assertFalse(self.workers.idle)
        result = await self.invoke('print("ok")')
        self.assertEqual(result.stdout, b'ok\n')
        self.assertIsNot(self.workers.idle[0], original)

    async def test_cancel_racing_success_preserves_only_verified_usage(self):
        result = await self.invoke('print("private-output")')
        payload = dict(schema_version=1, trace=result.trace, report=result.report,
                       stdout_b64=base64.b64encode(result.stdout).decode('ascii'),
                       collector_usage=result.collector_usage)

        def decode(**updates):
            return _cancelled_ledger(json.dumps({**payload, **updates}).encode(), 1024)

        report, usage = decode()
        self.assertTrue(report['cancelled'])
        self.assertFalse(report['workload_successful'])
        self.assertEqual(report['total'], result.report['total'])
        self.assertEqual(usage, result.collector_usage)
        self.assertNotIn('private-output', json.dumps(report))
        self.assertIsNone(decode(report=dict(result.report, root_exit_code=99)))
        self.assertIsNone(decode(collector_usage={'user_us': -1, 'system_us': 0}))
        after = result.trace['children_usage_after']
        for update in [dict(all_children_reaped=False), dict(collection_issues=['collector_error']),
                       dict(measurement_kind='cpu_lifecycle_fixture'),
                       dict(children_usage_after=dict(after, user_us=after['user_us']+100))]:
            trace = dict(result.trace, **update)
            self.assertIsNone(decode(trace=trace, report=account_lifecycle(trace)))
        for reply in (None, b'', b'{', b'{}'):
            self.assertIsNone(_cancelled_ledger(reply, 1024))

    async def test_missing_worker_reply_invalidates_both_phase_totals(self):
        owner = SimpleNamespace(lifecycle_workers=self.workers)
        argv = [sys.executable, '-B', '-c', 'pass']
        await run_owned_with_lifecycle(owner, argv, self.root, self.env)
        # EOF on an idle, real collector. No child is live or orphaned.
        worker = self.workers.idle[0]
        worker.stdin.close()
        await worker.wait()
        with self.assertRaises((OSError, RuntimeError)):
            await run_owned_with_lifecycle(owner, argv, self.root, self.env)
        self.assertEqual(owner.cli_lifecycle_errors, 1)
        self.assertFalse(self.workers.idle)
        for scope in (summarize_lifecycle_reports(owner.cli_lifecycle_reports, 1, owner.cli_lifecycle_errors),
                      summarize_collector_usage(owner.cli_collector_usages, 1, owner.cli_lifecycle_errors)):
            self.assertEqual(scope['invocations'], 2)
            self.assertFalse(scope['complete'])
            self.assertIsNone(scope['cpu_mean_pct'])

    async def test_cancel_before_ready_reaps_the_collector_without_dispatch(self):
        workers = LifecycleWorkers(self.root, self.env)
        self.addAsyncCleanup(workers.close)
        owner = SimpleNamespace(lifecycle_workers=workers)
        # A real process with a deliberately stalled ready handshake.
        worker = self.root / 'late.py'
        worker.write_text('import os, time, pathlib\n'
                          'pathlib.Path("started").write_text(str(os.getpid()))\n'
                          'time.sleep(30)\n')
        marker = self.root / 'started'
        command = [sys.executable, '-B', '-c', 'open("unexpected", "w").close()']
        with patch('benchlib.cpu_lifecycle.WORKER', worker):
            request = asyncio.create_task(run_owned_with_lifecycle(owner, command, self.root, self.env))
            try:
                async with asyncio.timeout(5):
                    while not marker.exists() or not marker.read_text():
                        await asyncio.sleep(.01)
            finally:
                request.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await request
        self.assertEqual(workers.cancelled_during_acquire, 1)
        self.assertEqual(owner.cli_lifecycle_errors, 1)
        self.assertFalse(Path('/proc', marker.read_text()).exists())
        self.assertFalse((self.root / 'unexpected').exists())
        self.assertFalse(hasattr(owner, 'cli_lifecycle_reports'))
        self.assertEqual(await run_owned_with_lifecycle(owner, [sys.executable, '-B', '-c', 'pass'],
                                                        self.root, self.env), b'')
        self.assertEqual(workers.cancelled_during_acquire, 1)

    async def test_cannot_cross_home_or_reuse_after_shutdown(self):
        with self.assertRaisesRegex(RuntimeError, 'scope_changed'):
            await self.workers.acquire(self.root, {**self.env, 'HOME': str(self.root)})
        await self.workers.close()
        with self.assertRaisesRegex(RuntimeError, 'scope_changed'):
            await self.invoke('pass')


if __name__ == '__main__':
    unittest.main()
