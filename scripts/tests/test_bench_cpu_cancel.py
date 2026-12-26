"""Exercise actual asyncio cancellation without ever orphaning a test CLI to init."""

import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_daemon_cpu_lifecycle import SCENARIOS
from benchlib.cpu_lifecycle import (LifecycleWorkers, _direct_children, _enable_child_subreaper,
                                    summarize_collector_usage, summarize_lifecycle_reports)
from benchlib.process import isolated_env, run_owned_with_lifecycle


async def exercise(kind, reusable):
    owner = SimpleNamespace()
    root = Path.cwd()
    env = isolated_env(root)
    if reusable:
        owner.lifecycle_workers = LifecycleWorkers(root, env)
        await owner.lifecycle_workers.prepare()

    async def invoke(code):
        await run_owned_with_lifecycle(owner, [sys.executable, '-B', '-c', code],
                                       root, env, kind=kind)

    await invoke('pass')  # A successful report must not hide the cancelled one.
    code = SCENARIOS['timeout-detached-child']['code']
    if kind == 'cold':
        # By the time the identities appear, the worker has buffered more
        # than a pipeful of output. It must still be drained during shutdown.
        code = "import sys; sys.stdout.buffer.write(b'x' * 262144); sys.stdout.flush()\n" + code
    request = asyncio.create_task(invoke(code))
    identities = root / 'owned-identities'
    async with asyncio.timeout(5):
        while not identities.exists() or len(identities.read_text().splitlines()) != 2:
            await asyncio.sleep(0.01)
    try:
        if kind == 'load':
            await asyncio.wait_for(request, 0.05)  # Same cancellation path as offer_load.
        else:
            request.cancel()
            await request
    except asyncio.TimeoutError:
        outcome = 'timeout'
    except asyncio.CancelledError:
        outcome = 'cancelled'
    else:
        outcome = 'unexpected_success'
    if reusable:
        assert not owner.lifecycle_workers.idle
        await owner.lifecycle_workers.close()
    prefix = 'cli' if kind == 'load' else 'cold'
    errors = getattr(owner, f'{prefix}_lifecycle_errors', 0)
    reports = getattr(owner, f'{prefix}_lifecycle_reports')
    cli = summarize_lifecycle_reports(reports, 1, errors)
    collector = summarize_collector_usage(getattr(owner, f'{prefix}_collector_usages'), 1, errors)
    return {'outcome': outcome, 'errors': errors, 'accounted': cli['accounted_invocations'],
            'invocations': [scope['invocations'] for scope in (cli, collector)],
            'complete': [scope['complete'] for scope in (cli, collector)],
            'has_cpu': [bool(scope['cpu_mean_pct']) for scope in (cli, collector)],
            'reaps': reports[-1]['total']['reaped_subtrees'],
            'matches': cli['kernel_usage_matches'], 'successful': cli['workload_successful'],
            'cancelled': cli.get('cancelled_invocations'), 'internal': cli['timed_out_invocations']}


def guarded_case(kind):
    # Only this fresh subprocess is a fallback reaper. A correct worker leaves
    # it no descendants, even when the CLI's child has started another session.
    _enable_child_subreaper()
    try:
        report = asyncio.run(exercise(kind.removesuffix('-reuse'), kind.endswith('-reuse')))
        report['leftover_children'] = len(_direct_children())
        return report
    finally:
        # On regression, safely kill and reap only our adopted children, then
        # any newly adopted descendants. No process group or host-wide scan.
        while children := _direct_children():
            for pid in children:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)


@unittest.skipUnless(sys.platform.startswith('linux'), 'requires Linux subreaper')
class LifecycleCancellationTests(unittest.TestCase):
    def check_case(self, kind, outcome):
        with tempfile.TemporaryDirectory(prefix='rp-4g-cancel-') as directory:
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()),
                                     '--guard', kind], cwd=directory, env=isolated_env(Path(directory)),
                                    capture_output=True, text=True, timeout=25, check=True)
        self.assertEqual(json.loads(result.stdout), {
            'outcome': outcome, 'leftover_children': 0, 'errors': 0, 'accounted': 2,
            'invocations': [2, 2], 'complete': [True, True], 'has_cpu': [True, True],
            'reaps': 2, 'matches': True, 'successful': False, 'cancelled': 1, 'internal': 0})

    def test_load_deadline_reaps_detached_tree_and_keeps_verified_ledger(self):
        self.check_case('load', 'timeout')

    def test_reused_worker_reaps_detached_tree_and_is_retired_on_cancel(self):
        self.check_case('load-reuse', 'timeout')
        self.check_case('cold-reuse', 'cancelled')

    def test_cold_cancellation_reaps_detached_tree_and_keeps_verified_ledger(self):
        self.check_case('cold', 'cancelled')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--guard':
        print(json.dumps(guarded_case(sys.argv[2])))
    else:
        unittest.main()
