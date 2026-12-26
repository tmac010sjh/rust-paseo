"""Independent Linux accounting check: exec, live tasks, and reaped children."""

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.tree_clock import OwnedTreeClock, clock_report, verified_clock


# No perf API on the reference side. The root measures its own threads using
# process_time and its child using wait4. The child starts a separate session.
ROOT = r'''
import json, os, subprocess, sys, threading, time

def burn():
    until = time.thread_time() + .055
    while time.thread_time() < until:
        pass

print('ready', flush=True)
input()
start = time.process_time()
thread = threading.Thread(target=burn)
thread.start()
thread.join()
code = "import time\ns = time.process_time()\nwhile time.process_time()-s < .12: pass\nprint('busy', flush=True)\ninput()"
child = subprocess.Popen([sys.executable, '-B', '-c', code], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, start_new_session=True)
assert child.stdout.readline() == b'busy\n'
print('live', flush=True)
input()
child.stdin.write(b'release\n')
child.stdin.close()
_, status, usage = os.wait4(child.pid, 0)
child.returncode = os.waitstatus_to_exitcode(status)
assert child.returncode == 0
print(json.dumps([time.process_time() - start, usage.ru_utime + usage.ru_stime]), flush=True)
input()
'''


def point(cpu, wall):
    return dict(task_clock_ns=cpu, enabled_ns=cpu, running_ns=cpu, wall_ns=wall)


class TreeClockTests(unittest.TestCase):
    def test_multicore_and_recomputed_summary(self):
        before, after = point(3_000_000_000, 5_000_000_000), point(9_000_000_000, 7_000_000_000)
        report = clock_report(before, after)
        self.assertEqual(report['cpu_mean_pct'], 300)
        self.assertEqual(report['observed_cpu_seconds'], 6)
        self.assertEqual(verified_clock(report), report)
        for update in ({'complete': False}, {'samples': 1}, {'missing_samples': 1},
                       {'cpu_mean_pct': 30}, {'window_seconds': 5}, {'observed_cpu_seconds': 10}):
            result = verified_clock({**report, **update})
            self.assertFalse(result['complete'])
            self.assertIsNone(result['cpu_mean_pct'])
        self.assertIsNone(verified_clock({**report, 'coverage': 'sampled_processes_only'}))

    def test_no_inference_from_gaps_stalls_or_multiplexing(self):
        before = point(10, 20)
        for after in (None, point(10, 40), point(5, 40), point(20, 19), point(True, 40),
                      dict(point(20, 40), running_ns=19), {'task_clock_ns': 90}):
            result = clock_report(before, after)
            self.assertFalse(result['complete'])
            self.assertIsNone(result['cpu_mean_pct'])
            self.assertTrue(result['issues'])

    def test_pre_exec_failure_closes_handoff(self):
        clock = OwnedTreeClock()
        with self.assertRaises(OSError):
            with clock.launch(['unused']):
                raise OSError('failed_to_spawn')
        self.assertIsNone(clock.channel)
        self.assertIsNone(clock.snapshot())
        clock.close()

    def test_real_ledger(self):
        result = asyncio.run(measure_tree())
        self.assertGreater(result['threaded_root_seconds'], .05)
        self.assertGreater(result['child_wait4_seconds'], .11)
        self.assertGreater(result['live_seconds'], .15)
        self.assertLessEqual(result['live_seconds'], result['observed_seconds'])
        self.assertAlmostEqual(result['observed_seconds'], result['reference_seconds'], delta=.015)


async def measure_tree():
    with tempfile.TemporaryDirectory(prefix='rp4g-clock-') as directory:
        root = Path(directory)
        clock = OwnedTreeClock()
        child = await spawn_owned([sys.executable, '-B', '-c', ROOT], root, isolated_env(root),
                                  stdin=asyncio.subprocess.PIPE, tree_clock=clock)
        try:
            async def line():
                return await asyncio.wait_for(child.stdout.readline(), 10)

            if await line() != b'ready\n':
                raise RuntimeError('tree_clock_exec_failed')
            before = clock.snapshot()
            if before is None or os.get_inheritable(clock.fd):
                raise RuntimeError('inherited_task_clock_unavailable')
            child.stdin.write(b'go\n')
            if await line() != b'live\n':
                raise RuntimeError('tree_clock_child_failed')
            live = clock.snapshot()
            child.stdin.write(b'reap\n')
            own, waited = json.loads(await line())
            after = clock.snapshot()
            child.stdin.write(b'done\n')
            if await asyncio.wait_for(child.wait(), 10) != 0:
                raise RuntimeError('tree_clock_wait_failed')
            return {'threaded_root_seconds': own, 'child_wait4_seconds': waited,
                    'reference_seconds': own + waited,
                    'live_seconds': clock_report(before, live)['observed_cpu_seconds'],
                    'observed_seconds': clock_report(before, after)['observed_cpu_seconds']}
        finally:
            clock.close()
            if child.returncode is None:
                await stop_child(child)


if __name__ == '__main__':
    unittest.main()
