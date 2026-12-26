"""Hotspot evidence never conflates child tasks, leaf cost or inclusive samples."""

import asyncio
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.daemon_profile import DaemonProfile, aggregate
from benchlib.load import run_benchmark
from benchlib.model import BenchConfig
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.release import ReleaseTarget
from benchlib.target import FixtureTarget


SCRIPT = '''101  123456
    4321 malloc (/lib/libc.so.6)
    1234 paseo_storage::a::h0123456789abcdef (/tmp/private/paseo-daemon)
    1235 paseo_storage::a::h0123456789abcdef (/tmp/private/paseo-daemon)

202  123456
    4321 unrelated_child (/tmp/private/paseo-daemon)

101  123456
    9876 0x9876 (/tmp/private/paseo-daemon)
    4321 secret (/tmp/private/other)
    1234 paseo_daemon::fetch (/tmp/private/paseo-daemon)
'''
REPORT = '''# Total Lost Samples: 0
# Samples: 3 of event 'cpu-clock'
   2  [.] malloc  libc.so.6
   1  [.] other   paseo-daemon
'''


class StackTests(unittest.TestCase):
    def test_filters_children_deduplicates_recursion_and_retains_denominator(self):
        result = aggregate(SCRIPT.splitlines(), REPORT, 101)
        self.assertTrue(result['usable'])
        self.assertEqual(result['daemon_samples'], 2)
        self.assertEqual(result['excluded_samples'], 1)
        self.assertEqual(result['stacks_with_named_callers'], 1)
        self.assertIn({'symbol': 'paseo_storage::a', 'samples': 1, 'pct': 50}, result['inclusive'])
        self.assertEqual(len(result['nearest_paseo_frame']), 2)
        for forbidden in ('secret', '0x9876', 'private', 'unrelated_child', '0123456789abcdef'):
            self.assertNotIn(forbidden, json.dumps(result))

    def test_timeline_frames_survive_rank_cut_and_count_each_daemon_stack_once(self):
        update = 'paseo_storage::timeline_index::update_known_append'
        old = 'paseo_storage::timeline_index::scan_batches'
        new = 'paseo_storage::timeline_index::scan_into'
        row = ('serde_json::de::from_trait::<serde_json::read::SliceRead, '
               'paseo_storage::timeline::TimelineRow>')
        frames = [(101, [old, update, row]), (101, [new, new, update]),
                  (101, [old, new, row]), (202, [new, update, row])]
        script = []
        for pid, stack in frames:
            script.append(f'{pid}  100')
            for name in stack + [f'busy_{i}' for i in range(25)]:
                script.append(f'    1234 {name} (/tmp/private/paseo-daemon)')
        report = REPORT.replace('2  [.]', '3  [.]')
        result = aggregate(script, report, 101)
        self.assertEqual(result['daemon_samples'], 3)
        self.assertNotIn(new, {item['symbol'] for item in result['inclusive']})
        counts = result['timeline_stack_counts']
        self.assertEqual(counts['index_scan'], 3)
        self.assertEqual(counts['known_append_scan'], 2)
        self.assertEqual(counts['known_append_row_decode'], 1)
        self.assertEqual(counts['row_decode'], 2)
        self.assertEqual(counts['append_batches'], 0)

    def test_missing_loss_header_malformed_samples_and_flat_profiles_fail(self):
        for script, report in ((SCRIPT, REPORT.replace('Samples: 0', 'Samples: 1')),
                               (SCRIPT, REPORT.split('\n', 1)[1]),
                               (SCRIPT, REPORT.replace('2  [.]', '4  [.]')),
                               (SCRIPT + 'lost malformed event', REPORT),
                               (SCRIPT.replace('malloc', '[unknown]').replace('paseo_storage', '[unknown]'), REPORT),
                               (SCRIPT.replace('paseo_', 'other_'), REPORT)):
            result = aggregate(script.splitlines(), report, 101)
            self.assertFalse(result['usable'])
            self.assertIsNone(result['timeline_stack_counts'])
            self.assertIsNone(result['path_stack_counts'])

    def test_historical_paths_count_exact_closures_and_same_stack_overlap(self):
        candidate = '<paseo_daemon::durable_timeline::State>::append_candidate'
        clone = '<paseo_storage::timeline_reduce::Projection as core::clone::Clone>::clone'
        tail = 'paseo_storage::timeline::read_tail'
        snapshot = 'paseo_storage::timeline_retirement::snapshot_locked'
        frames = [(101, [candidate + '::{closure#0}::{closure#12}', clone, clone]),
                  (101, [candidate + '_other', 'wrapper::<' + clone + '>', snapshot, tail, tail]),
                  (202, [candidate, clone, snapshot, tail])]
        lines = []
        for pid, stack in frames:
            lines.append(f'{pid}  100')
            lines.extend(f'   1234 {name} (/tmp/private/paseo-daemon)' for name in stack)
        counts = aggregate(lines, REPORT, 101)['path_stack_counts']
        self.assertEqual({k: v for k, v in counts.items() if v}, {
            'append_candidate': 1, 'projection_clone': 1, 'candidate_clone': 1,
            'snapshot_locked': 1, 'read_tail': 1, 'snapshot_read_tail': 1})


class CaptureTests(unittest.IsolatedAsyncioTestCase):
    async def test_probe_window_is_ineligible_and_closes(self):
        calls = []

        class Scope:
            async def __aenter__(self):
                calls.append('start')

            async def __aexit__(self, *_):
                calls.append('stop')

        target = FixtureTarget()
        target.profile_window = Scope()
        result = await run_benchmark(target, BenchConfig(duration=.25, cold_runs=1, idle_seconds=0,
                                     warmup=0, connections=2, agents=1, short_rate=1))
        self.assertEqual(calls, ['start', 'stop'])
        self.assertFalse(result['acceptance']['eligible'])
        self.assertEqual(result['acceptance']['reasons'], ['profile_diagnostic_only'])

    @unittest.skipUnless(shutil.which('cc'), 'requires local C compiler')
    async def test_owned_symbolized_target_real_control_and_decoder(self):
        # This is a control-channel self-test, not a Rust or daemon result.
        with tempfile.TemporaryDirectory(prefix='rp4g-perf-test-') as directory:
            root = Path(directory)
            binary = root / 'paseo-daemon'
            env = isolated_env(root)
            source = '''#include <stdio.h>
            __attribute__((noinline)) void paseo_test_spin(void) {
                volatile unsigned long count = 1; for (;;) count++;
            }
            int main(void) { puts("ready"); fflush(stdout); paseo_test_spin(); }
            '''
            subprocess.run(['cc', '-O1', '-g', '-x', 'c', '-o', str(binary), '-'],
                           env=env, cwd=root, text=True, input=source, check=True, timeout=20)
            target = ReleaseTarget('rust', rust_executable=binary)
            window = DaemonProfile(target, root)
            target.process = await spawn_owned([str(binary)], root, env)
            target.pid = target.process.pid
            try:
                self.assertEqual(await asyncio.wait_for(target.process.stdout.readline(), 5), b'ready\n')
                async with window:
                    await asyncio.sleep(1)
            finally:
                await stop_child(target.process)
            result = window.summarize()
            self.assertTrue(result['profile_usable'], result)
            self.assertTrue(result['enable_ack'] and result['disable_ack'])
            self.assertTrue(result['identity_unchanged'] and result['sent_sigint'])
            self.assertFalse(result['forced'])
            self.assertNotIn(str(root), json.dumps(result))


if __name__ == '__main__':
    unittest.main()
