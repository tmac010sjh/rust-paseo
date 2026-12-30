"""The wait4 control must preserve rejected calls and never emit their responses."""
import asyncio
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from cli_control import BenchConfig, DiagnosticTarget, PROCESS_CHECKS, rejection


class CliControlTests(unittest.TestCase):
    def test_python_noop_is_an_isolated_diagnostic_only(self):
        command = [sys.executable, '-B', HERE / 'cli_control.py', '--python-noop']
        conflict = subprocess.run([*command, '--archive', '/bin/false'], capture_output=True, timeout=10)
        self.assertEqual(conflict.returncode, 2)
        process = subprocess.run(command, capture_output=True, timeout=60)
        row = json.loads(process.stdout)
        self.assertEqual(row['kind'], 'python_wait4_diagnostic')
        self.assertIs(row['admissible'], False)
        self.assertIs(row['eligible'], False)
        self.assertNotIn('archive_sha256', row)
        if not PROCESS_CHECKS:
            self.assertEqual(row['error'], 'wait4_driver_unavailable')
            self.assertEqual(process.returncode, 1)
            return
        self.assertIs(row['no_orphans'], True)
        self.assertEqual(row['attempts'], 100)
        self.assertEqual(row['reaped_cleanly'], 100)
        self.assertLessEqual(row['accounting_only'], row['failed'])
        self.assertEqual(len(row['examples']), min(row['accounting_only'], 5))
        self.assertIs(row['reproduced'], row['accounting_only'] > 0)
        self.assertEqual(process.returncode, 0 if row['reproduced'] else 1)
        for sample in row['examples']:
            self.assertTrue(sample['accounting_only'])
            self.assertEqual(sample['exit_code'], 0)
            self.assertGreater(max(map(abs, sample['kernel_minus_wait4'].values())), 1)

    def test_unknown_package_is_never_executed_or_qualified(self):
        result = subprocess.run([sys.executable, '-B', HERE / 'cli_control.py', '--archive', '/bin/false'],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout), {
            'kind': 'cli_wait4_diagnostic', 'admissible': False, 'eligible': False, 'reproduced': False,
            'error': 'ValueError' if PROCESS_CHECKS else 'wait4_driver_unavailable'})

    def test_mismatch_requires_valid_content_clean_exit_and_excess_delta(self):
        target = DiagnosticTarget('rust')
        target.agent_ids = ['private-agent']
        target.config = BenchConfig()
        target.expected_workspaces = ['private-workspace']
        report = dict(issues=['kernel_usage_mismatch'], kernel_usage_matches=False, root_exit_code=0,
                      timed_out=False, stdout_truncated=False)
        trace = dict(records=[dict(user_us=50, system_us=80)], all_children_reaped=True,
                     children_usage_before=dict(user_us=10, system_us=5),
                     children_usage_after=dict(user_us=57, system_us=81))
        result = SimpleNamespace(stdout=b'[{"workspaceId":"private-workspace"}]', report=report, trace=trace)

        def inspect(command='workspace'):
            return rejection(target, ['unused', '--home', 'unused', command, 'private-agent'], result)

        row = inspect()
        self.assertNotIn('private', json.dumps(row))
        self.assertEqual(row['kernel_minus_wait4'], {'user_us': -3, 'system_us': -4})
        self.assertTrue(row['accounting_only'])
        for changes in (dict(root_exit_code=1), dict(issues=['kernel_usage_mismatch', 'collector_error']),
                        dict(kernel_usage_matches=True), dict(timed_out=True), dict(stdout_truncated=True),
                        dict(cancelled=True)):
            with self.subTest(changes=changes):
                result.report = {**report, **changes}
                self.assertFalse(inspect()['accounting_only'])
        result.report = report
        trace['children_usage_after'].update(user_us=59, system_us=86)
        self.assertFalse(inspect()['accounting_only'])
        trace['children_usage_after']['system_us'] += 1
        self.assertTrue(inspect()['accounting_only'])
        for data in (b'', b'[{}]', b'[{"workspaceId":"wrong"}]'):
            result.stdout = data
            self.assertFalse(inspect()['accounting_only'])
        result.stdout = b'{"Id":"private-agent"}'
        self.assertTrue(inspect('inspect')['accounting_only'])
        result.stdout = b'{"agentId":"private-agent","items":[{"type":"user_message","text":"wrong"}]}'
        self.assertFalse(inspect('logs')['accounting_only'])

    if PROCESS_CHECKS:
        def test_real_nonzero_process_remains_a_failed_call(self):
            from benchlib.cpu_lifecycle import LifecycleWorkers
            from benchlib.process import isolated_env

            async def run(root):
                target = DiagnosticTarget('rust')
                target.agent_ids = ['private-agent']
                target.stage, target.rejected = 'measuring', []
                target.root, target.env = root, isolated_env(root)
                target.lifecycle_workers = LifecycleWorkers(root, target.env)
                try:
                    with self.assertRaisesRegex(RuntimeError, 'child_failed'):
                        await target.run_cli(['/bin/false', '--home', str(root), 'inspect', 'private-agent'])
                finally:
                    await target.lifecycle_workers.close()
                self.assertEqual(len(target.cli_lifecycle_reports), 1)
                self.assertEqual(len(target.cli_collector_usages), 1)
                self.assertEqual(target.rejected[0]['exit_code'], 1)
                self.assertFalse(target.rejected[0]['response_valid'])
                self.assertFalse(target.rejected[0]['accounting_only'])

            with tempfile.TemporaryDirectory() as root:
                asyncio.run(run(Path(root)))


if __name__ == '__main__':
    unittest.main()
