"""Real lifecycle CPU accounting and independent Fraction ledger checks."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
LIFECYCLE = SCRIPTS / 'bench_daemon_cpu_lifecycle.py'


class OwnedTreeCpuTests(unittest.TestCase):
    def test_isolated_real_process_tree_smoke_and_kernel_rusage_reconciliation(self):
        with tempfile.TemporaryDirectory(prefix='rp-4g-lifecycle-test-') as directory:
            output = Path(directory) / 'smoke.json'
            result = subprocess.run([sys.executable, '-B', str(LIFECYCLE), 'smoke',
                                     '--output', str(output)], cwd=directory,
                                    text=True, capture_output=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout[-1000:])
        report = json.loads(result.stdout)
        self.assertTrue(report['passed'])
        self.assertEqual(report['cases'], 8)
        for case in report['results']:
            with self.subTest(case=case['case']):
                self.assertTrue(case['passed'], case)
                self.assertTrue(case['report']['complete'], case)
                self.assertTrue(case['report']['kernel_usage_matches'], case)
                self.assertTrue(case['temporary_root_removed'], case)
                self.assertFalse(case['report']['acceptance']['eligible'])

    def test_lifecycle_fraction_oracle_uses_candidate_jsonl_subprocess(self):
        sys.path.insert(0, str(SCRIPTS))
        from bench_daemon_cpu_lifecycle_oracle import run
        result = run()
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['cases'], 3)
        self.assertFalse(result['acceptance']['eligible'])

    def test_only_explicitly_isolated_helper_can_enable_subreaper(self):
        sys.path.insert(0, str(SCRIPTS))
        from benchlib.cpu_lifecycle import run_owned_tree
        with self.assertRaisesRegex(ValueError, 'lifecycle_requires_isolated_helper'):
            run_owned_tree([sys.executable, '-B', '-c', 'pass'])


class AsyncLifecycleWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_returns_cli_cpu_and_separate_collector_cpu(self):
        sys.path.insert(0, str(SCRIPTS))
        from benchlib.cpu_lifecycle import (run_owned_tree_async,
                                            summarize_collector_usage,
                                            summarize_lifecycle_reports)
        from benchlib.process import isolated_env
        with tempfile.TemporaryDirectory(prefix='rp-4g-lifecycle-worker-') as directory:
            root = Path(directory)
            result = await run_owned_tree_async(
                [sys.executable, '-B', '-c', "print('worker-ok')"],
                cwd=root, env=isolated_env(root), timeout_seconds=3)
        self.assertEqual(result.stdout, b'worker-ok\n')
        self.assertTrue(result.report['complete'])
        self.assertTrue(result.report['workload_successful'])
        self.assertGreaterEqual(result.collector_usage['user_us'], 0)
        ledger = summarize_lifecycle_reports([result.report], result.report['window_seconds'])
        collector = summarize_collector_usage([result.collector_usage], result.report['window_seconds'])
        self.assertTrue(ledger['complete'], ledger)
        self.assertTrue(collector['complete'], collector)
        self.assertNotEqual(ledger['observed_cpu_seconds'], collector['observed_cpu_seconds'])

    async def test_worker_keeps_nonzero_cli_as_accounted_failure(self):
        sys.path.insert(0, str(SCRIPTS))
        from benchlib.cpu_lifecycle import run_owned_tree_async
        from benchlib.process import isolated_env
        with tempfile.TemporaryDirectory(prefix='rp-4g-lifecycle-worker-fail-') as directory:
            root = Path(directory)
            result = await run_owned_tree_async(
                [sys.executable, '-B', '-c', 'raise SystemExit(7)'],
                cwd=root, env=isolated_env(root), timeout_seconds=3)
        self.assertTrue(result.report['complete'])
        self.assertFalse(result.report['workload_successful'])
        self.assertEqual(result.report['root_exit_code'], 7)
