"""A profile interruption must not silently discard the failure evidence."""

import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bench_daemon_cpu_hotspots as hotspots


class DiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = tempfile.TemporaryDirectory(prefix='rp4g-diagnostic-')
        self.addCleanup(root.cleanup)
        self.output = Path(root.name) / 'run.json'
        self.enterContext(patch.dict(os.environ, CARGO_TARGET_DIR=root.name))
        self.window = self.enterContext(patch.object(hotspots, 'DaemonProfile')).return_value
        self.window.result = {'enable_ack': True, 'profile_usable': False}
        self.run_profile = self.enterContext(patch.object(hotspots, 'run_with_progress'))

    def read(self):
        raw = self.output.read_text()
        self.assertNotIn('private-command', raw)
        self.assertNotIn(str(self.output.parent), raw)
        self.assertEqual(list(self.output.parent.iterdir()), [self.output])
        return json.loads(raw)

    async def test_interrupted_benchmark_keeps_safe_evidence_and_propagates(self):
        for exc, kind in ((asyncio.CancelledError('private-command'), 'cancelled'),
                          (subprocess.TimeoutExpired('private-command', 1), 'subprocess_timeout'),
                          (subprocess.CalledProcessError(1, 'private-command'), 'subprocess'),
                          (TimeoutError('private-command'), 'timeout')):
            with self.subTest(kind=kind):
                async def fail(target, *_):
                    target.stage = 'measuring'
                    target.diagnostics = {'startup_ready': True}
                    target.cleanup_completed = True
                    raise exc

                self.run_profile.side_effect = fail
                with self.assertRaises(type(exc)):
                    await hotspots.diagnose(1, self.output)
                result = self.read()
                self.assertEqual(result['failure_kind'], kind)
                self.assertFalse(result['sigterm_received'])
                self.assertFalse(result['complete'])
                self.assertTrue(result['cleanup_completed'])
                self.assertTrue(result['profile']['enable_ack'])
                self.assertTrue(result['stream_diagnostics']['startup_ready'])
                self.assertEqual(result['failed_stage'], 'measuring')

    async def test_sigterm_is_distinct_from_an_internal_cancellation(self):
        async def interrupted(*_):
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.sleep(2)

        self.run_profile.side_effect = interrupted
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.create_task(hotspots.diagnose(1, self.output))
        result = self.read()
        self.assertTrue(result['sigterm_received'])
        self.assertFalse(result['cleanup_completed'])
        self.assertFalse(result['complete'])

    async def test_decode_failure_preserves_finished_measurement(self):
        self.run_profile.return_value = {'requests': {'cli': {'offered': 20}}}
        self.window.summarize.side_effect = subprocess.CalledProcessError(1, 'private-command')
        with self.assertRaises(subprocess.CalledProcessError):
            await hotspots.diagnose(1, self.output)
        result = self.read()
        self.assertTrue(result['complete'])
        self.assertEqual(result['requests']['cli']['offered'], 20)
        self.assertFalse(result['profile']['profile_usable'])
        self.assertEqual(result['failed_stage'], 'decode_profile')
        self.assertEqual(result['failure_kind'], 'subprocess')

    def test_report_write_failure_has_fixed_cli_error(self):
        # An existing directory cannot be atomically replaced by a report.
        self.output.mkdir()
        result = subprocess.run([sys.executable, '-B', hotspots.__file__, '--duration', '1',
                                 '--output', self.output], capture_output=True, timeout=30, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)['failure_kind'], 'report_write')
        self.assertNotIn(str(self.output.parent), result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
