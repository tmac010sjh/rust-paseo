"""Exercise both supervisor phases without using the live queue or Cargo caches."""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('verify_workspace', SCRIPTS / 'verify_workspace.py')
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class WorkspaceGateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        cargo = self.root / 'cargo'
        cargo.write_text('''#!/bin/sh
set -eu
printf '%s\\n' "$*" "$HOME" "$CARGO_TARGET_DIR" "$CARGO_INCREMENTAL" "$RUST_TEST_THREADS" >> "$CARGO_TARGET_DIR/calls"
case "$*" in
    *--no-run) phase=build; touch "$HOME/compiled" ;;
    *) phase=test; test -f "$HOME/compiled" ;;
esac
if [ "$phase" = "$FAIL" ]; then exit 101; fi
if [ "$phase" = "$HANG" ]; then sleep 15 & echo $! > "$CARGO_TARGET_DIR/pid"; wait; fi
''')
        cargo.chmod(0o700)

    def verify(self, fail='', hang=''):
        env = dict(PATH=f'{self.root}:/usr/bin', CARGO_TARGET_DIR=str(self.root), FAIL=fail, HANG=hang)
        output = io.StringIO()
        with patch.dict(os.environ, env, clear=True), contextlib.redirect_stdout(output):
            code = gate.main()
        self.calls = (self.root / 'calls').read_text().splitlines()
        self.summary = output.getvalue().splitlines()[-1]
        self.assertFalse(Path(self.calls[1]).exists())
        return code

    def test_reuses_environment_and_keeps_both_timings_in_tail(self):
        self.assertEqual(self.verify(), 0)
        command = 'test --locked --workspace -j 1'
        self.assertEqual(self.calls[::5], [command + ' --no-run', command])
        self.assertEqual(self.calls[1:5], self.calls[6:10])
        self.assertEqual(self.calls[2:5], [str(self.root), '0', '1'])
        self.assertIn('build elapsed=', self.summary)
        self.assertIn('test elapsed=', self.summary)
        self.assertEqual(self.summary.count('exit=0'), 2)

    def test_target_stays_referenced_across_phases_and_is_released(self):
        def has_reference():
            return any(fd.resolve() == self.root.resolve() for fd in Path('/proc/self/fd').iterdir())

        seen = []
        run_phase = gate.run_phase

        def observe(*args):
            seen.append(has_reference())
            return run_phase(*args)

        with patch.object(gate, 'run_phase', observe):
            self.assertEqual(self.verify(fail='test'), 101)
        self.assertEqual(seen, [True, True])
        self.assertFalse(has_reference())

    def test_failed_build_skips_tests(self):
        self.assertEqual(self.verify(fail='build'), 101)
        self.assertEqual(len(self.calls), 5)

    def test_failed_tests_fail_verification(self):
        self.assertEqual(self.verify(fail='test'), 101)
        self.assertEqual(len(self.calls), 10)
        self.assertIn('exit=101', self.summary)

    def assert_child_stopped(self):
        pid = (self.root / 'pid').read_text().strip()
        deadline = time.monotonic() + 2.0
        while True:
            try:
                state = Path(f'/proc/{pid}/stat').read_text().split()[2]
            except FileNotFoundError:
                return  # Already reaped.
            if state == 'Z':
                return
            if time.monotonic() >= deadline:
                self.assertEqual(state, 'Z')
            time.sleep(0.01)

    def test_each_timeout_stops_cargo_and_child(self):
        for phase in ('build', 'test'):
            with self.subTest(phase=phase), patch.object(gate, phase.upper() + '_SECONDS', 0.3):
                (self.root / 'calls').unlink(missing_ok=True)
                self.assertEqual(self.verify(hang=phase), 124)
                self.assertEqual(len(self.calls), 5 if phase == 'build' else 10)
                self.assertIn('exit=124 timeout', self.summary)
                self.assert_child_stopped()

    def test_supervisor_cancellation_cleans_up_detached_cargo_group(self):
        for phase in ('build', 'test'):
            with self.subTest(phase=phase):
                (self.root / 'calls').unlink(missing_ok=True)
                ready = self.root / 'pid'
                ready.unlink(missing_ok=True)
                env = dict(PATH=f'{self.root}:/usr/bin', CARGO_TARGET_DIR=str(self.root), FAIL='', HANG=phase)
                with subprocess.Popen([sys.executable, gate.__file__], env=env, start_new_session=True,
                                      stdout=subprocess.DEVNULL) as proc:
                    try:
                        deadline = time.monotonic() + 5
                        while not (ready.exists() and ready.stat().st_size):
                            self.assertIsNone(proc.poll())
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.01)
                        home = Path((self.root / 'calls').read_text().splitlines()[1])
                        self.assertTrue(home.is_dir())
                        os.killpg(proc.pid, signal.SIGTERM)
                        self.assertEqual(proc.wait(timeout=5), 128 + signal.SIGTERM)
                    finally:
                        if proc.poll() is None:
                            proc.terminate()
                self.assertFalse(home.exists())
                self.assert_child_stopped()

    def test_requires_explicit_disk_target(self):
        for target in ('', 'relative', '/dev/shm/no-build'):
            with patch.dict(os.environ, CARGO_TARGET_DIR=target), self.assertRaises(SystemExit):
                gate.main()

    def test_pi_template_keeps_the_configured_provider(self):
        config = json.loads((SCRIPTS / 'pi_parallel_rust_paseo.json').read_text())
        # The shared engine's legacy lock replaces the configured provider with xc.
        self.assertIs(config['lock_model'], False)
        self.assertEqual((config['backend'], config['client'], config['provider'], config['model'], config['thinking']),
                         ('pi', 'pi', 'a-xc', 'gpt-6.3-astra', 'max'))
        for task in config['subprojects']:
            with self.subTest(task=task['id']):
                self.assertEqual(task.get('thinking') or config['thinking'], 'max')

    def test_supervisor_gives_each_task_its_own_cache_and_cleanup_margin(self):
        config = json.loads((SCRIPTS / 'pi_parallel_rust_paseo.json').read_text())
        tasks = {t['id']: t for t in config['subprojects']}
        self.assertEqual(config['verify_timeout_sec'], 600)
        self.assertEqual((gate.BUILD_SECONDS, gate.TEST_SECONDS), (2400, 600))
        for name in ('rp-3l-workspace-script-tunnels', 'merge-integration-main'):
            task = tasks[name]
            self.assertEqual(task['verify_timeout_sec'], gate.BUILD_SECONDS + gate.TEST_SECONDS + 120)
            root = config['workspace']
            self.assertEqual(task['verify_cmd'],
                             f'CARGO_TARGET_DIR={root}/target/wt-{name} exec python3 {root}/scripts/verify_workspace.py')


if __name__ == '__main__':
    unittest.main()
