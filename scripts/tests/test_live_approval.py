"""Run with python3 -B -m unittest scripts.tests.test_live_approval. No live child."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from scripts.live_approval import PREFIX, authorize, charge, validate, with_effort


class BudgetTest(unittest.TestCase):
    def test_concurrent_budget(self):
        with TemporaryDirectory() as tmp:
            counter = Path(tmp, 'count')

            def attempt(_):
                try:
                    charge(counter)
                    return True
                except ValueError:
                    return False

            with ThreadPoolExecutor(max_workers=6) as pool:
                self.assertEqual(sum(pool.map(attempt, range(12))), 3)
            self.assertEqual(counter.read_bytes(), b'111')
            counter.write_bytes(b'invalid')
            self.assertRaises(ValueError, charge, counter)

    def test_explicit_one_shot(self):
        with TemporaryDirectory() as tmp:
            permit, counter = Path(tmp, 'permit'), Path(tmp, 'calls')
            permit.write_text('hello')
            line = b'{"event":"user","message":{"content":"hello"}}\n'
            self.assertRaises(ValueError, authorize, line.replace(b'hello', b'other'), permit, counter)
            self.assertFalse(counter.exists())
            authorize(line, permit, counter)
            self.assertRaises(FileNotFoundError, authorize, line, permit, counter)
            self.assertEqual(counter.read_bytes(), b'1')

    def test_picker_missing_effort(self):
        for tail in ([], ['--conversation', 'fixture-1']):
            self.assertEqual(with_effort(PREFIX[:-2] + tail), PREFIX + tail)
            self.assertEqual(with_effort(PREFIX + tail), PREFIX + tail)
        for args in (PREFIX[:-1] + ['high'], PREFIX[:-3] + ['other'], PREFIX + ['--effort', 'low']):
            self.assertRaises(ValueError, with_effort, args)

    def test_early_cli_exit_does_not_wait_for_another_user_frame(self):
        with TemporaryDirectory() as tmp:
            home = Path(tmp, 'paseo', 'provider-home')
            home.mkdir(parents=True)
            (home / 'rp-4d').touch()
            (home / 'permit').write_text('hello')
            fake = home / 'fake'
            fake.write_text('#!/bin/sh\nread -r frame\nexit 2\n')
            fake.chmod(0o700)
            code = '''
from scripts import live_approval as gate
home = gate.Path.home()
gate.BINARY = str(home / 'fake')
gate.COUNTER = home / 'calls'
raise SystemExit(gate.main(gate.PREFIX))
'''
            with subprocess.Popen([sys.executable, '-B', '-c', code], env={'HOME': str(home)},
                                  stdin=subprocess.PIPE) as wrapper:
                wrapper.stdin.write(b'{"event":"user","message":{"content":"hello"}}\n')
                wrapper.stdin.flush()
                self.assertEqual(wrapper.wait(timeout=3), 2)
            self.assertEqual((home / 'calls').read_bytes(), b'1')

    def test_exact_model_and_effort(self):
        self.assertRaises(ValueError, validate, ['--print', *PREFIX[1:]])
        validate(PREFIX)
        validate(PREFIX + ['--conversation', 'abc-123'])
        for args in ([], PREFIX[:-2], PREFIX[:-1] + ['high'], PREFIX + ['--model', 'other']):
            self.assertRaises(ValueError, validate, args)
