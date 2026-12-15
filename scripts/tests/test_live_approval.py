"""Run with python3 -B -m unittest scripts.tests.test_live_approval. No live child."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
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

    def test_exact_model_and_effort(self):
        validate(PREFIX)
        validate(PREFIX + ['--conversation', 'abc-123'])
        for args in ([], PREFIX[:-2], PREFIX[:-1] + ['high'], PREFIX + ['--model', 'other']):
            self.assertRaises(ValueError, validate, args)
