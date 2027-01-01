"""Exercise the same public CLI contracts that contribute to the freeze."""
from pathlib import Path
import os
import unittest

from scripts.product_cases.extensions import ledger, regression
from extensions import PROBES, digest, identity, sha
from extension_actions import cases


class Projection(unittest.TestCase):
    def test_only_validated_doctor_template_is_stable(self):
        def row(output, label='json-ok', passed=True):
            probe = next(p for p in PROBES if p[:2] == ('doctor', 'offline'))
            item = dict(identity(probe), stdout_sha256=sha(output), stderr_sha256=sha(b''),
                        exit_code=0, assertion_ok=passed, observation=label, control_sha256=None)
            return dict(item, evidence_sha256=digest(item))
        one, two = row(b'first'), row(b'second')
        self.assertEqual(regression.project(one), regression.project(two))
        self.assertNotEqual(regression.project(one), regression.project(row(b'first','json-low')))
        self.assertNotEqual(regression.project(row(b'first','other',False)),
                            regression.project(row(b'second','other',False)))
        with self.assertRaises(ValueError):
            regression.project(dict(one, stdout_sha256=two['stdout_sha256']))

    def test_stop_exact_bytes_and_current_pid(self):
        raw = regression.refusal(123)
        self.assertIn(b'"details": "phase=cancel_agent', raw)
        self.assertIn(b'cli-123-', raw)
        self.assertEqual(regression.stop_digest(raw,123),regression.stop_digest(regression.refusal(456),456))
        for bad in (raw.replace(b'cli-123-', b'cli-456-'), raw.replace(b'cancel_agent', b'connect'),
                    raw.replace(b'[]',b'[1]'), raw.replace(b'details', b'more'), raw + b' '):
            self.assertEqual(regression.stop_digest(bad,123), sha(bad))
            self.assertNotEqual(regression.stop_digest(raw,123), sha(bad))

    def test_real_stop_repetition(self):
        binary = os.environ.get('RP13L_TEST_CLI')
        if not binary:
            self.skipTest('requires staged CLI')
        case, = [c for c in cases() if c[0]['case_id'] == regression.STOP]
        pairs = [regression.stop(Path(binary).resolve(), *case) for _ in range(2)]
        (one, a), (two, b) = pairs
        self.assertNotEqual(one['stderr_sha256'], two['stderr_sha256'])
        self.assertEqual(a, b)
        self.assertFalse(one['assertion_ok'])
        self.assertEqual(ledger.execution([regression.project(one,a)]),
                         ledger.execution([regression.project(two,b)]))
