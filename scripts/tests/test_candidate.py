"""Release checks must apply to the downloaded assets, not just a green job."""
import importlib.util
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('candidate', ROOT / '.github/scripts/candidate.py')
candidate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(candidate)


class CandidateTests(unittest.TestCase):
    def setUp(self):
        self.identity = dict(sha='a' * 40, target='aarch64-unknown-linux-gnu',
                             archive_sha256='b' * 64, run_id='12', run_attempt='3')
        self.report = dict(self.identity, suite='full', ok=True, total=2, passed=2,
                           failed=0, skipped=0)

    def test_exact_report_only(self):
        self.assertEqual(set(candidate.SUITES), {'full', 'smoke', 'load'})
        result = candidate.check_result(dict(self.report, raw='omit', run_attempt=3),
                                        'full', self.identity)
        self.assertEqual(result, self.report)
        for field in self.report:
            with self.subTest(field=field), self.assertRaises(ValueError):
                candidate.check_result({k: v for k, v in self.report.items() if k != field},
                                       'full', self.identity)

    def test_mismatch_is_not_success(self):
        for change in [dict(sha='b' * 40), dict(target='x86_64-unknown-linux-gnu'),
                       dict(run_id='2'), dict(run_attempt=2), dict(archive_sha256='a' * 64),
                       dict(suite='smoke'), dict(ok=1), dict(ok=False), dict(failed=False),
                       dict(total=0, passed=0), dict(passed=1), dict(skipped=1), dict(failed=1)]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                candidate.check_result(self.report | change, 'full', self.identity)


if __name__ == '__main__':
    unittest.main()
