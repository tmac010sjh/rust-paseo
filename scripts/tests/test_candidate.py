"""Release checks must apply to the downloaded assets, not just a green job."""
import importlib.util
from pathlib import Path
import tempfile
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

    def test_invalid_evidence_files_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'report.json'
            for text in ('{"ok":false,"ok":true}', '{"child":{"x":1,"x":2}}',
                         '{"duration":NaN}', '{"duration":1e999}', '[]'):
                path.write_text(text)
                with self.assertRaises(ValueError):
                    candidate.read_evidence(path)
            path.write_text('{"ok":true}')
            link = path.with_suffix('.link')
            link.symlink_to(path)
            with self.assertRaises(ValueError):
                candidate.read_evidence(link)

    def test_summary_rejects_malformed_identity_and_incomplete_counts(self):
        for change in (dict(complete=False), dict(run_id=12), dict(run_attempt=True),
                       dict(passed=-1), dict(total=2**31, passed=2**31), dict(failed=True)):
            with self.assertRaises(ValueError):
                candidate.check_result(self.report | change, 'full', self.identity)
        with self.assertRaises(ValueError):
            candidate.check_result([], 'full', self.identity)

    def test_failure_summary_only_prints_known_names_and_counts(self):
        private = 'private_payload'
        for suite, fields, expected in (
                ('smoke', dict(checks=[dict(name='sdk_dependency', status='failed'),
                                      dict(name=private, status='failed')]), 'sdk_dependency'),
                ('load', dict(qualification_checks={'duration': False, private: False}), 'duration'),
                ('full', dict(first_failure=dict(shard='product:' + private, reason='open_obligations',
                                                case_id=private)), 'product,open_obligations'),
                ('full', dict(first_failure=dict(shard=private, reason=private)), 'unknown'),
                ('load', dict(qualification_checks=[private]), 'unknown')):
            raw = dict(self.report, **fields, suite=suite, ok=False, failed=1, passed=1, error=private)
            counts = candidate.validate_summary(raw, suite, self.identity)
            self.assertEqual(candidate.failure_summary(raw, suite, counts),
                             'total=2 passed=1 failed=1 skipped=0 checks=' + expected)
            with self.assertRaises(ValueError):
                candidate.check_result(raw, suite, self.identity)
    def test_require_complete_native_runner_evidence(self):
        full = dict(self.report, scope='ci', errors=[], first_failure=None, complete=True, executed=2)
        n = len(candidate.LOAD_CHECKS)
        load = dict(self.report, suite='load', origin='github', complete=True, total=n, passed=n,
                    benchmark_exit_code=0, qualification_checks=dict.fromkeys(candidate.LOAD_CHECKS, True))
        n = len(candidate.SMOKE_STEPS)
        smoke = dict(self.report, suite='smoke', total=n, passed=n, source='archive', sandbox_removed=True,
                     checks=[dict(name=step, status='passed') for step in candidate.SMOKE_STEPS])
        for raw, changes in (
                (smoke, [dict(source='local-candidate'), dict(sandbox_removed=False), dict(checks=[])]),
                (load, [dict(origin='local'), dict(complete=False), dict(benchmark_exit_code=False),
                        dict(qualification_checks=load['qualification_checks'] | {'duration': False})]),
                (full, [dict(scope='diagnostic'), dict(complete=False), dict(executed=1), dict(errors=[{}])])):
            suite = raw['suite']
            result = candidate.check_runner(raw, suite, self.identity, 0)
            self.assertEqual(set(result), set(self.report))
            with self.assertRaises(ValueError):
                candidate.check_runner(raw, suite, self.identity, 1)
            for change in changes:
                with self.assertRaises(ValueError):
                    candidate.check_runner(raw | change, suite, self.identity, 0)


if __name__ == '__main__':
    unittest.main()
