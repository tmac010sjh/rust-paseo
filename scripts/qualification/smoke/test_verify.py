#!/usr/bin/env python3
"""Real ELF/archives, CLI adapter, SDK startup failures and Linux resource tests."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest

import bundle
from supervise import children, descriptors, file_deadline, invoke, SmokeError
import verify


class SmokeRegression(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix='rp13d-tests-')
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.sha = '1234abcd' * 5
        self.triple = bundle.native()
        self.other = next(t for t in bundle.TRIPLES if t != self.triple)
        self.archive = self.root / 'candidate.tar.gz'
        bundle.package(Path('/bin/false'), self.archive, self.sha, self.triple)
        self.digest = bundle.sha256(self.archive)
        self.out = self.root / 'reports/evidence.json'

    def attempt(self, *, archive=None, sha=None, target=None, digest=None, actions=None, modules=None):
        args = [sys.executable, '-B', str(verify.HERE / 'run.py'), '--archive', str(archive or self.archive),
                '--sha', sha or self.sha, '--target', target or self.triple, '--out', str(self.out)]
        if digest:
            args += ['--archive-sha256', digest]
        env = {'HOME': str(self.root), 'PATH': os.environ['PATH'], 'TMPDIR': str(self.root)}
        if modules:
            env['PASEO_QUALIFICATION_NODE_MODULES'] = str(modules)
        env.update(actions or {})
        run = subprocess.run(args, cwd=self.root, env=env, capture_output=True, timeout=30)
        self.assertEqual(run.returncode, 1)
        self.assertEqual(run.stderr, b'')
        report = json.loads(run.stdout)
        self.assertEqual(report, json.loads(self.out.read_bytes()))
        self.assertEqual(self.out.stat().st_mode & 0o777, 0o600)
        self.assertNotIn(str(self.root).encode(), run.stdout)
        self.assertFalse(report['ok'])
        self.assertEqual(report['failed'], 1)
        self.assertEqual(report['total'], report['passed'] + report['failed'] + report['skipped'])
        self.assertEqual(len(report['checks']), report['total'])
        self.assertEqual([case['status'] for case in report['checks']],
                         ['passed'] * report['passed'] + ['failed'] + ['skipped'] * report['skipped'])
        self.assertFalse(list(self.root.glob('rp13d-*')))
        return report

    def test_audited_private_snapshot_preserves_pinned_binary(self):
        copy = self.root / 'copy'
        dest = self.root / 'install'
        digest = bundle.snapshot(self.archive, copy, self.digest)
        self.archive.unlink()
        checksum = bundle.install(copy, digest, self.sha, self.triple, dest)
        self.assertEqual(checksum, bundle.sha256(Path('/bin/false')))
        self.assertEqual(checksum, bundle.sha256(dest / bundle.BINARY))
        self.assertEqual(set(p.name for p in dest.iterdir()), bundle.pipeline.RELEASE_MEMBERS)
        self.assertEqual((dest / bundle.BINARY).stat().st_mode & 0o777, 0o755)
        with self.assertRaisesRegex(SmokeError, 'archive_audit_failed'):
            bundle.install(copy, '1' * 64, self.sha, self.triple, self.root / 'other')

    def test_rejects_bad_mode_or_mismatched_common_resource(self):
        for case, error in [('mode', 'unsafe_member_mode'), ('notice', 'resource_mismatch')]:
            archive = self.root / (case + '.tar.gz')
            with tarfile.open(self.archive) as src, tarfile.open(archive, 'w:gz') as out:
                for member in src:
                    data = src.extractfile(member)
                    if member.name == 'NOTICE':
                        if case == 'mode':
                            member.mode = 0o600
                        else:
                            data = src.extractfile('LICENSE')
                            member.size = src.getmember('LICENSE').size
                    out.addfile(member, data)
            with self.assertRaisesRegex(SmokeError, error):
                bundle.install(archive, bundle.sha256(archive), self.sha, self.triple, self.root / case)

    def test_file_deadline_is_disarmed_after_a_timeout(self):
        with self.assertRaisesRegex(SmokeError, 'archive_deadline'), file_deadline(0.02):
            time.sleep(1)
        time.sleep(0.04)

    def test_all_packaging_negatives(self):
        for case in verify.NEGATIVES:
            if case in ('missing_archive', 'bad_digest', 'early_exit', 'startup_timeout'):
                continue
            with self.subTest(case=case):
                altered = self.root / case
                verify.mutate(self.archive, altered, case, self.triple)
                with self.assertRaisesRegex(SmokeError, 'archive_audit_failed'):
                    bundle.install(altered, bundle.sha256(altered), self.sha, self.triple, self.root / 'install')
                self.assertFalse((self.root / 'install').exists())

    def test_source_commit_not_archive_digest(self):
        for sha, error in [('a' * 40, 'archive_audit_failed'), (self.digest, 'invalid_identity')]:
            self.assertEqual(self.attempt(sha=sha)['error'], error)
        report = self.attempt(digest='1' * 64)
        self.assertEqual(report['error'], 'archive_sha256_mismatch')
        self.assertEqual(report['archive_sha256'], self.digest)
        self.assertEqual(report['sha'], self.sha)
        self.assertEqual(report['target'], self.triple)

    def test_native_runner_required_and_no_path_fallback(self):
        self.assertEqual(self.attempt(target=self.other)['error'], 'native_runner_required')
        self.assertEqual(self.attempt(target='arm64')['error'], 'invalid_identity')
        self.assertEqual(self.attempt(archive=self.root / 'no-file')['error'], 'archive_unavailable')
        link = self.root / 'link'
        link.symlink_to(self.archive)
        self.assertEqual(self.attempt(archive=link)['error'], 'archive_not_regular')

    def test_local_and_actions_reports_cannot_be_mixed(self):
        bad = '0' * 64
        a = self.attempt(digest=bad)
        b = self.attempt(digest=bad)
        self.assertTrue(a['run_id'].startswith('local-'))
        self.assertNotEqual(a['run_id'], b['run_id'])
        ids = dict(GITHUB_ACTIONS='true', GITHUB_RUN_ID='1789')
        self.assertEqual(self.attempt(actions=ids)['error'], 'invalid_actions_identity')
        ids['GITHUB_RUN_ATTEMPT'] = '3'
        report = self.attempt(actions=ids, digest=bad)
        self.assertEqual((report['run_id'], report['run_attempt']), ('1789', '3'))

    def test_rejects_damaged_gzip_before_execution(self):
        original = self.archive.read_bytes()
        for case, data in [('truncated', original[:-4]), ('trailing', original + b'unexpected')]:
            with self.subTest(case=case):
                self.archive.write_bytes(data)
                report = self.attempt(digest=bundle.sha256(self.archive))
                self.assertEqual(report['error'], 'archive_audit_failed')
                self.assertEqual(report['checks'][report['passed']]['name'], 'install_audit')
                self.assertTrue(report['sandbox_removed'])

    def test_missing_sdk_does_not_trigger_fallback_or_execution(self):
        report = self.attempt(modules=self.root / 'empty', digest=self.digest)
        self.assertEqual(report['error'], 'official_sdk_missing')
        self.assertEqual(report['checks'][report['passed']]['name'], 'sdk_dependency')
        self.assertTrue(report['sandbox_removed'])

    def test_report_cannot_overwrite_an_archive(self):
        report = verify.run_archive(self.archive, self.sha, self.triple, self.archive, '0' * 64)
        self.assertFalse(report['ok'])
        self.assertEqual(report['error'], 'report_write_failed')
        self.assertEqual(bundle.sha256(self.archive), self.digest)
        self.assertEqual(report['total'], report['passed'] + 1 + report['skipped'])

    def test_real_cannot_start_fails_after_valid_checks(self):
        modules = verify.official_client(self.root, True)
        report = self.attempt(modules=modules, digest=self.digest)
        self.assertEqual(report['error'], 'startup_exited')
        self.assertTrue(report['sandbox_removed'])
        self.assertEqual(report['checks'][report['passed']]['name'], 'first_ready_status')

    def test_supervisor_reaps_a_detached_real_descendant(self):
        before = descriptors()
        code = ('import subprocess; subprocess.Popen(["/bin/sleep", "30"], '
                'start_new_session=True,stdout=subprocess.DEVNULL)')
        with self.assertRaisesRegex(SmokeError, 'orphaned_descendant'):
            invoke([sys.executable, '-I', '-c', code], cwd=self.root, env={}, timeout=4)
        self.assertFalse(children())
        self.assertEqual(descriptors(), before)

    def test_only_the_build_can_drain_cleanly_exited_helpers(self):
        def spawn(binary, build):
            # Retain Popen until _exit: its destructor could otherwise reap a
            # fast /bin/true first, leaving no descendant for the verifier.
            code = (f'import os, subprocess; child = subprocess.Popen([{binary!r}], '
                    'start_new_session=True,stdout=subprocess.DEVNULL); os._exit(0)')
            return invoke([sys.executable, '-I', '-c', code], cwd=self.root, env={},
                          timeout=4, build=build)

        self.assertEqual(spawn('/bin/true', True).returncode, 0)
        with self.assertRaisesRegex(SmokeError, 'orphaned_descendant'):
            spawn('/bin/true', False)
        with self.assertRaisesRegex(SmokeError, 'orphaned_descendant'):
            spawn('/bin/false', True)
        self.assertFalse(children())

    def test_timeout_does_not_leave_descriptors_or_children(self):
        before = descriptors()
        with self.assertRaisesRegex(SmokeError, 'process_deadline'):
            invoke(['/bin/sleep', '30'], cwd=self.root, env={}, timeout=0.12)
        self.assertFalse(children())
        self.assertEqual(descriptors(), before)


if __name__ == '__main__':
    unittest.main()
