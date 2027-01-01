"""Local build provenance and the public archive contract, without a load run."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run
import verify
from checks import TARGETS, run_identity, validate_report
from verify import (BINARY, ROOT, THRESHOLDS, TIMEOUT_PHASES, build_environment, built_candidate, dep_info_matches,
                    extract_archive, measured_binaries, metrics, native_target, package_native, queued_cargo,
                    real_controls, sha256, stream_metrics)


class CandidatePairTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.root = self.directory / 'private'
        self.root.mkdir()
        self.commit = verify.git('rev-parse', 'HEAD')
        self.target, _ = native_target()
        self.peer, = set(TARGETS) - {self.target}
        self.make_pair()

    def make_pair(self):
        self.packages = {}
        self.records = {}
        self.binaries = {}
        for triple, arch in TARGETS.items():
            # Like the release pipeline tests, tag a copy for offline ELF inspection only.
            data = bytearray(Path('/bin/true').read_bytes())
            data[18:20] = (183 if arch == 'aarch64' else 62).to_bytes(2, 'little')
            source = self.directory / arch
            source.write_bytes(data)
            self.binaries[triple] = sha256(source)
            archive = self.directory / f'rust-paseo-linux-{arch}.tar.gz'
            package_native(source, ROOT, self.commit, triple, archive)
            self.packages[triple] = archive
            record = self.directory / f'preflight-{arch}.json'
            record.write_text(json.dumps(dict(sha=self.commit, target=triple, archive_sha256=sha256(archive),
                                              run_id='42', run_attempt='1' if triple == self.target else 1)))
            self.records[triple] = record

    def check_pair(self, exclude=None):
        return verify.candidate_pair(self.directory, self.root, self.commit, self.target, exclude)

    def isolated_source_commit(self):
        # A real Git source tree distinct from the old failed build inputs.
        # Keep GIT_DIR out of the candidate directory and never build this tree.
        repo = self.root / 'source'
        repo.mkdir()
        subprocess.run(['git', 'init', '-q', repo], check=True)
        env = dict(os.environ, GIT_DIR=str(repo / '.git'), GIT_WORK_TREE=str(repo))
        (repo / 'Cargo.toml').write_text('[workspace]\n')
        subprocess.run(['git', 'add', 'Cargo.toml'], env=env, cwd=repo, check=True)
        subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                        'commit', '-qm', 'Isolated source identity'], env=env, cwd=repo, check=True)
        for archive in self.packages.values():
            archive.unlink()
        self.commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], env=env, text=True).strip()
        self.make_pair()
        (repo / 'Cargo.toml').write_text('[workspace]\nresolver = "2"\n')
        subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                        'commit', '-qam', 'Move the checkout past the candidate'], env=env, cwd=repo, check=True)
        return env

    def verify_cli(self, *args, env=None):
        result = subprocess.run([sys.executable, '-B', HERE / 'verify.py', '--candidate-dir', self.directory, *args],
                                env=env, capture_output=True, timeout=15)
        return result.returncode, json.loads(result.stdout)

    def test_inspect_cli_checks_both_packages_without_launching_native_version(self):
        env = self.isolated_source_commit()
        code, report = self.verify_cli('--inspect-candidate', env=env)
        self.assertEqual((code, report['error']), (1, 'invalid_candidate_identity'))
        code, report = self.verify_cli('--inspect-candidate', '--candidate-sha', '0' * 40, env=env)
        self.assertEqual((code, report['error']), (1, 'candidate_source_missing'))
        inspect = ('--inspect-candidate', '--candidate-sha', self.commit)
        code, report = self.verify_cli(*inspect, env=env)
        self.assertEqual((code, report['result'], report['sha']), (0, 'inspected', self.commit))
        self.assertEqual(report['candidate'], {
            'run_id': '42', 'run_attempt': 1,
            'packages': {t: dict(archive_sha256=sha256(self.packages[t]), binary_sha256=self.binaries[t])
                         for t in TARGETS},
        })
        for key in ('version', 'qualification', 'report_sha256', 'benchmark'):
            self.assertNotIn(key, report)
        for triple in TARGETS:
            with self.subTest(triple=triple):
                code, report = self.verify_cli(*inspect, '--exclude-binary-sha256', self.binaries[triple],
                                               env=env)
                self.assertEqual((code, report['error']), (1, 'previously_measured_binary'))
                self.assertNotIn('version', report)
        self.packages[self.peer].unlink()
        code, report = self.verify_cli(*inspect, env=env)
        self.assertEqual((code, report['error']), (1, 'invalid_candidate_archive'))

    def test_existing_evidence_dir_is_rejected_before_version(self):
        env = self.isolated_source_commit()
        subprocess.run(['git', 'checkout', '--detach', '-q', self.commit],
                       env=env, cwd=env['GIT_WORK_TREE'], check=True)
        saved = self.root / 'report.json'
        saved.write_text('existing evidence')
        code, report = self.verify_cli('--evidence-dir', self.root, env=env)
        self.assertEqual((code, report['failed_stage'], report['error']),
                         (1, 'evidence_directory', 'invalid_evidence_directory'))
        self.assertNotIn('version', report)
        self.assertEqual(saved.read_text(), 'existing evidence')

    def test_inspection_cannot_request_formal_evidence(self):
        retained = self.root / 'retained'
        for args in (['--inspect-candidate'],
                     ['--inspect-candidate', '--candidate-dir', self.directory, '--evidence-dir', retained],
                     ['--candidate-dir', self.directory, '--candidate-sha', self.commit],
                     ['--inspect-candidate', '--candidate-dir', self.directory, '--candidate-sha', 'HEAD']):
            result = subprocess.run([sys.executable, '-B', HERE / 'verify.py', *args],
                                    capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 2)
            self.assertFalse(result.stdout)
            self.assertIn(b'--inspect-candidate', result.stderr.splitlines()[-1])
            self.assertFalse(retained.exists())

    def test_both_actual_archives_checked_only_native_copy_selected(self):
        native, batch = self.check_pair()
        self.assertEqual((batch['run_id'], batch['run_attempt']), ('42', 1))
        self.assertEqual(batch['packages'], {
            t: dict(archive_sha256=sha256(self.packages[t]), binary_sha256=self.binaries[t]) for t in TARGETS})
        self.assertEqual(list(self.root.iterdir()), [native])
        self.assertFalse(native.samefile(self.packages[self.target]))
        self.assertEqual(sha256(native), sha256(self.packages[self.target]))
        for triple in TARGETS:
            with self.subTest(triple=triple), self.assertRaises(run.PreviouslyMeasuredBinary):
                self.check_pair(self.binaries[triple])

    def test_mixed_or_invalid_preflight_identity_fails_before_copy(self):
        peer = self.records[self.peer]
        original = run.load_json(peer)
        for change in (dict(run_id='43'), dict(run_attempt=2), dict(run_attempt=True), dict(run_attempt='01'),
                       dict(run_id='local-42'), dict(run_id='1' * 21), dict(run_attempt=str(2**64)),
                       dict(target=self.target), dict(sha='0' * 40), dict(archive_sha256=None),
                       dict(archive_sha256=sha256(self.packages[self.target]))):
            with self.subTest(change=change), self.assertRaisesRegex(
                    ValueError, 'invalid_candidate_identity|candidate_pair_mismatch'):
                peer.write_text(json.dumps({**original, **change}))
                self.check_pair()
        peer.unlink()
        with self.assertRaisesRegex(ValueError, 'invalid_candidate_identity'):
            self.check_pair()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_withdrawn_batch_and_either_relabelled_archive_are_vetoes(self):
        batch, = run.load_json(HERE / 'evidence/withdrawn-3bee3aac.json')['runs']
        for triple in TARGETS:
            path = self.records[triple]
            row = run.load_json(path)
            path.write_text(json.dumps(dict(row, archive_sha256=batch['packages'][triple]['archive_sha256'])))
            with self.subTest(triple=triple), self.assertRaisesRegex(ValueError, 'withdrawn_candidate'):
                self.check_pair()
            path.write_text(json.dumps(row))
        for path in self.records.values():
            path.write_text(json.dumps(dict(run.load_json(path), run_id=batch['run_id'])))
        with self.assertRaisesRegex(ValueError, 'withdrawn_candidate'):
            self.check_pair()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_bad_peer_package_cannot_reach_native_controls(self):
        peer = self.packages[self.peer]
        original = peer.read_bytes()
        peer.unlink()
        with self.assertRaisesRegex(ValueError, 'invalid_candidate_archive'):
            self.check_pair()
        peer.write_bytes(original)
        path = self.records[self.peer]
        row = run.load_json(path)
        path.write_text(json.dumps(dict(row, archive_sha256='0' * 64)))
        with self.assertRaisesRegex(ValueError, 'invalid_candidate_archive'):
            self.check_pair()
        # Even a matching digest cannot disguise the wrong ELF machine.
        peer.unlink()
        package_native(Path('/bin/true'), ROOT, self.commit, self.peer, peer)
        path.write_text(json.dumps(dict(row, archive_sha256=sha256(peer))))
        result = subprocess.run([sys.executable, '-B', HERE / 'verify.py', '--candidate-dir', self.directory],
                                capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 1)
        report = json.loads(result.stdout)
        self.assertEqual((report['failed_stage'], report['error']), ('candidate_pair', 'invalid_candidate_archive'))
        self.assertNotIn('version', report)
        self.assertNotIn('qualification', report)

    def test_public_runner_refuses_withdrawn_attempt_and_archive_independently(self):
        archive = self.packages[self.target]
        out = self.root / 'report.json'
        batch, attempt = run.WITHDRAWN_BATCH
        for current, excluded in ((attempt, run.WITHDRAWN_ARCHIVES), (attempt + 1, {sha256(archive)})):
            env = dict(GITHUB_RUN_ID=batch, GITHUB_RUN_ATTEMPT=str(current))
            with (self.subTest(attempt=current), patch.dict(os.environ, env, clear=True),
                  patch.object(run, 'WITHDRAWN_ARCHIVES', excluded),
                  patch.object(run, 'run_benchmark_cli', side_effect=AssertionError('withdrawn candidate'))):
                out.write_text('{"ok":true}')
                run.run_one(archive, self.commit, self.target, out)
                row = run.load_json(out)
                self.assertEqual((row['failed_stage'], row['error']), ('package', 'withdrawn_candidate'))
                self.assertEqual((row['run_id'], row['run_attempt']), (batch, current))
                self.assertEqual(row['archive_sha256'], sha256(archive))
                self.assertIs(row['ok'], False)
                self.assertNotIn('benchmark_exit_code', row)

    def test_ci_failure_on_either_arch_blocks_the_pair_and_direct_native_run(self):
        # New archives, commit and run identity cannot make a measured ELF fresh.
        for triple, digest in self.binaries.items():
            with self.subTest(triple=triple), patch.object(run, 'CI_FAILED_BINARIES', {digest: ('a' * 40, triple)}):
                with self.assertRaises(run.PreviouslyMeasuredBinary):
                    self.check_pair()
                if triple == self.target:
                    with patch.object(run, 'run_benchmark_cli', side_effect=AssertionError('repeated CI load')):
                        out = self.root / 'report.json'
                        row = run.run_one(self.packages[triple], self.commit, triple, out)
                    self.assertEqual((row['failed_stage'], row['error']), ('package', 'previously_measured_binary'))
                    self.assertIs(run.load_json(out)['ok'], False)

    def test_withdrawn_predecessors_veto_by_run_or_archive_without_claiming_elf_bytes(self):
        history = run.load_json(HERE / 'evidence/withdrawn-2898b52f.json')
        self.assertEqual({r['run_id'] for r in history['runs']}, {'52945150569', '52958296091', '52963799488'})
        for row in history['runs']:
            with self.assertRaisesRegex(ValueError, 'withdrawn_candidate'):
                verify.reject_withdrawn(row['run_id'], row['run_attempt'], set())
            for package in row['packages'].values():
                self.assertIsNone(package['binary_sha256'])
                with self.assertRaisesRegex(ValueError, 'withdrawn_candidate'):
                    verify.reject_withdrawn('42', 1, {package['archive_sha256']})

    def test_report_identity_keeps_integer_attempt_and_runner_limits(self):
        row = dict(origin='github', run_id='42', run_attempt=1)
        self.assertTrue(run_identity(row))
        for change in (dict(run_id='1' * 21), dict(run_attempt='1'), dict(run_attempt=True), dict(run_attempt=2**64)):
            self.assertFalse(run_identity({**row, **change}))


class NativePackageTests(unittest.TestCase):
    def test_verification_retains_original_failed_cli_receipt_and_audit(self):
        # Exercise persistence with the real runner's package rejection. The
        # build and offline fixtures are outside the scope of this unit test.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad = root / 'bad.tar.gz'
            bad.write_bytes(b'invalid archive')
            retained = root / 'retained'
            binary_sha = 'a' * 64
            stdout = io.StringIO()
            with (patch.object(verify, 'build_package', return_value=(bad, binary_sha)),
                  patch.object(verify, 'real_controls', return_value={'version': 'fixture'}),
                  redirect_stdout(stdout)):
                code = verify.main(['--evidence-dir', str(retained)])
            summary = json.loads(stdout.getvalue())
            report = run.load_json(retained / 'report.json')
            audit = run.load_json(retained / 'audit.json')
            self.assertEqual((code, summary['result'], report['error']), (1, 'failed', 'package_failed'))
            self.assertEqual((report['origin'], report['run_attempt']), ('local', 1))
            self.assertEqual(summary['report_sha256'], sha256(retained / 'report.json'))
            self.assertEqual(summary['audit_sha256'], sha256(retained / 'audit.json'))
            self.assertEqual(audit, validate_report(report, expected_sha=summary['sha'], expected_target=summary['target'],
                                                  expected_archive=sha256(bad), expected_binary=binary_sha))
            self.assertEqual({p.name for p in retained.iterdir()}, {'report.json', 'audit.json'})

    def test_unchanged_native_sources_veto_metadata_only_commits(self):
        target, _ = native_target()
        peer, = set(TARGETS) - {target}
        with tempfile.TemporaryDirectory() as tmp, patch.object(verify, 'ROOT', Path(tmp)):
            verify.git('init', '-q')

            def snapshot(name):
                (Path(tmp) / name).write_text(name)
                verify.git('add', name)
                return verify.git('write-tree')

            original = snapshot('Cargo.toml')
            repackaged = snapshot('NOTICE')
            changed = snapshot('Cargo.lock')
            self.assertNotEqual(original, repackaged)
            history = [dict(target=target, sha=original)]
            with patch.object(verify, 'measured_failures', return_value=history):
                with self.assertRaisesRegex(ValueError, 'unchanged_failed_sources'):
                    verify.reject_unchanged_sources(repackaged, {target})
                with self.assertRaisesRegex(ValueError, 'unchanged_failed_sources'):
                    verify.reject_unchanged_sources(repackaged, TARGETS)
                verify.reject_unchanged_sources(repackaged, {peer})
                verify.reject_unchanged_sources(changed, {target})

    def test_reader_fault_control_rejects_unmeasured_binary_before_start(self):
        control = subprocess.run([sys.executable, '-B', HERE / 'reader_control.py', '--binary', '/bin/false'],
                                 capture_output=True, timeout=10)
        self.assertEqual(control.returncode, 1)
        self.assertEqual(json.loads(control.stdout), dict(kind='injected_reader_pause', admissible=False,
                         eligible=False, reproduced=False, control_errors=['ValueError'], no_orphans=True))

    def test_reproducible_four_members_and_native_extraction(self):
        # Exercise the actual release audit on a small system ELF. Never run it.
        source = Path('/bin/false').resolve()
        target, _ = native_target()
        sha = 'a' * 40
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive, other = root / 'first.tar.gz', root / 'second.tar.gz'
            for output in (archive, other):
                package_native(source, ROOT, sha, target, output)
            self.assertEqual(archive.read_bytes(), other.read_bytes())
            with tarfile.open(archive, 'r:gz') as bundle:
                self.assertEqual([(m.name, m.mode, m.mtime) for m in bundle], [
                    (BINARY, 0o755, 0), ('BUILD.txt', 0o644, 0),
                    ('LICENSE', 0o644, 0), ('NOTICE', 0o644, 0)])
                for name in ('LICENSE', 'NOTICE'):
                    self.assertEqual(bundle.extractfile(name).read(), (ROOT / name).read_bytes())
                self.assertEqual(bundle.extractfile('BUILD.txt').read(),
                                 f'Source commit: {sha}\nTarget: {target}\n'.encode())
            binary, digest, executable = extract_archive(archive, sha, target, root)
            self.assertEqual(digest, sha256(archive))
            self.assertEqual(executable, sha256(source))
            self.assertEqual(binary.read_bytes(), source.read_bytes())
            with self.assertRaises(FileExistsError):
                package_native(source, ROOT, sha, target, archive)
            link = root / 'link'
            link.symlink_to(source)
            with self.assertRaisesRegex(ValueError, 'invalid_package_input'):
                package_native(link, ROOT, sha, target, root / 'invalid.tar.gz')

    def test_same_executable_is_rejected_even_if_build_metadata_changes(self):
        source = Path('/bin/false').resolve()
        target, _ = native_target()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            digests = set()
            for sha in ('a' * 40, 'b' * 40):
                archive = root / (sha + '.tar.gz')
                package_native(source, ROOT, sha, target, archive)
                digests.add(sha256(archive))
                with self.assertRaisesRegex(ValueError, 'previously_measured_binary'):
                    real_controls(root, archive, sha, target, exclude_binary_sha256=sha256(source))
            self.assertEqual(len(digests), 2)
            self.assertEqual(len(list(root.iterdir())), 2)  # no fixtures or extracted executables

    def test_unmeasured_executable_still_requires_the_native_version(self):
        target, _ = native_target()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / 'wrong-version.tar.gz'
            package_native(Path('/bin/true').resolve(), ROOT, 'a' * 40, target, archive)
            with self.assertRaisesRegex(ValueError, 'native_release_version_failed'):
                real_controls(root, archive, 'a' * 40, target)
            self.assertEqual(list(root.iterdir()), [archive])

    def test_direct_run_rejects_pinned_bytes_before_benchmark_and_replaces_old_pass(self):
        source = Path('/bin/false').resolve()
        digest = sha256(source)
        target, _ = native_target()
        ci = {'GITHUB_ACTIONS': 'true', 'GITHUB_RUN_ID': '42', 'GITHUB_RUN_ATTEMPT': '3'}
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(run, 'REQUIRED_FAILED_BINARIES', run.REQUIRED_FAILED_BINARIES | {digest}),
              patch.object(run, 'run_benchmark_cli', side_effect=AssertionError('repeated load'))):
            root = Path(tmp)
            out = root / 'report.json'
            for sha, env in (('a' * 40, {}), ('b' * 40, ci)):
                with self.subTest(sha=sha), patch.dict(os.environ, env, clear=True):
                    archive = root / (sha + '.tar.gz')
                    package_native(source, ROOT, sha, target, archive)
                    out.write_text('{"ok":true}')
                    row = run.run_one(archive, sha, target, out)
                    self.assertEqual(row, run.load_json(out))
                    self.assertEqual((row['failed_stage'], row['error']), ('package', 'previously_measured_binary'))
                    self.assertNotIn('benchmark_exit_code', row)
                    self.assertIs(row['complete'], False)
                    self.assertIs(row['ok'], False)
                    self.assertEqual(row['total'], row['passed'] + row['failed'])
                    self.assertGreater(row['failed'], 0)
                    self.assertEqual(row['skipped'], 0)
                    if env:
                        self.assertEqual((row['origin'], row['run_id'], row['run_attempt']), ('github', '42', 3))
                    else:
                        self.assertEqual((row['origin'], row['run_attempt']), ('local', 1))
                        self.assertTrue(row['run_id'].startswith('local-'))
                    audit = validate_report(row, expected_sha=sha, expected_target=target,
                                            expected_archive=sha256(archive), expected_binary=digest)
                    self.assertIs(audit['ok'], False)
                    for key in ('qualification_check_map', 'reported_counts_match', 'matches:sha', 'matches:target',
                                'matches:archive_sha256', 'matches:package_binary_sha256'):
                        self.assertIs(audit['checks'][key], True)

    def test_local_failures_are_excluded_by_default(self):
        binaries = measured_binaries()
        local = {json.loads(path.read_text())['package_binary_sha256']
                 for path in (HERE / 'evidence').glob('local-*.json')}
        self.assertGreaterEqual(len(local), 9)
        self.assertEqual(binaries, local.union(run.CI_FAILED_BINARIES))

    def test_failed_ci_pair_pins_real_elf_bytes_separately_from_local_diagnostics(self):
        for source, run_id in [
                ('977e235c', '52970126889'), ('4261fd8c', '52989781571'), ('1843dc39', '52993515012'),
                ('d342045f', '53051352672'), ('d9b5fc60', '53069153125'),
                ('e45bd8f8', '53079539054'), ('39be3848', '53088378782'), ('d8ed2b2c', '53093432753'),
                ('3914376d', '53096973718'), ('c7a11272', '53099504157'),
                ('bae2c225', '53103193196'), ('5986f202', '53104741605')]:
            record = run.load_json(HERE / f'evidence/measured-ci-{source}.json')
            self.assertEqual((record['run_id'], record['run_attempt']), (run_id, 1))
            self.assertTrue(record['sha'].startswith(source))
            self.assertIs(record['admissible'], False)
            self.assertEqual(set(record['packages']), set(TARGETS))
            local = {row['package_binary_sha256'] for row in verify.measured_failures()}
            for target, package in record['packages'].items():
                digest = package['binary_sha256']
                self.assertNotIn(digest, local)
                self.assertNotIn(package['archive_sha256'], measured_binaries())
                self.assertIsNone(package['formal_load_report'])
                load = package['load']
                if source in ('c7a11272', 'bae2c225'):
                    self.assertNotIn('load_artifact', package)
                    self.assertEqual((load['total'], load['skipped'], load['exit_code']), (33, 0, 1))
                    self.assertEqual((load['persistent_succeeded'], load['cli_succeeded']), (15000, 6000))
                    self.assertEqual(load['stream_errors'], 0)
                    for op, elapsed in load['ws_success_p99_ms'].items():
                        self.assertAlmostEqual(load['ws_p99_before_dispatch_ms'][op] +
                                               load['ws_p99_after_dispatch_ms'][op], elapsed, places=2)
                    arm = target == 'aarch64-unknown-linux-gnu'
                    if source == 'c7a11272' and arm:
                        self.assertEqual((load['passed'], load['failed']), (32, 1))
                        self.assertEqual(load['reported_labels'], ['rss_stable'])
                        self.assertEqual(load['rss_medians_kib'], [47016, 47016, 47224])
                        self.assertLess(max(load['ws_success_p99_ms'].values()), 50)
                    else:
                        self.assertEqual((load['passed'], load['failed']), (29, 4))
                        self.assertEqual(load['reported_labels'], [
                            'acceptance_passed', 'benchmark_exit_zero', 'measured_thresholds',
                            'threshold:persistent_each_operation_p99_lt_50ms'])
                        slow = {key for key, ms in load['ws_success_p99_ms'].items() if ms >= 50}
                        self.assertEqual(slow, {'workspace_ls', 'logs'} if source == 'bae2c225' and not arm
                                         else {'workspace_ls'})
                        if source == 'bae2c225':
                            self.assertEqual(load['rss_medians_kib'], [47016, 47052, 47068] if arm
                                             else [53968, 54048, 54056])
                            self.assertEqual(load['ws_p99_after_dispatch_ms']['workspace_ls'],
                                             71.554 if arm else 122.755)
                            self.assertEqual(load['ws_success_p99_ms']['logs'], 43.481 if arm else 57.843)
                        else:
                            self.assertEqual(load['ws_p99_after_dispatch_ms']['workspace_ls'], 111.999)
                elif source in ('d9b5fc60', 'e45bd8f8', '39be3848', 'd8ed2b2c', '3914376d', '5986f202'):
                    self.assertEqual((load['total'], load['skipped']), (33, 0))
                    self.assertEqual(load['failed'], len(load['reported_labels']))
                    passed_target = ('x86_64-unknown-linux-gnu' if source in ('d9b5fc60', '39be3848')
                                     else 'aarch64-unknown-linux-gnu')
                    if source != 'd8ed2b2c' and target == passed_target:
                        self.assertEqual((load['exit_code'], load['passed'], load['failed']), (0, 33, 0))
                        self.assertRegex(load['report_sha256'], r'^[0-9a-f]{64}$')
                        self.assertRegex(package['load_artifact']['zip_sha256'], r'^[0-9a-f]{64}$')
                    else:
                        self.assertNotIn('load_artifact', package)
                        if source in ('d9b5fc60', '39be3848'):
                            expected = (1, 24, 9) if source == 'd9b5fc60' else (1, 23, 10)
                            self.assertEqual((load['exit_code'], load['passed'], load['failed']), expected)
                            if source == '39be3848':
                                self.assertIn('rss_stable', load['reported_labels'])
                                self.assertEqual(load['rss_medians_kib'], [47000, 47220, 47308])
                                self.assertGreaterEqual(load['ws_success_p99_ms']['logs'], 50)
                                self.assertEqual(load['cli_errors'], 1)
                            self.assertIn('kernel_usage_mismatch', load['cli_children'])
                            self.assertEqual((load['persistent_succeeded'], load['cli_succeeded']), (15000, 5999))
                        else:
                            self.assertEqual((load['exit_code'], load['passed'], load['failed']), (1, 29, 4))
                            self.assertEqual((load['persistent_succeeded'], load['cli_succeeded']), (15000, 6000))
                            self.assertEqual(load['stream_errors'], 0)
                            if source == 'd8ed2b2c':
                                self.assertEqual(load['reported_labels'], [
                                    'acceptance_passed', 'benchmark_exit_zero', 'measured_thresholds',
                                    'threshold:persistent_each_operation_p99_lt_50ms'])
                                for op in ('logs', 'workspace_ls'):
                                    self.assertGreaterEqual(load['ws_p99_after_dispatch_ms'][op], 50)
                            self.assertIn('threshold:persistent_each_operation_p99_lt_50ms', load['reported_labels'])
                            if source in ('3914376d', '5986f202'):
                                self.assertEqual({op for op, ms in load['ws_success_p99_ms'].items() if ms >= 50},
                                                 {'workspace_ls'})
                                self.assertGreaterEqual(load['ws_p99_after_dispatch_ms']['workspace_ls'], 50)
                                if source == '5986f202':
                                    self.assertEqual(load['ws_success_p99_ms']['workspace_ls'], 106.724)
                                    self.assertEqual(load['rss_medians_kib'], [51232, 51248, 51256])
                            else:
                                self.assertGreaterEqual(load['ws_success_p99_ms']['logs'], 50)
                        self.assertGreaterEqual(load['ws_success_p99_ms']['workspace_ls'], 50)
                        for op, elapsed in load['ws_success_p99_ms'].items():
                            self.assertAlmostEqual(load['ws_p99_before_dispatch_ms'][op] +
                                                   load['ws_p99_after_dispatch_ms'][op], elapsed, places=2)
                elif source == 'd342045f':
                    self.assertIn('threshold:persistent_each_operation_p99_lt_50ms', load['reported_labels'])
                    self.assertNotIn('rss_stable', load['reported_labels'])
                    self.assertEqual(load['failed'], len(load['reported_labels']))
                    for operation in ('logs', 'workspace_ls'):
                        self.assertGreaterEqual(load['ws_success_p99_ms'][operation], 50)
                else:
                    self.assertEqual(load['reported_labels'], ['rss_stable'])
                with self.assertRaises(run.PreviouslyMeasuredBinary):
                    run.reject_measured_binary(digest)

    def test_ci_pair_cannot_lose_a_target_or_substitute_archive_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for original in (HERE / 'evidence').glob('measured-ci-*.json'):
                (root / original.name).write_bytes(original.read_bytes())
            self.assertEqual(verify.measured_ci_pairs(root), run.CI_FAILED_BINARIES)
            for path in sorted(root.glob('measured-ci-*.json')):
                saved = path.read_bytes()
                record = json.loads(saved)
                path.unlink()
                with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                    verify.measured_ci_pairs(root)
                for triple in TARGETS:
                    package = record['packages'].pop(triple)
                    path.write_text(json.dumps(record))
                    with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                        verify.measured_ci_pairs(root)
                    record['packages'][triple] = dict(package, binary_sha256=package['archive_sha256'])
                    path.write_text(json.dumps(record))
                    with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                        verify.measured_ci_pairs(root)
                    record['packages'][triple] = package
                path.write_bytes(saved)
                self.assertEqual(verify.measured_ci_pairs(root), run.CI_FAILED_BINARIES)

    def test_round38_elf_is_pinned_separately_from_the_withdrawn_archives(self):
        local = run.load_json(HERE / 'evidence/local-arm64-3bee3aac.json')
        batch, = run.load_json(HERE / 'evidence/withdrawn-3bee3aac.json')['runs']
        self.assertEqual((batch['sha'], batch['run_id'], batch['run_attempt']), (local['sha'], '52893267194', 1))
        self.assertTrue(batch['withdrawn'])
        self.assertEqual(batch['remaining_artifacts'], 0)
        packages = batch['packages']
        self.assertEqual(set(packages), {'aarch64-unknown-linux-gnu', 'x86_64-unknown-linux-gnu'})
        archives = {package['archive_sha256'] for package in packages.values()}
        self.assertEqual(archives, run.WITHDRAWN_ARCHIVES)
        self.assertEqual((batch['run_id'], batch['run_attempt']), run.WITHDRAWN_BATCH)
        self.assertEqual(len(archives | {local['archive_sha256']}), 3)
        self.assertTrue(all(package['binary_sha256'] is None for package in packages.values()))
        digest = local['package_binary_sha256']
        self.assertEqual(digest, local['benchmark']['live_binary_sha256'])
        with self.assertRaises(run.PreviouslyMeasuredBinary):
            run.reject_measured_binary(digest)

    @staticmethod
    def copy_measured_evidence(directory):
        for pattern in ('local-*.json', 'measured-ci-*.json'):
            for path in (HERE / 'evidence').glob(pattern):
                (directory / path.name).write_bytes(path.read_bytes())

    def test_missing_or_replaced_failure_must_not_shrink_the_exclusion_set(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            self.copy_measured_evidence(directory)
            binaries = measured_binaries(directory)
            for path in directory.glob('local-*.json'):
                saved = path.read_bytes()
                path.unlink()
                with self.subTest(missing=path.name):
                    with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                        measured_binaries(directory)
                path.write_bytes(saved)
            latest = directory / 'local-arm64-3bee3aac.json'
            record = json.loads(latest.read_text())
            duplicate = next(iter(binaries - {record['package_binary_sha256']}))
            for digest in (duplicate, '0' * 64):
                with self.subTest(digest=digest):
                    latest.write_text(json.dumps(dict(record, package_binary_sha256=digest)))
                    with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                        measured_binaries(directory)

            # Additional failures still veto their bytes without editing the pinned set.
            latest.write_text(json.dumps(record))
            extra = directory / 'local-arm64-aaaaaaaa.json'
            extra.write_text(json.dumps(dict(record, sha='a' * 40, package_binary_sha256='0' * 64)))
            self.assertEqual(measured_binaries(directory), binaries | {'0' * 64})

    def test_empty_or_malformed_evidence_is_not_an_empty_exclusion_set(self):
        evidence = HERE / 'evidence/local-arm64-5757e964.json'
        record = json.loads(evidence.read_text())
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                measured_binaries(directory)
            path = directory / evidence.name
            self.copy_measured_evidence(directory)
            self.assertEqual(measured_binaries(directory), measured_binaries())
            for changes in ({'complete': 1}, {'sha': 'a' * 40}, {'result': 'passed'},
                            {'package_binary_sha256': '0' * 63}, {'package_binary_sha256': None},
                            {'qualification': {**record['qualification'], 'failed': 0}}):
                with self.subTest(changes=changes):
                    path.write_text(json.dumps({**record, **changes}))
                    with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                        measured_binaries(directory)
            path.write_text('{')
            with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                measured_binaries(directory)

    def test_isolated_checkout_prefers_explicit_queue_to_path_shim(self):
        # Only resolve names here. No compiler or queue should start in this test.
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            shim = repo / 'build-queue/cargo'
            explicit = repo / 'bin/cargo-queued'
            local = repo / 'scripts/cargo-queued'
            for entry in (shim, explicit, local):
                entry.parent.mkdir()
            path = os.pathsep.join(map(str, (shim.parent, explicit.parent)))
            with patch.dict(os.environ, PATH=path, RUST_PASEO_QUEUE_BYPASS='0', RUST_PASEO_QUEUE_ACTIVE='0'):
                (explicit.parent / 'cargo').symlink_to(sys.executable)
                with self.assertRaisesRegex(ValueError, 'queued_cargo_unavailable'):
                    queued_cargo(repo)
                shim.symlink_to(sys.executable)
                self.assertEqual(queued_cargo(repo), str(shim))
                explicit.symlink_to(sys.executable)
                self.assertEqual(queued_cargo(repo), str(explicit))
                local.symlink_to(sys.executable)
                self.assertEqual(queued_cargo(repo), str(local))

    def test_queue_uses_only_local_disk_cache_without_starting_shared_helpers(self):
        previous = os.environ.get('RUST_PASEO_DISABLE_SCCACHE')
        with patch.dict(os.environ, RUST_PASEO_FORCE_LOCAL='0', RUST_PASEO_OFFLOAD='1'):
            env = build_environment(ROOT / 'target/shared-dev')
            self.assertEqual(os.environ['RUST_PASEO_FORCE_LOCAL'], '0')
            self.assertEqual(os.environ['RUST_PASEO_OFFLOAD'], '1')
            self.assertEqual(os.environ.get('RUST_PASEO_DISABLE_SCCACHE'), previous)
        self.assertEqual(env['RUST_PASEO_FORCE_LOCAL'], '1')
        self.assertEqual(env['RUST_PASEO_DISABLE_SCCACHE'], '1')
        self.assertEqual(env['RUST_PASEO_OFFLOAD'], '0')
        self.assertEqual(env['CARGO_INCREMENTAL'], '0')
        self.assertEqual(env['CARGO_TARGET_DIR'], str(ROOT / 'target/shared-dev'))

    def test_summary_preserves_false_and_unknown_separately(self):
        row = dict(backend='rust', measurement_kind='paseo_release_benchmark', benchmark_exit_code=0,
                   self_test_passed=True, package_binary_sha256='a' * 64,
                   benchmark_target={'release_artifacts_sha256': {BINARY: 'a' * 64, 'paseo-daemon': 'b' * 64}},
                   acceptance={'eligible': False, 'passed': 1, 'threshold_checks': {THRESHOLDS[0]: False}})
        summary = metrics(row)
        self.assertTrue(summary['rust_release'])
        self.assertFalse(summary['roles_match_package'])
        self.assertIs(summary['self_test_passed'], True)
        self.assertIs(summary['eligible'], False)
        self.assertIsNone(summary['passed'])
        self.assertIs(summary['threshold_checks'][THRESHOLDS[0]], False)
        self.assertIsNone(summary['threshold_checks'][THRESHOLDS[1]])
        row['benchmark_target']['release_artifacts_sha256']['paseo-daemon'] = 'a' * 64
        self.assertTrue(metrics(row)['roles_match_package'])

    def test_timeout_and_sample_loss_are_visible_separately(self):
        bucket = {'offered': 3, 'succeeded': 2, 'timeouts': 1, 'errors': 0, 'overload': 0,
                  'latency_samples_ms': [12, 45], 'service_samples_ms': [10, 44],
                  'latency': {'p99_ms': 45}, 'error_codes': {'untrusted': 1}}
        row = {'requests': {'persistent': bucket, 'persistent.logs': bucket, 'untrusted': bucket}}
        if TIMEOUT_PHASES:
            bucket['timeout_phases'] = {**dict.fromkeys(TIMEOUT_PHASES, 0), 'late_result': 1, 'untrusted': 1}
        summary = metrics(row)
        self.assertEqual(summary['by_operation'], {'persistent.logs': summary['requests']['persistent']})
        if TIMEOUT_PHASES:
            self.assertEqual(summary['requests']['persistent'].pop('timeout_phases'),
                             {'before_dispatch': 0, 'awaiting_result': 0, 'late_result': 1})
        self.assertEqual(summary['requests']['persistent'], dict(
            offered=3, succeeded=2, errors=0, timeouts=1, overload=0, samples=2, service_samples=2, p99_ms=45))
        self.assertNotIn('untrusted', json.dumps(summary))
        bucket['service_samples_ms'].pop()
        self.assertEqual(metrics(row)['by_operation']['persistent.logs']['service_samples'], 1)
        del bucket['service_samples_ms']
        self.assertIsNone(metrics(row)['requests']['persistent']['service_samples'])

    def test_monitor_failure_survives_a_healthy_final_snapshot(self):
        measured = {str(i): 5400 for i in range(50)}
        measured['0'] -= 1
        sources = {str(i): {'source': {'healthy': True}} for i in range(10)}
        target = {'provider_sources_healthy': False, 'provider_source_failures': {'3': 'untrusted'}}
        row = {'benchmark_target': target, 'streams': {'by_connection': measured},
               'stream_diagnostics': {'whole_run': {'events': 275000}, 'by_agent': sources}}
        self.assertEqual(stream_metrics(row), dict(whole_run_events=275000, subscriptions_meeting_minimum=49,
                         provider_sources_healthy=False, sources_with_monitor_failures=1, healthy_sources_at_end=10))
        sources['3']['source']['healthy'] = 1
        measured.pop('0')
        self.assertIsNone(stream_metrics(row)['healthy_sources_at_end'])
        self.assertIsNone(stream_metrics(row)['subscriptions_meeting_minimum'])
        self.assertTrue(all(v is None for v in stream_metrics({}).values()))

    def test_queued_artifact_must_belong_to_this_checkout_and_executable(self):
        source = Path('target/shared-dev/release') / BINARY
        event = dict(reason='compiler-artifact', executable=str(source), target={'name': BINARY},
                     manifest_path=str(ROOT / 'crates/paseo-cli/Cargo.toml'))
        self.assertTrue(built_candidate(json.dumps(event).encode(), source))
        self.assertFalse(built_candidate(b'', source))
        for key, value in [('executable', None), ('executable', 'other/' + BINARY),
                           ('target', {'name': 'paseo-daemon'}), ('manifest_path', 'other/Cargo.toml'),
                           ('reason', 'build-finished')]:
            with self.subTest(field=key):
                self.assertFalse(built_candidate(json.dumps({**event, key: value}).encode(), source))

    def test_cargo_dep_info_rejects_mixed_checkouts_and_partial_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / BINARY
            dep_info = source.with_suffix('.d')
            checkout = Path(tmp).resolve() / 'work tree'
            main = checkout / 'crates/paseo-cli/src/main.rs'
            storage = checkout / 'crates/paseo-storage/src/lib.rs'
            vendor = checkout / 'vendor/vt100/src/lib.rs'
            self.assertFalse(dep_info_matches(source, checkout))
            for target, entry, dependency, expected in (
                    (source, main, storage, True),
                    (source, main, checkout / 'target/other/crates/paseo-storage/src/lib.rs', False),
                    (source, main, checkout / 'crates/../../other/crates/paseo-storage/src/lib.rs', False),
                    (source, main.with_suffix('.rs.bak'), storage, False),
                    (source.with_suffix('.old'), main, storage, False)):
                with self.subTest(target=target, entry=entry, dependency=dependency):
                    dep_info.write_text(' '.join(str(p).replace(' ', r'\ ') for p in
                                                 (f'{target}:', entry, dependency, vendor)) + '\n')
                    self.assertIs(dep_info_matches(source, checkout), expected)

    def test_local_cli_refuses_queue_bypass_before_build(self):
        for flag in ('RUST_PASEO_QUEUE_BYPASS', 'RUST_PASEO_QUEUE_ACTIVE'):
            with self.subTest(flag=flag), tempfile.TemporaryDirectory() as home:
                result = subprocess.run([sys.executable, '-B', HERE / 'verify.py'], cwd=ROOT,
                                        env={'HOME': home, 'PATH': os.defpath, flag: '1'},
                                        capture_output=True, timeout=15)
                self.assertEqual(result.returncode, 1)
                report = json.loads(result.stdout)
                self.assertEqual(report['error'], 'queued_cargo_unavailable')
                self.assertEqual(report['failed_stage'], 'build')
                self.assertNotIn('qualification', report)

    def test_local_cli_refuses_malformed_exclusion(self):
        result = subprocess.run([sys.executable, '-B', HERE / 'verify.py',
                                 '--exclude-binary-sha256', '0' * 63], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 2)
        self.assertIn(b'SHA-256', result.stderr)


if __name__ == '__main__':
    unittest.main()
