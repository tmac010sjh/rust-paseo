"""Local build provenance and the public archive contract, without a load run."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from verify import (BINARY, ROOT, THRESHOLDS, TIMEOUT_PHASES, build_environment, built_candidate, dep_info_matches,
                    extract_archive, measured_binaries, metrics, native_target, package_native, real_controls, sha256,
                    stream_metrics)


class NativePackageTests(unittest.TestCase):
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

    def test_local_failures_are_excluded_by_default(self):
        binaries = measured_binaries()
        self.assertIn('859c06202884b2b3642a6629d926ba2c6fd3fc3c5b104272c85a3ed161cf026f', binaries)
        self.assertIn('5f1cf1911469b350218a766611004c13b005508ecf68d4f0b5544772e9b36317', binaries)
        self.assertIn('89579e1bf5eff89ab190467e97cf5051362090b8b54a0d632c938dbc13bce776', binaries)
        self.assertIn('e13d7e192d68c92f43c4da9f86e6d6ec553a836a6f97f0facfeb0f4bdf893ebc', binaries)
        self.assertIn("2022f5c25f837416f9f88e5a2e324b7a492134cd6077c0c1fd5dfd8b1f778930", binaries)
        self.assertIn("c0afaf5730969bb9b17a53091a8ffbbce11ff2bf3d25e8644ec5f0238eb9fde3", binaries)
        self.assertIn("e1fabed99c263c8223d51a1e8600aeac9ec77b43bd11629dac99a72baec333d9", binaries)

    def test_empty_or_malformed_evidence_is_not_an_empty_exclusion_set(self):
        evidence = HERE / 'evidence/local-arm64-5757e964.json'
        record = json.loads(evidence.read_text())
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            with self.assertRaisesRegex(ValueError, 'invalid_local_evidence'):
                measured_binaries(directory)
            path = directory / evidence.name
            path.write_bytes(evidence.read_bytes())
            self.assertEqual(measured_binaries(directory), {record['package_binary_sha256']})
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
