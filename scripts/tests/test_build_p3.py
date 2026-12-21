"""Exercise P3 build recovery without compiling or using production state."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build_p3


FAKE_CARGO = '''#!/usr/bin/python3
import json
import os
from pathlib import Path
import sys
import time
if sys.argv[1:] == ['--version']:
    print('cargo fixture 1')
    raise SystemExit(0)
assert 'RUST_PASEO_QUEUE_ACTIVE' not in os.environ
assert 'RUST_PASEO_QUEUE_BYPASS' not in os.environ
assert os.environ['CARGO_INCREMENTAL'] == '0'
assert os.environ['CARGO_BUILD_JOBS'] == '2'
root = Path(os.environ['P3_TEST_ROOT'])
with (root / 'calls.jsonl').open('a') as log:
    log.write(json.dumps(sys.argv[1:]) + '\\n')
if sys.argv[1] == 'test' and (root / 'fail-test').exists():
    raise SystemExit(12)
if sys.argv[1] == 'build' and os.environ.get('P3_FAKE_QUEUE_WAIT'):
    print('[compile-queue] 等待编译槽位（fixture）', file=sys.stderr, flush=True)
    time.sleep(0.5)
    print('[compile-queue] 已获得编译槽位（fixture）', file=sys.stderr, flush=True)
if sys.argv[1] == 'build':
    release = Path(os.environ['CARGO_TARGET_DIR']) / 'release'
    release.mkdir(parents=True, exist_ok=True)
    for name in ('rust-paseo', 'paseo-daemon'):
        binary = release / name
        binary.write_text(Path('Cargo.toml').read_text() + os.environ['CARGO_PROFILE_RELEASE_LTO'])
        binary.chmod(0o700)
'''


class Recovery(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='p3-build-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / 'repo'
        self.repo.mkdir()
        self.target, self.output = self.root / 'target', self.root / 'snapshot'
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        self.cargo = self.bin / 'cargo'
        self.cargo.write_text(FAKE_CARGO)
        self.cargo.chmod(0o700)
        self.rustc = self.bin / 'rustc'
        self.rustc.write_text('#!/bin/sh\necho "rustc fixture 1"\n')
        self.rustc.chmod(0o700)
        self.environment = patch.dict(os.environ, {
            'PATH': str(self.bin) + os.pathsep + os.environ['PATH'],
            'P3_TEST_ROOT': str(self.root),
            'RUST_PASEO_QUEUE_ACTIVE': '1', 'RUST_PASEO_QUEUE_BYPASS': '1',
            'CARGO_PROFILE_RELEASE_LTO': 'fat',
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.git('init', '-q')
        self.git('config', 'user.name', 'P3 fixture')
        self.git('config', 'user.email', 'fixture@example.invalid')
        (self.repo / 'Cargo.toml').write_text('committed fixture source\n')
        self.git('add', 'Cargo.toml')
        self.git('commit', '-qm', 'fixture source')

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.repo, text=True).strip()

    def run_build(self, profile='thin', allocator='system', revision='HEAD'):
        return build_p3.build(self.repo, self.target, self.output, profile, allocator,
                              revision, str(self.cargo))

    def calls(self):
        return [json.loads(row) for row in (self.root / 'calls.jsonl').read_text().splitlines()]

    def state(self):
        return json.loads((self.root / 'snapshot-build-state.json').read_text())

    def test_queue_wait_is_reported_in_running_stage(self):
        results, errors = [], []

        def run():
            try:
                results.append(self.run_build())
            except BaseException as exc:
                errors.append(exc)

        with patch.dict(os.environ, {'P3_FAKE_QUEUE_WAIT': '1'}):
            worker = threading.Thread(target=run)
            worker.start()
            deadline = time.monotonic() + 3
            observed = None
            while time.monotonic() < deadline:
                try:
                    stage = self.state()['attempts'][-1]['stages'][0]
                    observed = stage.get('queue_status')
                    if observed == 'waiting':
                        break
                except (OSError, ValueError, KeyError, IndexError):
                    pass
                time.sleep(0.02)
            worker.join(5)

        self.assertFalse(worker.is_alive(), 'fixture Cargo should finish')
        self.assertEqual(errors, [])
        self.assertEqual(observed, 'waiting')
        stage = self.state()['attempts'][-1]['stages'][0]
        self.assertEqual(stage['queue_status'], 'acquired')
        self.assertEqual(stage['exit_code'], 0)

    def test_cargo_stages_respect_two_job_budget(self):
        self.run_build()
        calls = self.calls()
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(call[-2:] == ['-j', '2'] for call in calls))

    def test_only_validated_matching_snapshot_skips_cargo(self):
        result = self.run_build()
        self.assertFalse(result['reused'])
        self.assertEqual(len(self.calls()), 3)
        self.assertTrue(self.run_build()['reused'])
        self.assertEqual(len(self.calls()), 3)
        # A replaced artifact and a changed compiler must each invalidate the
        # old test result even if the source revision is unchanged.
        (self.output / 'release/rust-paseo').write_text('replacement')
        self.assertFalse(self.run_build()['reused'])
        self.rustc.write_text('#!/bin/sh\necho "rustc fixture 2"\n')
        self.assertFalse(self.run_build()['reused'])
        self.assertEqual(len(self.calls()), 9)
        self.assertTrue(all(attempt['status'] == 'passed' for attempt in self.state()['attempts']))

    def test_test_failure_keeps_previous_snapshot_and_resume_reselects_profile(self):
        self.run_build(profile='default')
        previous = (self.output / 'build.json').read_bytes()
        (self.root / 'fail-test').touch()
        with self.assertRaisesRegex(ValueError, 'p3_build_validation_failed'):
            self.run_build(allocator='mimalloc')
        self.assertEqual((self.output / 'build.json').read_bytes(), previous)
        failed = self.state()['attempts'][-1]
        self.assertEqual(failed['status'], 'failed')
        self.assertEqual([row['exit_code'] for row in failed['stages']], [0, 12])
        (self.root / 'fail-test').unlink()
        self.assertFalse(self.run_build(allocator='mimalloc')['reused'])
        self.assertEqual([row[0] for row in self.calls()],
                         ['build', 'test', 'test', 'build', 'test', 'build', 'test', 'test'])
        final = json.loads((self.output / 'build.json').read_text())
        self.assertEqual(final['allocator'], 'mimalloc')
        self.assertEqual(final['profile']['lto'], 'thin')
        self.assertEqual(final['validation'], 'passed')
        self.assertEqual(self.state()['attempts'][0]['status'], 'failed')
        self.assertIn('paseo-cli/mimalloc', self.calls()[-3])
        self.assertIn('mimalloc', self.calls()[-1])

    def test_committed_source_is_immutable_and_new_revision_invalidates_cache(self):
        original = self.git('rev-parse', 'HEAD')
        (self.repo / 'Cargo.toml').write_text('uncommitted working edits\n')
        self.run_build(revision=original)
        binary = self.output / 'release/rust-paseo'
        self.assertIn('committed fixture source', binary.read_text())
        self.assertNotIn('working edits', binary.read_text())
        self.git('add', 'Cargo.toml')
        self.git('commit', '-qm', 'second source')
        self.assertFalse(self.run_build()['reused'])
        self.assertIn('working edits', binary.read_text())
        self.assertNotEqual(json.loads((self.output / 'build.json').read_text())['source'], original)

    def test_killed_attempt_is_preserved_and_unvalidated_manifest_cannot_resume(self):
        self.run_build()
        state = self.state()
        state['attempts'][-1]['status'] = 'running'
        build_p3.save(self.root / 'snapshot-build-state.json', state)
        manifest_path = self.output / 'build.json'
        manifest = json.loads(manifest_path.read_text())
        manifest['validation'] = 'not_passed'
        build_p3.save(manifest_path, manifest)
        self.assertFalse(self.run_build()['reused'])
        self.assertEqual([row['status'] for row in self.state()['attempts']], ['interrupted', 'passed'])

    def test_duplicate_runner_cannot_enter_snapshot_copy_gap(self):
        self.target.mkdir()
        with (self.target / '.p3-build.lock').open('a') as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(ValueError, 'p3_build_already_running'):
                self.run_build()
        self.assertFalse((self.root / 'calls.jsonl').exists())

    def test_no_shared_memory_build_or_snapshot_path(self):
        import argparse
        for path in ('/dev/shm', '/dev/shm/p3'):
            with self.assertRaises(argparse.ArgumentTypeError):
                build_p3.disk_path(path)


if __name__ == '__main__':
    unittest.main()
