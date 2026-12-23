#!/usr/bin/env python3
"""Offline CLI tests. Generated vectors are contract tests, not measurements."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchlib.process import isolated_env
from rss_evidence.verify import bench_row, request_vectors, vector, write_rows


TASK = 'rp-4f-daemon-rss'
SOURCE = 'pi-dev/' + TASK
T = 1_700_000_000


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def inventory(root):
    files = {}
    for path in root.rglob('*'):
        info = path.lstat()
        content = path.readlink() if path.is_symlink() else digest(path) if path.is_file() else None
        files[path] = (info.st_mode, info.st_mtime_ns, content)
    return files


class ReadyTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='rp9h-private-marker-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.env = isolated_env(self.root)
        self.env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_AUTHOR_NAME='fixture', GIT_COMMITTER_NAME='fixture',
                        GIT_AUTHOR_EMAIL='fixture@example.invalid', GIT_COMMITTER_EMAIL='fixture@example.invalid')
        self.repo = self.root / 'copy'
        self.snap = self.root / 'snapshot'
        self.repo.mkdir()
        self.snap.mkdir()
        self.git('init', '-q', '-b', 'main')
        for name in ('private-marker.rs', 'old', 'gone', 'mode'):
            (self.repo / name).write_text('original: ' + name)
        self.base = self.commit('base', 1)
        self.git('switch', '-c', SOURCE)
        (self.repo / 'private-marker.rs').write_text('new implementation')
        (self.repo / 'old').rename(self.repo / 'space and\nnewline')
        (self.repo / 'gone').unlink()
        (self.repo / 'mode').chmod(0o755)
        self.commit('first part', 2)
        (self.repo / 'check.py').write_text('script only')
        self.source = self.commit('second part', 3)
        self.git('switch', 'main')
        (self.repo / 'unrelated').write_text('target only')
        self.before = self.commit('other work', 4)
        self.git('merge', '--no-ff', '-m', 'integration', SOURCE, second=6)
        self.handoff = dict(schema_version=1, id=TASK, done=True, blocked=False,
                            progress_pct=100, round=7, source_commit=self.source, updated_at=T + 4)
        self.row = dict(id=TASK, branch=SOURCE, blocked=False, status='done', progress_pct=100,
                        round=7, verified_commit=self.source, verified_at=T + 5,
                        last_verify_status='✅ 通过（01:02:03）', note='private-marker')
        self.save_handoff()
        self.hashes = []
        for role in ('daemon', 'cli', 'peer'):
            path = self.snap / role
            path.write_text('non-executable fixture ' + role)
            os.utime(path, (T + 7, T + 7))
            self.hashes.append(digest(path))
        self.pin_target()

    def git(self, *args, second=1):
        date = f'{T + second} +0000'
        child = subprocess.run(['git', *args], cwd=self.repo, text=True, capture_output=True,
                               env=dict(self.env, GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date),
                               timeout=10, check=True)
        return child.stdout.strip()

    def commit(self, message, second):
        self.git('add', '-A')
        self.git('commit', '-qm', message, second=second)
        return self.git('rev-parse', 'HEAD')

    def save(self, name, obj):
        path = self.snap / (name + '.json')
        path.write_text(json.dumps(obj, separators=(',', ':')) + '\n', encoding='utf-8')
        return digest(path)

    def save_handoff(self):
        self.row['handoff_sha256'] = self.save('handoff', self.handoff)
        self.save('board', dict(schema_version=1, subprojects=[{'id': 'other'}, self.row]))

    def pin_target(self):
        target = self.git('rev-parse', 'HEAD')
        self.merge = dict(schema_version=1, base_commit=self.base, source_commit=self.source,
                          target_commit=target)
        self.save('merge', self.merge)
        self.build = dict(schema_version=1, profile='release', dirty=False, built_at=T + 8,
                          source_commit=target, tree=self.git('rev-parse', 'HEAD^{tree}'),
                          release_artifacts_sha256={'paseo-daemon': self.hashes[0], 'rust-paseo': self.hashes[1]},
                          peer_sha256=self.hashes[2])
        self.save('build', self.build)

    def make_rounds(self, count=3):
        requests = request_vectors()
        self.report = dict(schema_version=1, backend='rust', complete=True, results=[])
        self.series = []
        for index in range(1, count + 1):
            samples, series = vector(index)
            path = self.snap / f'rss-round-{index}.jsonl'
            write_rows(path, samples)
            self.series.append(path)
            self.report['results'].append(bench_row(index, series, self.hashes, requests))

    def seal_run(self):
        run = dict(schema_version=1, started_at=T + 9, build_sha256=digest(self.snap / 'build.json'),
                   report_sha256=self.save('report', self.report), series_sha256=list(map(digest, self.series)))
        self.save('run', run)
        return run

    def cli(self, decision, *, base=None, target='main'):
        before = inventory(self.root)
        cmd = [sys.executable, '-B', SCRIPTS / 'rss_ready/check.py', '--snapshot', self.snap,
               '--repo', self.repo, '--base', base or self.base, '--target', target]
        child = subprocess.run(cmd, cwd=self.root, capture_output=True, timeout=30,
                               env=dict(self.env, GIT_DIR=str(self.root / 'wrong-repo')))
        self.assertEqual(inventory(self.root), before)
        self.assertEqual(child.stderr, b'')
        for private in (b'private-marker', self.source.encode(), self.base.encode(), self.hashes[0].encode()):
            self.assertNotIn(private, child.stdout)
        self.assertEqual(len(child.stdout.splitlines()), 1)
        result = json.loads(child.stdout)
        self.assertEqual(result['decision'], decision, result)
        self.assertEqual(child.returncode, 0 if decision == 'cpu_review_only' else 1, result)
        self.assertIs(result['authorizes_task'], False)
        self.assertEqual(result['acceptance'], {'eligible': False, 'passed': False})
        self.assertIsNone(result['perf_gain'])
        self.assertIsNone(result['mem_reduction'])
        return result

    def test_complete_archive_is_for_review_only(self):
        self.make_rounds()
        self.seal_run()
        # The branch's committed tree is authoritative, not a dirty checkout.
        (self.repo / 'private-marker.rs').write_text('not committed')
        result = self.cli('cpu_review_only')
        self.assertFalse(any(result['issues'].values()))
        self.assertEqual(result['merge'], dict(source_is_ancestor=True, changed_paths=6, retained_paths=6))
        self.assertEqual(result['rounds'], [dict(round=i, errors=[]) for i in (1, 2, 3)])

    def test_same_tree_but_old_build_commit(self):
        self.make_rounds()
        self.seal_run()
        self.git('commit', '--allow-empty', '-qm', 'later integration', second=7)
        self.assertEqual(self.build['tree'], self.git('rev-parse', 'HEAD^{tree}'))
        self.save('merge', dict(self.merge, target_commit=self.git('rev-parse', 'HEAD')))
        issues = self.cli('verify_build')['issues']
        self.assertEqual({k: v for k, v in issues.items() if v}, {'build': ['wrong_build_revision']})

    def test_scripts_alone_and_missing_evidence(self):
        pending = self.cli('verify_long_test')
        self.assertEqual(pending['issues']['long_test'], ['missing_run', 'missing_report'])
        self.save('report', dict(schema_version=1, self_test_passed=True, rss_evidence_passed=True))
        self.assertIn('invalid_rounds', self.cli('verify_long_test')['issues']['long_test'])
        for name in ('handoff.json', 'merge.json', 'build.json', 'daemon'):
            (self.snap / name).unlink()
        issues = self.cli('refresh_handoff')['issues']
        self.assertIn('missing_handoff', issues['handoff'])
        self.assertIn('missing_merge', issues['merge'])
        self.assertIn('missing_build', issues['build'])
        self.assertIn('missing_daemon', issues['build'])

    def test_board_cannot_be_replaced_by_self_report(self):
        self.row.update(status='running', last_verify_status='✅ 通过 private-marker', blocked=True)
        self.save_handoff()
        issues = self.cli('review_board')['issues']['board']
        self.assertEqual(issues, ['rss_not_done', 'not_independently_verified'])
        self.save('board', dict(schema_version=1, subprojects=[self.row, self.row]))
        self.assertIn('missing_or_duplicate_rss', self.cli('review_board')['issues']['board'])

    def test_stale_handoff_and_changed_bytes(self):
        self.handoff.update(round=6, source_commit=self.base, updated_at=T + 2)
        self.save_handoff()  # matching file hash cannot cure a stale round or commit
        errors = self.cli('refresh_handoff')['issues']['handoff']
        self.assertEqual(errors, ['handoff_round_mismatch', 'handoff_revision_mismatch', 'stale_handoff'])
        self.save('handoff', dict(self.handoff, round=7, source_commit=self.source, updated_at=T + 6, done=1))
        errors = self.cli('refresh_handoff')['issues']['handoff']
        self.assertEqual(errors, ['handoff_not_done', 'handoff_digest_mismatch', 'stale_handoff'])

    def test_source_moved_after_verification(self):
        self.git('switch', SOURCE)
        (self.repo / 'late').write_text('not independently tested')
        self.commit('late change', 20)
        issues = self.cli('pin_source')['issues']
        self.assertIn('unverified_source_tip', issues['source'])
        self.assertIn('handoff_revision_mismatch', issues['handoff'])
        self.assertIn('merge_revision_mismatch', issues['merge'])
        self.assertIn('source_not_ancestor', issues['merge'])
        self.assertIn('build_before_commit', issues['build'])

    def test_partial_cherry_pick(self):
        self.git('switch', '-c', 'partial', self.before)
        self.git('cherry-pick', self.source, second=6)
        self.pin_target()
        result = self.cli('verify_merge', target='partial')
        self.assertEqual(result['merge'], dict(source_is_ancestor=False, changed_paths=6, retained_paths=1))
        self.assertEqual(result['issues']['merge'], ['source_not_ancestor', 'partial_merge'])

    def test_ancestor_with_reverted_paths(self):
        self.git('restore', '--source=' + self.base, '--', 'private-marker.rs', 'gone', 'mode')
        self.commit('revert only first delivery paths', 7)
        self.pin_target()
        result = self.cli('verify_merge')
        self.assertEqual(result['merge'], dict(source_is_ancestor=True, changed_paths=6, retained_paths=3))
        self.assertIn('partial_merge', result['issues']['merge'])

    def test_unpinned_or_wrong_merge(self):
        self.assertIn('invalid_base', self.cli('verify_merge', base='HEAD')['issues']['merge'])
        self.assertIn('target_unavailable', self.cli('verify_merge', target='private-marker')['issues']['merge'])
        self.save('merge', dict(self.merge, target_commit=self.before))
        self.assertIn('merge_revision_mismatch', self.cli('verify_merge')['issues']['merge'])

    def test_release_before_commit_or_wrong_bytes(self):
        self.save('build', dict(self.build, built_at=T + 5))
        self.assertIn('build_before_commit', self.cli('verify_build')['issues']['build'])
        self.save('build', dict(self.build, source_commit=self.source, dirty=True))
        os.utime(self.snap / 'daemon', (T, T))
        (self.snap / 'peer').write_text('different peer')
        errors = self.cli('verify_build')['issues']['build']
        self.assertEqual(errors, ['not_clean_release', 'wrong_build_revision', 'daemon_before_commit',
                                  'build_fingerprint_mismatch'])

    def test_truncated_and_unbound_run(self):
        self.make_rounds(2)
        self.seal_run()
        self.assertIn('insufficient_rounds', self.cli('verify_long_test')['issues']['long_test'])
        self.make_rounds()
        run = self.seal_run()
        self.save('run', dict(run, started_at=T, build_sha256='0' * 64, report_sha256='1' * 64,
                              series_sha256=run['series_sha256'][::-1]))
        errors = self.cli('verify_long_test')['issues']['long_test']
        self.assertEqual(errors, ['run_build_mismatch', 'run_before_build', 'report_digest_mismatch',
                                  'series_digest_mismatch'])
        self.series[1].unlink()
        self.assertIn('missing_series_2', self.cli('verify_long_test')['issues']['long_test'])

    def test_mixed_round_and_failed_extra_round(self):
        self.make_rounds(4)
        self.report['results'][1]['target']['peer_sha256'] = '0' * 64
        self.report['results'][3]['acceptance']['passed'] = False
        self.seal_run()
        result = self.cli('verify_long_test')
        self.assertEqual(result['issues']['long_test'], ['round_failed'])
        self.assertIn('build_mismatch', result['rounds'][1]['errors'])
        self.assertIn('benchmark_failed', result['rounds'][3]['errors'])

    def test_matching_claims_cannot_override_artifacts_or_raw_samples(self):
        self.make_rounds()
        for row in self.report['results']:
            row['target']['release_artifacts_sha256']['paseo-daemon'] = 'a' * 64
        samples, _ = vector(3)
        samples[0]['rss_mib'] = 35
        write_rows(self.series[2], samples)
        self.seal_run()
        rounds = self.cli('verify_long_test')['rounds']
        self.assertTrue(all('build_mismatch' in row['errors'] for row in rounds))
        self.assertIn('idle_limit', rounds[2]['errors'])

    def test_argument_errors_do_not_echo_inputs(self):
        cmd = [sys.executable, '-B', SCRIPTS / 'rss_ready/check.py', '--repo', self.repo,
               '--base', self.base, '--target', 'main', '--snapshot']
        for tail in ([''], [self.snap, '--private-marker']):
            child = subprocess.run(cmd + tail, cwd=self.root, env=self.env, capture_output=True, timeout=10)
            self.assertEqual(child.returncode, 2)
            self.assertEqual(child.stdout, b'')
            self.assertEqual(child.stderr, b'invalid arguments; use --help\n')

    def test_ambiguous_json_and_links(self):
        (self.snap / 'board.json').write_bytes(b'{"private-marker":1,"private-marker":2}')
        (self.snap / 'handoff.json').write_bytes(b'{"schema_version":1,"n":NaN}')
        (self.snap / 'daemon').unlink()
        (self.snap / 'daemon').symlink_to('cli')
        (self.snap / 'report.json').symlink_to('board.json')
        issues = self.cli('review_board')['issues']
        self.assertEqual(issues['board'], ['duplicate_key'])
        self.assertEqual(issues['handoff'], ['nonfinite_number'])
        self.assertIn('invalid_daemon', issues['build'])
        self.assertIn('invalid_report', issues['long_test'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
