"""The Node launcher must run without exposing host tools to a parser probe."""
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import (action_peer, aliases, audit, build, exercise, inventory,
                                              journey, ledger, placements, profiles, rust_status)
from scripts.product_cases.extensions.node_batch import load_in_batch, node_batch
from scripts.product_cases.extensions.test_terminal_help import help_output
from oracle import resolve_oracle


class NodeLauncher(unittest.TestCase):
    def setUp(self):
        node = Path(shutil.which('node'))
        with node.open('rb') as stream:
            if stream.readline(64) == b'#!/usr/bin/env bash\n':
                self.launcher = node
                return
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.launcher = folder / 'node'
        self.launcher.write_text('#!/usr/bin/env bash\nexec ' + shlex.quote(str(node)) + ' "$@"\n')
        self.launcher.chmod(0o700)

    def recording_launcher(self, *, allow_cli=False):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        entry = folder / 'node'
        calls = folder / 'calls'
        allowed = '-e|*/export-cli.mjs' if allow_cli else '-e'
        entry.write_text('#!/bin/bash\n'
                         f'printf "%s\\n" "${{1##*/}}" >> {shlex.quote(str(calls))}\n'
                         f'case "$1" in {allowed}) ;; *) exit 125;; esac\n'
                         f'exec {shlex.quote(str(self.launcher))} "$@"\n')
        entry.chmod(0o700)
        self.enterContext(patch.dict(os.environ, PATH=str(folder) + os.pathsep + os.environ['PATH']))
        return entry, calls

    def test_profiles_queue_once_and_restore_the_launcher_for_later_actions(self):
        entry, calls = self.recording_launcher()
        before = ledger.inputs()
        plans, _ = profiles.profiles()
        self.assertEqual(calls.read_text().splitlines(), ['-e'])
        self.assertEqual(set(plans), {profiles.VERSION, profiles.LEGACY_VERSION})
        for profile in plans.values():
            self.assertEqual(Path(profile['oracle'][0]), entry)
        audit.check_sources(before, plans)
        self.assertEqual(calls.read_text().splitlines(), ['-e', '-e'])
        self.assertEqual(Path(shutil.which('node')), entry)

    def test_independent_entry_payloads_wait_for_the_profile_launcher(self):
        before = os.environ['PATH']
        entry, calls = self.recording_launcher()
        for old, version in ((False, profiles.VERSION), (True, profiles.LEGACY_VERSION)):
            with self.subTest(version=version):
                calls.unlink(missing_ok=True)
                snapshot = profiles.reviewed_snapshot(old)
                oracle = resolve_oracle(snapshot['packages'], legacy=old)
                folder = profiles.CATALOG / 'legacy' if old else profiles.CATALOG
                tree = profiles.read_pinned('legacy/cli-tree.json' if old else 'cli-tree.json', snapshot)
                profile = dict(oracle=oracle, tree=tree, folder=folder, runtime=profiles.runtime_base(oracle[1]))
                # Subsequent PATH lookups must not replace the launcher selected by the plan.
                with patch.dict(os.environ, PATH=before):
                    sources = inventory.node_sources(profile)
                self.assertEqual({name for kind, name in sources if kind == 'payload'},
                                 ledger.positions(audit.registrations()[version]['groups'], 'payload', 'node'))
                self.assertEqual(calls.read_text().splitlines(), ['-e'])
                self.assertEqual(Path(oracle[0]), entry)

    def test_public_plan_queues_once_before_the_candidate_regression(self):
        entry, calls = self.recording_launcher()
        (launcher, base), plan = profiles.load_public()
        self.assertEqual(Path(launcher), entry)
        self.assertTrue((base / 'cli/dist/index.js').is_file())
        self.assertEqual(ledger.digest(plan), audit.registrations()[profiles.VERSION]['plan'])
        self.assertEqual(calls.read_text().splitlines(), ['-e'])
        self.assertEqual(Path(shutil.which('node')), entry)

    def test_placement_admission_failure_precedes_any_parser_call(self):
        entry, calls = self.recording_launcher()
        entry.write_text('#!/bin/bash\n'
                         f'printf "%s\\n" "${{1##*/}}" >> {shlex.quote(str(calls))}\n'
                         'printf /partial\nexit 1\n')
        profile = dict(oracle=(entry, entry.parent))
        with self.assertRaisesRegex(RuntimeError, 'Node launcher did not report its executable'):
            placements.execute(profiles.VERSION, profile, entry.parent / 'missing')
        self.assertEqual(calls.read_text().splitlines(), ['-e'])

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_placement_batch_uses_the_profile_launcher_once_and_checks_release(self):
        cli = Path(os.environ['RP13L_TEST_CLI']).resolve(strict=True)
        before = os.environ['PATH']
        entry, calls = self.recording_launcher()
        recording = entry.read_text()
        for old, version in ((False, profiles.VERSION), (True, profiles.LEGACY_VERSION)):
            oracle = resolve_oracle(profiles.reviewed_snapshot(old)['packages'], legacy=old)
            self.assertEqual(Path(oracle[0]), entry)
            # Limit this launcher check to a real alias and its control. LivePlacement
            # independently checks the complete ordered evidence for both versions.
            pair = list(placements.plan(version))[:2]
            with (self.subTest(version=version), patch.dict(os.environ, PATH=before),
                  patch.object(placements, 'plan', return_value=pair)):
                entry.write_text('#!/bin/bash\n' + shlex.quote(str(self.launcher)) + ' "$@" || exit $?\nexit 125\n')
                with self.assertRaisesRegex(RuntimeError, 'Node launcher failed on release'):
                    placements.execute(version, dict(oracle=oracle), cli)
                entry.write_text(recording)
                calls.unlink(missing_ok=True)
                rows = placements.execute(version, dict(oracle=oracle), cli)
                self.assertEqual(calls.read_text().splitlines(), ['-e'])
                self.assertEqual([(r['case_id'], r['args']) for r in rows], pair)
                for row in rows:
                    self.assertTrue(row['node']['clean'] and row['rust']['clean'])
                self.assertEqual(os.environ['PATH'], before)

    def test_independent_entry_loader_returns_a_live_launcher(self):
        entry, calls = self.recording_launcher()
        before = os.environ['PATH']
        with self.assertRaisesRegex(RuntimeError, 'different Node executable'):
            load_in_batch(lambda: ((entry, profiles.CATALOG), []))
        self.assertEqual(os.environ['PATH'], before)
        (launcher, _), plan = load_in_batch(profiles.catalog.load)
        self.assertEqual(Path(launcher), entry)
        self.assertTrue(os.access(launcher, os.X_OK))
        self.assertEqual(ledger.digest(plan), audit.registrations()[profiles.VERSION]['plan'])
        self.assertEqual(calls.read_text().splitlines(), ['-e', '-e'])
        self.assertEqual(os.environ['PATH'], before)

    def test_loader_rejects_invalid_result_shapes_and_restores_path(self):
        entry, calls = self.recording_launcher()
        before = os.environ['PATH']

        def raising_loader():
            raise ValueError('loader failed before returning a plan')

        invalid = (
            ('missing-result', lambda: None),
            ('wrong-oracle', lambda: (entry, [])),
            ('wrong-plan', lambda: ((entry, profiles.CATALOG), {})),
            ('wrong-base', lambda: ((entry, profiles.CATALOG / 'missing'), [])),
            ('loader-error', raising_loader),
        )
        for label, loader in invalid:
            with self.subTest(label=label):
                expected = 'loader failed' if label == 'loader-error' else 'invalid result'
                with self.assertRaisesRegex(ValueError, expected):
                    load_in_batch(loader)
                self.assertEqual(os.environ['PATH'], before)
        self.assertEqual(calls.read_text().splitlines(), ['-e'] * len(invalid))

    def test_loader_can_retry_after_a_rejected_result(self):
        entry, calls = self.recording_launcher()
        before = os.environ['PATH']
        with self.assertRaisesRegex(ValueError, 'invalid result'):
            load_in_batch(lambda: ((entry, profiles.CATALOG), {}))

        def valid_loader():
            return (Path(shutil.which('node')), profiles.CATALOG), []

        (launcher, base), plan = load_in_batch(valid_loader)
        self.assertEqual(Path(launcher), entry)
        self.assertEqual(base, profiles.CATALOG)
        self.assertEqual(plan, [])
        self.assertEqual(os.environ['PATH'], before)
        self.assertEqual(calls.read_text().splitlines(), ['-e', '-e'])

    def run_entry(self, binary, report, *, script=False, extra=()):
        entry = (['scripts/product_cases/run.py', '--suite', 'extensions'] if script
                 else ['-m', 'scripts.product_cases.extensions'])
        command = [sys.executable, '-B', *entry, '--binary', binary, '--out', report, *extra]
        # One 900s admission and four 90s exports, plus plan validation.
        return subprocess.run(command, cwd=profiles.ROOT, capture_output=True, text=True, timeout=1300)

    def test_independent_entry_finishes_exports_before_candidate_validation(self):
        # A direct CLI export works and must not queue again for WS.
        entry, calls = self.recording_launcher(allow_cli=True)
        missing, report = entry.parent / 'missing', entry.parent / 'report.json'
        for script in (False, True):
            with self.subTest(script=script):
                calls.unlink(missing_ok=True)
                child = self.run_entry(missing, report, script=script)
                self.assertEqual(child.returncode, 2)
                self.assertEqual(child.stderr, 'product_cases: candidate must be an executable file\n')
                self.assertEqual(child.stdout, '')
                self.assertEqual(calls.read_text().splitlines(), ['-e'])
                self.assertFalse(report.exists())

    def test_independent_entry_rejects_incomplete_launcher_output(self):
        entry, _ = self.recording_launcher()
        entry.write_text('#!/bin/bash\nprintf /partial\nexit 125\n')
        report = entry.parent / 'report.json'
        for script in (False, True):
            with self.subTest(script=script):
                child = self.run_entry(entry.parent / 'missing', report, script=script)
                self.assertEqual(child.returncode, 2)
                self.assertEqual(child.stderr, 'product_cases: Node launcher did not report its executable\n')
                self.assertEqual(child.stdout, '')
                self.assertFalse(report.exists())

    def test_independent_entry_stalled_release_preserves_ws_error_and_allows_retry(self):
        # Acquire the host slot before imposing a short deadline on the inner wrapper.
        node = self.enterContext(node_batch())
        entry, _ = self.recording_launcher()
        command = shlex.quote(str(node)) + ' "$@"'
        entry.write_text(f'#!/bin/bash\n{command} || exit $?\nexec /bin/sleep 3\n')
        before = os.environ['PATH']
        with self.assertRaisesRegex(ValueError, 'ws registration export failed'):
            with node_batch(timeout=1) as selected:
                profiles.catalog.load_wire((selected, entry.parent), profiles.catalog.DOMAINS)
        self.assertEqual(os.environ['PATH'], before)
        with self.assertRaisesRegex(TimeoutError, 'releasing the Node launcher'):
            with node_batch(timeout=1) as selected:
                self.assertTrue(selected.samefile(node))
        self.assertEqual(os.environ['PATH'], before)

        entry.write_text(f'#!/bin/bash\nexec {command}\n')
        with node_batch():
            oracle, _ = profiles.verify_sources(profiles.reviewed_snapshot(False))
            rows = profiles.catalog.load_wire(oracle, profiles.catalog.DOMAINS)
            self.assertTrue(rows)
        self.assertEqual(os.environ['PATH'], before)

    def test_independent_entry_checks_release_before_touching_the_candidate(self):
        entry, _ = self.recording_launcher()
        entry.write_text('#!/bin/bash\n' + shlex.quote(str(self.launcher)) + ' "$@" || exit $?\nexit 125\n')
        report = entry.parent / 'report.json'
        for script in (False, True):
            with self.subTest(script=script):
                child = self.run_entry(entry.parent / 'missing', report, script=script)
                self.assertEqual(child.returncode, 2)
                self.assertEqual(child.stderr, 'product_cases: Node launcher failed on release (exit 125)\n')
                self.assertEqual(child.stdout, '')
                self.assertFalse(report.exists())

    def test_independent_entry_preserves_source_error_and_previous_report(self):
        entry, _ = self.recording_launcher()
        entry.write_text('#!/bin/bash\n' + shlex.quote(str(self.launcher)) + ' "$@"\nexit 125\n')
        report = entry.parent / 'report.json'
        report.write_bytes(b'previous report')
        with patch.dict(os.environ, PRODUCT_CASES_ORACLE='invalid'):
            for script in (False, True):
                with self.subTest(script=script):
                    child = self.run_entry(entry.parent / 'missing', report, script=script)
                    self.assertEqual(child.returncode, 2)
                    self.assertEqual(child.stderr, 'product_cases: PRODUCT_CASES_ORACLE must be mirror or npm\n')
                    self.assertEqual(child.stdout, '')
                    self.assertEqual(report.read_bytes(), b'previous report')

    def test_independent_entry_preserves_validation_before_admission(self):
        entry, calls = self.recording_launcher()
        candidate = entry.parent / 'missing'
        for script in (False, True):
            with self.subTest(script=script):
                child = self.run_entry(candidate, candidate, script=script)
                self.assertEqual(child.returncode, 2)
                self.assertEqual(child.stderr, 'product_cases: output must not replace the candidate\n')
                self.assertEqual(child.stdout, '')
                self.assertFalse(candidate.exists())
                self.assertFalse(calls.exists())

    def test_independent_entry_rejects_legacy_before_admission(self):
        entry, calls = self.recording_launcher()
        report = entry.parent / 'report.json'
        child = self.run_entry(entry.parent / 'missing', report, script=True, extra=['--legacy'])
        self.assertEqual(child.returncode, 2)
        self.assertIn('extensions are not part of the historical CLI profile', child.stderr)
        self.assertEqual(child.stdout, '')
        self.assertFalse(report.exists())
        self.assertFalse(calls.exists())

    def test_queue_timeout_is_not_an_export_timeout_or_refusal(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        entry = folder / 'node'
        for prefix in ('', 'printf /partial'):
            entry.write_text(f'#!/bin/bash\n{prefix}\nexec /bin/sleep 1\n')
            entry.chmod(0o700)
            with self.subTest(prefix=prefix), patch.dict(os.environ, PATH=str(folder)):
                with self.assertRaisesRegex(TimeoutError, 'waiting for the Node launcher'):
                    with node_batch(timeout=0.1):
                        self.fail('export started without a launcher')
                self.assertEqual(os.environ['PATH'], str(folder))

    def test_failed_release_invalidates_success_but_preserves_export_errors(self):
        entry, _ = self.recording_launcher()
        entry.write_text('#!/bin/bash\n' + shlex.quote(str(self.launcher)) + ' "$@"\nexit 125\n')
        before = os.environ['PATH']
        with self.assertRaisesRegex(RuntimeError, 'Node launcher.*125'):
            with node_batch() as node:
                self.assertTrue(node.samefile(shutil.which('node')))
        self.assertEqual(os.environ['PATH'], before)
        with self.assertRaisesRegex(ValueError, 'source drift'):
            with node_batch():
                raise ValueError('source drift')
        self.assertEqual(os.environ['PATH'], before)

    def test_launch_preserves_private_path_and_arguments(self):
        probe = ('if (process.env.PATH !== process.env.PASEO_HOME || process.env.HOME !== process.env.PATH)'
                 ' process.exit(125); process.stdout.write(JSON.stringify(process.argv.slice(1)));')
        program = [self.launcher, '-e', probe, '--']
        args = ['script', 'ls', '--workspace', 'a b', '--help']
        expected = b'["--home","./home","script","ls","--workspace","a b","--help"]'
        with self.subTest(probe='alias'):
            self.assertEqual(aliases.observe(program, args), dict(
                exit=0, clean=True, stdout=hashlib.sha256(expected).hexdigest(), stderr=hashlib.sha256(b'').hexdigest()))
        with self.subTest(probe='help'):
            self.assertEqual(help_output(program, args), expected)

    def test_render_action_preserves_empty_path_and_arguments(self):
        probe = ("if (process.env.PATH !== process.cwd() + '/empty' || process.env.TERM !== 'xterm-256color'"
                 " || 'NO_COLOR' in process.env) process.exit(125);"
                 " process.stdout.write(JSON.stringify(process.argv.slice(1)));")
        case = dict(path='send', tty=False, args=['--home', './home', 'send', '--prompt', 'a b'])
        row, = action_peer.execute([self.launcher, '-e', probe, '--'], profiles.VERSION, 'node', [case],
                                   render_exchange=action_peer.exchange)
        self.assertEqual(row['exit'], 0)
        self.assertEqual(row['stderr'], action_peer.fingerprint(b''))
        self.assertEqual(row['stdout'], action_peer.fingerprint(b'["--home","./home","send","--prompt","a b"]'))

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_local_probes_share_one_node_admission_across_both_daemons(self):
        cli = Path(os.environ['RP13L_TEST_CLI']).resolve(strict=True)
        before = os.environ['PATH']
        entry, calls = self.recording_launcher()
        oracle = resolve_oracle(profiles.reviewed_snapshot(False)['packages'])
        profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
        with patch.dict(os.environ, PATH=before):
            observed = exercise.extra(profile, cli, profiles.VERSION)
        self.assertEqual(calls.read_text().splitlines(), ['-e'])
        self.assertEqual(Path(profile['oracle'][0]), entry)
        for peer in ('node', 'rust'):
            self.assertEqual([boot['initial_sha256'] for boot in observed[peer]],
                             [journey.initial_hash(i) for i in (1, 2, 3)])
        self.assertEqual(list(observed['aliases']), list(aliases.arguments()))

    @unittest.skipUnless(os.environ.get('RP13L_STATUS_DIR'), 'requires staged Rust SDK status')
    def test_status_reuses_one_node_admission_across_restarts(self):
        status = Path(os.environ['RP13L_STATUS_DIR']).resolve(strict=True) / build.STATUS
        entry, calls = self.recording_launcher()
        oracle = resolve_oracle(profiles.reviewed_snapshot(False)['packages'])
        self.assertEqual(Path(oracle[0]), entry)
        profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
        rows = rust_status.peer(profile, status)
        self.assertEqual(calls.read_text().splitlines(), ['-e'])
        self.assertEqual(list(rows), ['first', 'retry', 'reopen'])
        for row in rows.values():
            self.assertEqual(row['version'], profiles.VERSION)

    def test_launcher_failure_cannot_supply_a_rejection(self):
        for code in (126, 127):
            program = [self.launcher, '-e', f'process.exit({code})', '--']
            with self.subTest(code=code), self.assertRaisesRegex(ValueError, 'launch'):
                aliases.observe(program, ['script', 'ls', '--help'])

    def test_complete_home_selectors_reach_the_parser_unchanged(self):
        program = [self.launcher, '-e', 'process.stdout.write(JSON.stringify(process.argv.slice(1)))', '--']
        for line in ('--home ./home script ls --home ./other --help',
                     'script ls --home ./home --home ./other --help',
                     '--home ./home script ls --home ./home --home ./other --help'):
            with self.subTest(argv=line):
                argv = line.split()
                expected = json.dumps(argv, separators=(',', ':')).encode()
                receipt = aliases.observe_argv(program, argv)
                self.assertEqual(receipt, dict(exit=0, clean=True, stderr=hashlib.sha256(b'').hexdigest(),
                                               stdout=hashlib.sha256(expected).hexdigest()))

    def test_interrupted_node_cannot_supply_a_rejection(self):
        # Forward the real child status just as the Python queue does, including
        # on hosts where node is a native executable.
        def run(script):
            node = profiles.isolated_program([self.launcher, '-e', script, '--'])
            forward = 'import subprocess, sys; sys.exit(subprocess.call(sys.argv[1:]))'
            return aliases.observe([sys.executable, '-c', forward, *node], ['--help'])

        with self.assertRaisesRegex(ValueError, 'exit status: 241'):
            run("process.kill(process.pid, 'SIGTERM')")
        for code in (1, 2, 0):
            with self.subTest(retry=code):
                self.assertEqual(run(f'process.exit({code})')['exit'], code)
