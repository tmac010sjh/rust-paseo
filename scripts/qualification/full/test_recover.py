"""Local recovery must preserve interrupted runs, including on failure."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from discover import (FULL, check_case_pins, check_declarations, check_scenario_inventory, discover_scripts,
                      discover_units, python_ids, read_inventory, signature, tracked)
from ledger import DeclarationMismatch, Ledger, error_fields
from python_leaf import subreaper
from recover import _WAIT_FOR_PACKAGE, fresh_run, inspect_status, run_status
from runtime import ROOT, SmokeError, git


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        git(self.root, 'init', '-q')
        (self.root / '.gitignore').write_text('/target/\n')
        git(self.root, 'add', '.gitignore')
        git(self.root, '-c', 'user.name=Verifier', '-c', 'user.email=offline@example.invalid',
            'commit', '--no-gpg-sign', '-qm', 'fixture')
        self.sha = git(self.root, 'rev-parse', 'HEAD')
        self.parent = self.root / 'target/check'
        self.old = self.parent / 'old'
        (self.old / 'launch').mkdir(parents=True)
        (self.old / 'sha').write_text(self.sha)
        for name in ('status.sh', 'run.py', 'launch/fish'):
            (self.old / name).write_text('exit 9\n')

    def rejected(self, reason, source=None):
        before = set(self.parent.iterdir())
        with self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
            fresh_run(source or self.old, root=self.root)
        self.assertEqual(set(self.parent.iterdir()), before)

    def test_recovery_inventory_matches_unittest(self):
        import test_reconcile

        try:
            groups, units, _ = discover_scripts(ROOT, tracked(ROOT), read_inventory(ROOT))
        except DeclarationMismatch as error:
            self.fail(json.dumps(error_fields(error), sort_keys=True))
        # The CLI applies -k to defaultTestLoader. Audit both complete modules.
        for module in (sys.modules[__name__], test_reconcile):
            path = Path(module.__file__).resolve()
            source = path.relative_to(ROOT).as_posix()
            with self.subTest(source=source):
                suite = unittest.TestLoader().loadTestsFromModule(module)
                names = sorted(case.id().removeprefix(module.__name__ + '.')
                               for group in suite for case in group)
                check_declarations(source, names, groups['python'].get(source))
                self.assertTrue(names == units['python:' + source], 'unittest_declaration_mismatch')

    def test_inventory_rejects_duplicate_source_with_valid_last_pin(self):
        source = str(FULL / 'test_recover.py')
        ids = python_ids(ROOT / source)
        pin = [len(ids), signature(ids)]
        path = self.root / FULL / 'inventory.json'
        path.parent.mkdir(parents=True)
        path.write_text('{"groups":{"python":{"%s":null,"%s":%s}}}' % (source, source, json.dumps(pin)))
        with self.assertRaisesRegex(SmokeError, '^duplicate_key$'):
            read_inventory(self.root)

    def test_script_inventory_rejects_omitted_duplicate_and_misclassified_units(self):
        files = tracked(ROOT)
        for kind, source in [('python', 'scripts/metrics_series/test_series.py'),
                             ('node', 'scripts/sdk_trees/compare.test.mjs')]:
            with self.subTest(kind=kind):
                review = read_inventory(ROOT)
                groups = review['groups']
                pin = groups[kind].pop(source)
                with self.assertRaisesRegex(SmokeError, '^unreviewed_or_missing_path$'):
                    discover_scripts(ROOT, files, review)
                groups['helpers'].append(source)
                with self.assertRaisesRegex(SmokeError, f'^unclassified_{kind}_tests$'):
                    discover_scripts(ROOT, files, review)
                groups[kind][source] = pin
                with self.assertRaisesRegex(SmokeError, '^duplicate_path$'):
                    discover_scripts(ROOT, files, review)

    def test_script_inventory_rejects_malformed_groups_before_scanning(self):
        path = self.root / FULL / 'inventory.json'
        path.parent.mkdir(parents=True)
        path.write_text('null')
        with self.assertRaisesRegex(SmokeError, '^invalid_inventory$'):
            read_inventory(self.root)
        review = read_inventory(ROOT)
        groups = review['groups']
        for invalid in (None, [], {**groups, 'extra': {}}, {k: v for k, v in groups.items() if k != 'node'}):
            with self.assertRaisesRegex(SmokeError, '^unknown_group$'):
                discover_scripts(self.root, [], dict(review, groups=invalid))
        for name, value in [('python', None), ('node', []), ('scenarios', 1), ('helpers', {}), ('helpers', [[]])]:
            with self.subTest(group=name), self.assertRaisesRegex(SmokeError, '^invalid_group$'):
                discover_scripts(self.root, [], dict(review, groups={**groups, name: value}))

    def test_unit_inventory_rejects_same_count_renames_in_other_modules(self):
        for kind, source, body in [
            ('python', 'scripts/test_probe.py', 'def test_before(): pass\n'),
            ('node', 'scripts/probe.test.mjs', "test('test_before', () => {});\n"),
        ]:
            with self.subTest(kind=kind):
                path = self.root / source
                path.parent.mkdir(exist_ok=True)
                path.write_text(body)
                groups = {'python': {}, 'node': {}}
                groups[kind][source] = [1, signature(['test_before'])]
                with self.assertRaisesRegex(SmokeError, '^unreviewed_or_missing_path$'):
                    discover_units(self.root, tracked(self.root), groups)
                git(self.root, 'add', source)
                files = tracked(self.root)
                self.assertEqual(discover_units(self.root, files, groups), {kind + ':' + source: ['test_before']})
                path.write_text(body.replace('test_before', 'test_after'))
                with self.assertRaises(DeclarationMismatch) as caught:
                    discover_units(self.root, files, groups)
                self.assertEqual(error_fields(caught.exception),
                                 dict(reason='unreviewed_declarations', source=source,
                                      declared_count=1, declared_sha256=signature(['test_after'])))
                path.unlink()
                path.symlink_to(self.root / '.gitignore')
                with self.assertRaisesRegex(SmokeError, '^unreviewed_or_missing_path$'):
                    discover_units(self.root, files, groups)

    def test_inventory_drift_identifies_source_without_revealing_ids_or_pin(self):
        from verify import failure_report

        source = 'scripts/qualification/full/test_recover.py'
        ids = python_ids(ROOT / source)
        renamed = sorted([*ids[1:], 'RecoveryTests.test_replacement'])
        for actual, pin in [(renamed, [len(ids), signature(ids)]),
                            (ids, [float(len(ids)), signature(ids)]),
                            (ids, [len(ids), '<redacted>']),
                            (ids[:1], [True, signature(ids[:1])])]:
            with self.subTest(count=len(actual), kind=type(pin[0])):
                with self.assertRaisesRegex(SmokeError, '^unreviewed_declarations$') as caught:
                    check_declarations(source, actual, pin)
                expected = dict(reason='unreviewed_declarations', source=source,
                                declared_count=len(actual), declared_sha256=signature(actual))
                ledger = Ledger()
                ledger.fail('infrastructure', caught.exception)
                self.assertEqual(ledger.errors, [dict(shard='infrastructure', case_id=None, **expected)])
                self.assertEqual(failure_report(self.sha, caught.exception),
                                 dict(verification='failed', sha=self.sha, scope='infrastructure',
                                      release_evidence=False, check_line=None, **expected))

    def test_malformed_inventory_pin_is_a_declaration_mismatch(self):
        source = 'scripts/qualification/full/test_recover.py'
        ids = python_ids(ROOT / source)
        digest = signature(ids)
        for pin in ([], [len(ids)], 1, None, {}, [len(ids), None],
                    [0, digest], [len(ids), 1], [len(ids), digest, '<redacted>']):
            with self.subTest(pin_type=type(pin).__name__):
                with self.assertRaises(DeclarationMismatch) as caught:
                    check_declarations(source, ids, pin)
                self.assertEqual(error_fields(caught.exception),
                                 dict(reason='unreviewed_declarations', source=source,
                                      declared_count=len(ids), declared_sha256=digest))

    def test_case_pins_require_exact_keys_integer_counts_and_ordered_ids(self):
        cases = {'one': ['a'], 'two': ['b', 'a']}
        pins = {k: [len(ids), signature(ids)] for k, ids in cases.items()}
        reason = 'unreviewed_matrix_cases'
        check_case_pins(cases, pins, reason)
        for invalid, expected in [({}, {}), (None, pins), (dict(cases, one=None), pins)]:
            with self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
                check_case_pins(invalid, expected, reason)
        for ids in ([], [''], [1], [[]], ['same', 'same']):
            with self.subTest(ids=ids), self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
                check_case_pins({'one': ids}, {'one': [len(ids), signature(ids)]}, reason)
        for invalid in (None, [], {'one': pins['one']}, dict(pins, extra=pins['one']),
                        dict(pins, one=[True, signature(['a'])]),
                        dict(pins, two=[2.0, signature(cases['two'])]),
                        dict(pins, two=[2, signature(sorted(cases['two']))])):
            with self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
                check_case_pins(cases, invalid, reason)

    def test_static_scenario_inventory_rejects_stale_or_malformed_pins(self):
        review = read_inventory(ROOT)
        for group in ('interop_checks', 'matrix_cases'):
            pins = review[group]
            first, *rest = pins
            count, digest = pins[first]
            for invalid in (None, {}, {key: pins[key] for key in rest}, dict(pins, extra=pins[first]),
                            {**pins, first: [float(count), digest]}, {**pins, first: [True, digest]},
                            {**pins, first: [count, digest[:-1]]}, {**pins, first: [count, 'x' * 64]}):
                with self.subTest(group=group), self.assertRaisesRegex(SmokeError, '^unreviewed_' + group + '$'):
                    check_scenario_inventory(ROOT, {**review, group: invalid})
        review['interop_checks']['daemon'][1] = '0' * 64
        with self.assertRaisesRegex(SmokeError, '^unreviewed_interop_checks$'):
            check_scenario_inventory(ROOT, review)

    def test_static_scenario_inventory_requires_matrix_source_pins(self):
        review = read_inventory(ROOT)
        sources = review.pop('matrix_sources')
        with self.assertRaisesRegex(SmokeError, '^matrix_source_drift$'):
            check_scenario_inventory(ROOT, review)
        first, *rest = sources
        for label, invalid in [('null', None), ('list', []), ('empty', {}),
                               ('omitted', {k: sources[k] for k in rest}),
                               ('extra', dict(sources, extra=sources[first]))]:
            with self.subTest(group=label), self.assertRaisesRegex(SmokeError, '^matrix_source_drift$'):
                check_scenario_inventory(ROOT, dict(review, matrix_sources=invalid))
        for digest in (None, 1, '0' * 63, 'A' * 64, 'x' * 64):
            with self.subTest(digest=digest), self.assertRaisesRegex(SmokeError, '^matrix_source_drift$'):
                check_scenario_inventory(ROOT, dict(review, matrix_sources=sources | {first: digest}))

    def test_matrix_source_files_must_be_present_regular_and_unlinked(self):
        from matrices import source_digest

        source = self.root / 'source.py'
        source.write_bytes(b'fixture')
        self.assertEqual(len(source_digest(self.root, 'source.py')), 64)
        source.unlink()
        for label, path in [('missing', 'source.py'), ('directory', 'source.py')]:
            if label == 'directory':
                (self.root / path).mkdir()
            with self.subTest(source=label), self.assertRaisesRegex(SmokeError, '^matrix_source_drift$'):
                source_digest(self.root, path)
            if label == 'directory':
                (self.root / path).rmdir()
        source.write_bytes(b'fixture')
        linked = self.root / 'linked.py'
        linked.symlink_to(source)
        with self.assertRaisesRegex(SmokeError, '^matrix_source_drift$'):
            source_digest(self.root, 'linked.py')

    def test_matrix_inventory_binds_each_path_to_its_reviewed_count_and_digest(self):
        from matrices import IO
        from provider_evidence import W22, W23

        review = read_inventory(ROOT)
        pins = review['matrix_cases']
        check_scenario_inventory(ROOT, dict(review, matrix_cases=dict(reversed(pins.items()))))
        count, digest = pins[IO]
        self.assertEqual(pins[W22][0], pins[W23][0])
        self.assertNotEqual(pins[W22][1], pins[W23][1])
        for change, replacement in [
                ('count', {IO: [count + 1, digest]}),
                ('digest', {IO: [count, '0' * 64]}),
                ('swap', {W22: pins[W23], W23: pins[W22]})]:
            with self.subTest(change=change), self.assertRaisesRegex(SmokeError, '^unreviewed_matrix_cases$'):
                check_scenario_inventory(ROOT, dict(review, matrix_cases=pins | replacement))
        review.pop('matrix_cases_sha256')
        for invalid in (review, dict(review, matrix_cases_sha256='0' * 64)):
            with self.assertRaisesRegex(SmokeError, '^unreviewed_matrix_cases$'):
                check_scenario_inventory(ROOT, invalid)

    def test_static_scenario_inventory_checks_variants_even_with_matching_digest(self):
        review = read_inventory(ROOT)
        matrix = review['groups']['scenarios']
        path = 'scripts/io_recovery/verify.py'
        variant, = matrix[path]
        with self.assertRaisesRegex(SmokeError, '^unreviewed_scenario_matrix$'):
            check_scenario_inventory(ROOT, dict(review, matrix_sha256=None))
        for variants, reason in [([], 'missing_matrix'), ([None], 'invalid_scenario'),
                                 ([dict(variant, id=[])], 'invalid_scenario'),
                                 ([dict(variant, args=[None])], 'invalid_scenario'),
                                 ([dict(variant, proof=None)], 'invalid_scenario'),
                                 ([dict(variant, case_ids=[])], 'embedded_case_override'),
                                 ([variant, dict(variant, id='extra')], 'matrix_cases_invalid')]:
            matrix[path] = variants
            with self.subTest(reason=reason), self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
                check_scenario_inventory(ROOT, dict(review, matrix_sha256=signature(matrix)))

    def test_filtered_run_still_checks_the_full_inventory(self):
        result = subprocess.run(
            [sys.executable, '-B', '-m', 'unittest', '-k', 'test_recovery_inventory_matches_unittest',
             'test_recover.py'], cwd=Path(__file__).resolve().parent, text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Ran 1 test in ', result.stderr)

    def test_directory_aliases_and_descendants(self):
        alias = self.parent / 'alias'
        alias.symlink_to(self.old)
        for source in (alias, self.root, self.old / 'launch', self.old / '..' / 'old'):
            with self.subTest(source=source):
                self.rejected('invalid_run_directory', source)

    def test_required_inputs_and_links(self):
        for name in ('sha', 'status.sh', 'run.py', 'launch'):
            with self.subTest(name=name):
                reason = 'missing_launch' if name == 'launch' else 'invalid_run_input'
                path = self.old / name
                saved = path.rename(self.old / 'saved')
                self.rejected(reason)
                path.symlink_to(saved)
                self.rejected(reason)
                path.unlink()
                saved.rename(path)

    def test_empty_and_special_launchers(self):
        (self.old / 'launch/fish').unlink()
        nested = self.old / 'launch/nested'
        nested.mkdir()
        self.rejected('invalid_launcher')
        os.mkfifo(nested / 'pipe')
        self.rejected('invalid_launcher')

    def test_requires_exact_clean_revision(self):
        for value in (self.sha[:12], self.sha + '\n\n', ' ' + self.sha, '0' * 40):
            (self.old / 'sha').write_text(value)
            self.rejected('sha_mismatch')
        (self.old / 'sha').write_text(self.sha)
        (self.root / 'untracked').touch()
        self.rejected('dirty_tree')

    def test_copy_error_only_removes_partial_run(self):
        first = fresh_run(self.old, root=self.root)
        with patch('recover.shutil.copytree', side_effect=OSError), self.assertRaises(OSError):
            fresh_run(self.old, root=self.root)
        self.assertEqual(set(self.parent.iterdir()), {self.old, first})
        for directory in (self.old, first):
            self.assertEqual((directory / 'sha').read_text(), self.sha)

    def test_status_markers_and_interrupted_steps(self):
        (self.old / 'verify.pid').write_text(str(os.getpid()) + '\n')
        self.rejected('run_active')
        (self.old / 'verify.pid').unlink()
        (self.old / 'package.exit').write_text('finished\n')
        self.rejected('invalid_exit_code')
        (self.old / 'package.exit').unlink()
        (self.old / 'verify.pid').write_text('999999999\n')
        self.assertEqual(inspect_status(self.old), {})
        interrupted = fresh_run(self.old, root=self.root)
        self.assertFalse((interrupted / 'verify.pid').exists())
        (self.old / 'verify.pid').write_text(str(os.getpid()) + '\n')
        (self.old / 'verify.exit').write_text('130\n')
        completed = fresh_run(self.old, root=self.root)
        self.assertFalse((completed / 'verify.pid').exists())
        (self.old / 'package.exit').write_text('0\n')
        final = self.old / 'final'
        final.mkdir()
        (final / 'package.exit').symlink_to('../package.exit')
        self.assertEqual(inspect_status(self.old),
                         {'final/package.exit': 0, 'package.exit': 0, 'verify.exit': 130})
        outside = self.root / 'outside.exit'
        outside.write_text('0\n')
        (final / 'outside.exit').symlink_to(outside)
        self.rejected('invalid_status_marker')

    def test_diagnostic_exits_cannot_fill_missing_steps_through_links(self):
        retry = self.old / 'diagnostic-retry'
        retry.mkdir()
        (retry / 'full.exit').write_text('0\n')
        final = self.old / 'final'
        for link, target in [(final, 'diagnostic-retry'),
                             (final / 'full.exit', '../diagnostic-retry/full.exit'),
                             (final / 'package.exit', '../diagnostic-retry/full.exit'),
                             (self.old / 'package.exit', 'diagnostic-retry/full.exit')]:
            with self.subTest(link=link.name):
                link.parent.mkdir(exist_ok=True)
                link.symlink_to(target)
                self.rejected('invalid_status_marker')
                with self.assertRaisesRegex(SmokeError, '^invalid_status_marker$'):
                    run_status(self.old, root=self.root)
                link.unlink()
        status = run_status(self.old, root=self.root)
        self.assertEqual(status['step_exits'], {'diagnostic-retry/full.exit': 0})
        self.assertIn('final/full.exit', status['missing_exits'])
        self.assertIn('package.exit', status['missing_exits'])

    def test_build_exit_does_not_finish_the_package_driver(self):
        (self.old / 'package.pid').write_text(f'{os.getpid()}\n')
        (self.old / 'package.exit').write_text('0\n')
        self.rejected('run_active')
        final = self.old / 'final'
        final.mkdir()
        (final / 'full.exit').write_text('1\n')
        self.rejected('run_active')
        (self.old / 'package.driver.exit').write_text('1\n')
        self.assertEqual(inspect_status(self.old),
                         {'package.exit': 0, 'final/full.exit': 1, 'package.driver.exit': 1})
        new = fresh_run(self.old, root=self.root)
        self.assertFalse(list(new.rglob('*.exit')))
        self.assertFalse(list(new.rglob('*.pid')))

    def test_interrupted_full_does_not_inherit_build_success(self):
        (self.old / 'package.exit').write_text('0\n')
        (self.old / 'package.pid').write_text('999999999\n')
        self.assertEqual(inspect_status(self.old), {'package.exit': 0})
        new = fresh_run(self.old, root=self.root)
        self.assertFalse((new / 'package.exit').exists())
        self.assertFalse((new / 'final/full.exit').exists())

    def test_status_keeps_failures_while_other_drivers_run(self):
        (self.old / 'final').mkdir()
        (self.old / 'final/full.json').write_text('{"complete":false,"ok":false}')
        for name in ('package', 'package.driver', 'compare.driver'):
            (self.old / (name + '.pid')).write_text(str(os.getpid()))
        (self.old / 'post.driver.pid').write_text('999999999')
        (self.old / 'package.exit').write_text('0')
        (self.old / 'verify.exit').write_text('1')
        (self.old / 'verify.driver.exit').write_text('1')
        (self.old / 'final/manifest.exit').write_text('0')
        status = run_status(self.old, root=self.root)
        self.assertEqual(status['sha'], self.sha)
        self.assertEqual(status['scope'], 'diagnostic')
        self.assertFalse(status['release_evidence'])
        self.assertEqual(status['exits'], {'package.exit': 0, 'verify.exit': 1,
                                           'verify.driver.exit': 1, 'final/manifest.exit': 0})
        self.assertEqual(status['active'], ['compare.driver', 'package.driver'])
        self.assertEqual(status['interrupted'], ['post.driver'])
        self.assertIn('final/full.exit', status['missing_exits'])
        self.assertIn('package.driver.exit', status['missing_exits'])
        self.assertEqual(set(self.parent.iterdir()), {self.old})
        self.rejected('run_active')

    def test_status_rejects_foreign_revision_and_bad_markers(self):
        (self.old / 'sha').write_text('0' * 40)
        with self.assertRaisesRegex(SmokeError, '^sha_mismatch$'):
            run_status(self.old, root=self.root)
        (self.old / 'sha').write_text(self.sha)
        for name, value, reason in [('post.driver.pid', '2147483648', 'invalid_pid'),
                                    ('verify.driver.exit', '1\n0', 'invalid_exit_code')]:
            with self.subTest(name=name), self.assertRaisesRegex(SmokeError, '^' + reason + '$'):
                (self.old / name).write_text(value)
                run_status(self.old, root=self.root)
            (self.old / name).unlink()

    def test_driver_codes_are_compared_to_the_step_that_returned(self):
        (self.old / 'final').mkdir()
        (self.old / 'verify.exit').write_text('1')
        (self.old / 'verify.driver.exit').write_text('0')
        (self.old / 'package.driver.exit').write_text('1')
        for build, full, balance, conflict in [
                (1, None, None, None), (2, None, None, 'package.exit'),
                (0, None, None, None), (0, 1, 0, None), (0, 0, 0, 'final/full.exit'),
                (0, 1, 2, 'final/balance.exit'), (0, 0, 1, None)]:
            with self.subTest(build=build, full=full, balance=balance):
                for path, code in [('package', build), ('final/full', full), ('final/balance', balance)]:
                    if code is not None:
                        (self.old / (path + '.exit')).write_text(str(code))
                status = run_status(self.old, root=self.root)
                expected = {'verify.driver.exit': 'verify.exit'}
                if conflict:
                    expected['package.driver.exit'] = conflict
                self.assertEqual(status['conflicting_exits'], expected)

    def test_status_separates_driver_and_step_exits(self):
        final = self.old / 'final'
        final.mkdir()
        records = {
            'package.exit': '0',
            'package.driver.exit': '8',
            'verify.exit': '2',
            'verify.driver.exit': '2',
            'post.exit': '3',
            'post.driver.exit': '3',
            'final/full.exit': '7',
            'final/balance.exit': '0',
            'final/manifest.exit': '0',
            'final/reconcile.exit': '1',
            'compare.driver.exit': '1',
            'diagnostic-retry/controls.exit': '0',
        }
        for name, value in records.items():
            path = self.old / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(value)

        status = run_status(self.old, root=self.root)
        self.assertEqual(status['driver_exits'], {
            'package.driver.exit': 8,
            'verify.driver.exit': 2,
            'compare.driver.exit': 1,
            'post.driver.exit': 3,
        })
        self.assertEqual(status['returning_steps'], {
            'package': 'final/full.exit',
            'verify': 'verify.exit',
            'compare': 'final/reconcile.exit',
            'post': 'post.exit',
        })
        self.assertEqual(status['step_exits']['diagnostic-retry/controls.exit'], 0)
        self.assertEqual(status['step_exits']['final/balance.exit'], 0)
        self.assertEqual(status['conflicting_exits'], {
            'package.driver.exit': 'final/full.exit',
        })

    def cli(self, *args):
        script = Path(__file__).with_name('recover.py').resolve()
        return subprocess.run([sys.executable, '-B', script, *args], cwd=self.root,
                              text=True, capture_output=True, timeout=10,
                              env=dict(os.environ, GITHUB_ACTIONS='true', GITHUB_RUN_ID='123',
                                       GITHUB_RUN_ATTEMPT='2'))

    def test_cli_recovery_uses_the_current_checkout_root(self):
        result = self.cli('target/check/old')
        self.assertEqual(result.returncode, 0, result.stderr)
        run = self.root / result.stdout.strip()
        self.assertEqual(run.parent, self.parent)
        self.assertTrue((run / 'sha').is_file())
        self.assertFalse(list(run.rglob('*.exit')))
        self.assertFalse(list(run.rglob('*.pid')))

    def test_start_requires_all_scripts_and_excludes_status(self):
        for name in ('driver.sh', 'compare.sh'):
            (self.old / name).write_text('exit 9\n')
        result = self.cli('--start', 'target/check/old')
        self.assertEqual((result.returncode, result.stdout, result.stderr), (1, '', 'missing_driver\n'))
        (self.old / 'post.sh').write_text('exit 9\n')
        self.assertEqual(self.cli('--start', '--status', 'target/check/old').returncode, 2)
        (self.old / 'compare.driver.pid').write_text(str(os.getpid()))
        self.assertEqual(self.cli('--start', 'target/check/old').stderr, 'run_active\n')
        self.assertEqual(set(self.parent.iterdir()), {self.old})

    def test_start_checks_live_siblings_even_after_package_and_full_exit(self):
        for name in ('driver.sh', 'compare.sh', 'post.sh'):
            (self.old / name).write_text('exit 9\n')
        live = fresh_run(self.old, root=self.root)
        (live / 'sha').write_text(self.sha + '\n')
        (live / 'package.pid').write_text(str(os.getpid()))
        (live / 'package.exit').write_text('0')
        (live / 'final/full.exit').write_text('1')
        query = self.cli('--status', live.relative_to(self.root))
        self.assertEqual(json.loads(query.stdout)['active'], ['package.driver'])
        result = self.cli('--start', 'target/check/old')
        self.assertEqual((result.returncode, result.stdout, result.stderr), (1, '', 'run_active\n'))
        self.assertEqual(set(self.parent.iterdir()), {self.old, live})

    def test_start_rejects_another_launcher_before_pid_registration(self):
        for name in ('driver.sh', 'compare.sh', 'post.sh'):
            (self.old / name).write_text('exit 9\n')
        lock = os.open(self.parent, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_EX)
        result = self.cli('--start', 'target/check/old')
        self.assertEqual((result.returncode, result.stdout, result.stderr), (1, '', 'run_active\n'))
        self.assertEqual(set(self.parent.iterdir()), {self.old})
        self.assertEqual(self.cli('--status', 'target/check/old').returncode, 0)
        self.assertEqual(self.cli('target/check/old').returncode, 0)

    def start_post_wait(self, run):
        # Keep the helper as the direct child so cleanup also works on failure.
        process = subprocess.Popen(
            ['bash', '-c', 'exec ' + _WAIT_FOR_PACKAGE, str(run / 'post.driver'), str(run / 'post.sh')],
            cwd=self.root)
        self.addCleanup(process.wait, timeout=5)
        self.addCleanup(process.kill)
        return process

    def assert_waiting(self, process):
        with self.assertRaises(subprocess.TimeoutExpired):
            process.wait(timeout=0.15)

    def test_post_waits_for_late_package_driver_registration(self):
        run = self.old
        process = self.start_post_wait(run)
        self.assert_waiting(process)
        (run / 'package.driver.pid').write_text(f'{os.getpid()}\n')
        self.assert_waiting(process)
        (run / 'package.pid').write_text(f'{os.getpid()}\n')
        self.assertEqual(process.wait(timeout=5), 0)

    def test_post_waits_for_package_driver_exit_after_pid_dies(self):
        run = self.old
        with subprocess.Popen(['true']) as driver:
            (run / 'package.driver.pid').write_text(f'{driver.pid}\n')
        process = self.start_post_wait(run)
        self.assert_waiting(process)
        (run / 'package.driver.exit').write_text('23\n')
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertFalse((run / 'package.pid').exists())

    def test_post_does_not_follow_replaced_package_pid(self):
        run = self.old
        (run / 'package.driver.pid').write_text(f'{os.getpid()}\n')
        pid = run / 'package.pid'
        pending = run / 'pending'
        pid.write_bytes(b'0\n')
        process = self.start_post_wait(run)
        self.assert_waiting(process)
        # Neither published inode is a valid signal, even during replacement.
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            pending.symlink_to('package.driver.pid')
            pending.replace(pid)
            pending.write_bytes(b'0\n')
            pending.replace(pid)
            time.sleep(0.0005)
        os.mkfifo(pending)
        pending.replace(pid)
        self.rejected('invalid_status_marker')
        self.assert_waiting(process)
        (run / 'package.driver.exit').write_text('0\n')
        self.assertEqual(process.wait(timeout=5), 0)

    def test_status_and_post_require_the_same_package_markers(self):
        run = self.old
        (run / 'package.driver.pid').write_text(f'{os.getpid()}\n')
        process = self.start_post_wait(run)
        for name, reason, invalid in [
                ('package.pid', 'invalid_pid', (b' 1', b'01', b'1\r\n', b'2147483648')),
                ('package.driver.exit', 'invalid_exit_code',
                 (b'00', b'-1', b'256', b'0\n\n', b'0\r\n', b'0\x00', b'0' * 100))]:
            marker = run / name
            for value in invalid:
                with self.subTest(name=name, value=value):
                    marker.write_bytes(value)
                    self.rejected(reason)
                    self.assert_waiting(process)
            marker.unlink()
            marker.symlink_to('package.driver.pid')
            self.rejected('invalid_status_marker')
            self.assert_waiting(process)
            marker.unlink()
        self.rejected('run_active')
        (run / 'package.driver.exit').write_bytes(b'255')
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertEqual(inspect_status(run), {'package.driver.exit': 255})

    def test_post_ignores_invalid_markers_until_driver_exit_is_published(self):
        run = self.old
        (run / 'package.exit').write_text('0\n')
        pending = run / 'package.driver.exit.tmp'
        pending.write_text('0\n')
        process = self.start_post_wait(run)
        for pid, code in [('', ''), ('0', 'pending'), ('2147483648', '1\n0'),
                          ('12\n34', '256'), ('12\x00', '-1')]:
            with self.subTest(pid=pid, code=code):
                (run / 'package.pid').write_text(pid)
                (run / 'package.driver.exit').write_text(code)
                self.assert_waiting(process)
        pending.replace(run / 'package.driver.exit')
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertFalse((run / 'post.exit').exists())

    def test_post_ignores_directory_and_link_until_package_registration(self):
        run = self.old
        pid = run / 'package.pid'
        pid.mkdir()
        outside = self.root / 'outside.exit'
        outside.write_text('0\n')
        (run / 'package.driver.exit').symlink_to(outside)
        process = self.start_post_wait(run)
        self.assert_waiting(process)
        pid.rmdir()
        pid.write_text(str(os.getpid()))
        self.assertEqual(process.wait(timeout=5), 0)

    def test_cli_starts_independent_drivers_and_reports_direct_exits(self):
        common = r'''
set -eu
d=${0%/*}
test "$PWD" = "$(git rev-parse --show-toplevel)"
test -z "${GITHUB_ACTIONS-}${GITHUB_RUN_ID-}${GITHUB_RUN_ATTEMPT-}"
ps -o sid= -p "$$"
for i in {1..300}; do
    test ! -f "$d/release" || break
    sleep 0.05
done
test -f "$d/release"
'''
        (self.old / 'driver.sh').write_text(common + r'''
case "$1" in
  package)
    sleep 0.2
    echo $$ > "$d/package.pid"
    echo 0 > "$d/package.exit"
    echo 7 > "$d/final/full.exit"
    echo 0 > "$d/final/balance.exit"
    exit 7 ;;
  verify) echo 2 > "$d/verify.exit"; exit 2 ;;
  *) exit 99 ;;
esac
''')
        (self.old / 'compare.sh').write_text(common + r'''
test "$#" = 0
for step in manifest native-ids review compare-ids; do echo 0 > "$d/final/$step.exit"; done
echo 0 > "$d/final/reconcile.exit"
''')
        (self.old / 'post.sh').write_text(common + r'''
test "$#" = 0 && test -s "$d/package.pid" || exit 98
echo 3 > "$d/post.exit"
exit 3
''')
        (self.old / 'package.driver.exit').write_text('99')
        foreign = fresh_run(self.old, root=self.root)
        (foreign / 'sha').write_text('0' * 40)
        (foreign / 'verify.driver.pid').write_text(str(os.getpid()))
        finished = fresh_run(self.old, root=self.root)
        (finished / 'verify.driver.pid').write_text(str(os.getpid()))
        (finished / 'verify.driver.exit').write_text('1')
        # Adopt the detached sessions so the suite can reap even nonzero exits.
        subreaper(True)
        self.addCleanup(subreaper, False)
        result = self.cli('--start', 'target/check/old')
        self.assertEqual(result.returncode, 0, result.stderr)
        run = self.root / result.stdout.strip()
        self.assertNotEqual(run, self.old)
        # Hold even the fast drivers until the launcher exits and this
        # process adopts them. A second start from the old input must fail.
        try:
            retry = self.cli('--start', 'target/check/old')
            self.assertEqual((retry.returncode, retry.stdout, retry.stderr), (1, '', 'run_active\n'))
        finally:
            (run / 'release').touch()
        expected = {'package': 7, 'verify': 2, 'compare': 0, 'post': 3}
        observed = {}
        deadline = time.monotonic() + 10
        for name in expected:
            pid = int((run / f'{name}.driver.pid').read_text())
            while True:
                done, code = os.waitpid(pid, os.WNOHANG)
                if done:
                    break
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            observed[name] = os.waitstatus_to_exitcode(code)
            self.assertEqual(int((run / f'{name}.driver.log').read_text()), pid)
        self.assertEqual(observed, expected)
        query = self.cli('--status', run.relative_to(self.root))
        self.assertEqual(query.returncode, 0, query.stderr)
        status = json.loads(query.stdout)
        self.assertEqual(status['driver_exits'], {k + '.driver.exit': v for k, v in expected.items()})
        self.assertEqual(status['step_exits']['package.exit'], 0)
        self.assertEqual(status['returning_steps']['package'], 'final/full.exit')
        for name, step in status['returning_steps'].items():
            self.assertEqual(status['step_exits'][step], observed[name])
        for key in ('active', 'interrupted', 'missing_exits', 'conflicting_exits', 'release_evidence'):
            self.assertFalse(status[key], key)
        self.assertEqual((self.old / 'package.driver.exit').read_text(), '99')
        self.assertEqual(set(self.parent.iterdir()), {self.old, foreign, finished, run})

    def test_verify_failure_identifies_the_check_without_a_traceback(self):
        import verify

        sha = '0' * 40
        try:
            verify.run_checks(sha)
        except SmokeError as error:
            report = verify.failure_report(sha, error)
        else:
            self.fail('wrong revision accepted')
        line = report.pop('check_line')
        self.assertEqual(Path(verify.__file__).read_text().splitlines()[line - 1].strip(), 'pristine(ROOT, sha)')
        self.assertEqual(report, dict(verification='failed', sha=sha, scope='infrastructure',
                                      release_evidence=False, reason='sha_mismatch'))


if __name__ == '__main__':
    unittest.main()
