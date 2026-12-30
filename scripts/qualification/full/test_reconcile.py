"""Offline RP-13C counterexamples. These two leaf readers are NOT full discovery."""

import ast
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

if __package__:
    from .reconcile import CoverageError, Observation, reconcile
else:
    from reconcile import CoverageError, Observation, reconcile


ROOT = Path(__file__).resolve().parents[3]
PYTHON = ROOT / 'scripts/metrics_series/test_series.py'
NODE = ROOT / 'scripts/sdk_trees/compare.test.mjs'


class OfflineTests(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory(dir=ROOT)
        self.addCleanup(home.cleanup)
        self.home = Path(home.name)
        self.env = {'HOME': str(self.home), 'PASEO_HOME': str(self.home / '.paseo'),
                    'TMPDIR': str(self.home), 'LANG': 'C.UTF-8', 'PATH': '/usr/bin:/bin'}

    def child(self, *args):
        return subprocess.run(args, env=self.env, cwd=self.home, timeout=20, text=True,
                              stdin=subprocess.DEVNULL, capture_output=True)

    def python_leaf(self, path, *filters):
        tree = ast.parse(path.read_bytes())
        ids = tuple(f'{path.stem}.{cls.name}.{fn.name}' for cls in tree.body
                    if isinstance(cls, ast.ClassDef) for fn in cls.body
                    if isinstance(fn, ast.FunctionDef) and fn.name.startswith('test_'))
        result = self.child(sys.executable, '-IB', '-m', 'unittest', 'discover', '-v',
                            '-s', path.parent, '-p', path.name, *filters)
        total, = re.findall(r'^Ran (\d+) tests? in ', result.stderr, re.M)
        events = re.findall(r'^test_\w+ \(([\w.]+)\) \.\.\. (.+)$', result.stderr, re.M)
        rows = tuple((key, 'passed' if status == 'ok' else 'failed') for key, status in events)
        return ids, Observation('python', result.returncode, int(total), rows)

    def node_leaf(self, path):
        # Only our flat fixtures with single-line titles, not a general TAP reader.
        node = shutil.which('node')
        self.assertIsNotNone(node)
        result = self.child(node, '--test', '--test-reporter=tap', path)
        total, = re.findall(r'^# tests (\d+)$', result.stdout, re.M)
        events = re.findall(r'^ok \d+ - (.+?)(?: # (SKIP|TODO)\b.*)?$', result.stdout, re.M)
        statuses = {'': 'passed', 'SKIP': 'skipped', 'TODO': 'todo'}
        rows = tuple((name, statuses[directive]) for name, directive in events)
        return Observation('node', result.returncode, int(total), rows)

    def node_report(self, source):
        from discover import node_ids
        from ledger import Ledger
        from runner import node_evidence
        from runtime import supervise

        path = self.home / 'named.test.mjs'
        path.write_text("import test from 'node:test';\n" + source)
        names = node_ids(path)
        reporter = Path(__file__).with_name('reporter.mjs').resolve()
        result = supervise([shutil.which('node'), '--test', '--test-reporter=' + str(reporter), path],
                           cwd=self.home, env=self.env, timeout=20)
        self.assertNotIn(b'PRIVATE_MARKER', result.stdout)
        ledger = Ledger()
        ledger.add('node:probe', names, lambda: node_evidence(result))
        report = {}
        ledger.execute(report)
        self.assertNotIn('PRIVATE_MARKER', json.dumps(report))
        row, = report['shards']
        self.assertEqual((row['exit_code'], row['events'], row['executed']), (0, len(names), len(names)))
        return report

    def test_node_empty_directives_do_not_pass(self):
        for directive in ('skip', 'todo'):
            with self.subTest(directive=directive):
                report = self.node_report(f"test('real', t => t.{directive}(''));")
                self.assertFalse(report['ok'])
                self.assertEqual((report['passed'], report['skipped'], report['failed']), (0, 1, 0))
                self.assertEqual(report['errors'], [dict(shard='node:probe', reason='not_passed',
                                                         case_id='node:probe#real')])

    def test_node_named_unsupported_does_not_pass(self):
        for body in ["console.log('unsupported PRIVATE_MARKER')",
                     "console.error('NOT SUPPORTED: PRIVATE_MARKER')",
                     "process.stdout.write('unsup'); process.stdout.write('ported')",
                     "console.log(JSON.stringify({verdict:'unsupported', detail:'PRIVATE_MARKER'}))",
                     "t.diagnostic('unsupported PRIVATE_MARKER')",
                     "t.diagnostic('context\\nNOT SUPPORTED: PRIVATE_MARKER\\nend')",
                     "t.diagnostic(JSON.stringify({status:'unsupported', detail:'PRIVATE_MARKER'}))"]:
            with self.subTest(body=body):
                report = self.node_report("test('real', t => { " + body + " });")
                self.assertFalse(report['ok'])
                self.assertEqual((report['passed'], report['skipped'], report['failed']), (0, 0, 1))
                self.assertEqual(report['errors'], [dict(shard='node:probe', reason='node_unsupported',
                                                         case_id='node:probe#real')])

    def test_node_output_is_file_scoped(self):
        first = "test('unsupported is a valid title', () => {});\n"
        for output in ("console.log('unsupported')", "t.diagnostic('unsupported')"):
            with self.subTest(output=output):
                report = self.node_report(first + f"test('other', t => {output});")
                self.assertFalse(report['ok'])
                self.assertEqual(report['errors'], [dict(shard='node:probe', reason='node_unsupported', case_id=None)])
                self.assertEqual((report['passed'], report['failed']), (0, 2))
        report = self.node_report(first + "test('other', t => { process.stdout.write('unsup'); "
                                  "process.stderr.write('ported'); t.diagnostic('ported'); "
                                  "t.diagnostic('unsup'); t.diagnostic('ported'); "
                                  "t.diagnostic('handles unsupported requests'); });")
        self.assertTrue(report['ok'])
        self.assertEqual(report['passed'], 2)

    def test_two_real_shards(self):
        py_ids, py = self.python_leaf(PYTHON)
        titles = tuple(re.findall(r"^test\('([^']+)',", NODE.read_text(), re.M))
        js = self.node_leaf(NODE)
        plan = {'python': py_ids, 'node': titles}
        self.assertEqual(reconcile(plan, [py, js]), len(py_ids) + len(titles))
        with self.assertRaisesRegex(CoverageError, 'missing_shard'):
            reconcile(plan, [py])

    def test_real_node_unsupported_only_passes_the_file(self):
        path = self.home / 'unsupported.test.mjs'
        path.write_text("console.log('unsupported');\n")
        run = self.node_leaf(path)
        self.assertEqual((run.exit_code, run.executed), (0, 1))
        (name, status), = run.outcomes
        self.assertEqual((Path(name).name, status), (path.name, 'passed'))
        with self.assertRaisesRegex(CoverageError, 'unexpected_id'):
            reconcile({'node': ('contract',)}, [run])

    def test_real_node_all_skipped_still_emits_ok(self):
        path = self.home / 'skipped.test.mjs'
        path.write_text("import test from 'node:test';\n"
                        "test('contract', {skip: 'unsupported'}, () => { throw Error('not run'); });\n")
        run = self.node_leaf(path)
        self.assertEqual(run, Observation('node', 0, 1, (('contract', 'skipped'),)))
        with self.assertRaisesRegex(CoverageError, 'not_passed'):
            reconcile({'node': ('contract',)}, [run])

    def test_real_filter_succeeds_but_omits_cases(self):
        ids, partial = self.python_leaf(PYTHON, '-k', 'pinned_budget')
        self.assertEqual((partial.exit_code, partial.executed), (0, 1))
        self.assertGreater(len(ids), partial.executed)
        with self.assertRaisesRegex(CoverageError, 'missing_id') as caught:
            reconcile({'python': ids}, [partial])
        self.assertIn(caught.exception.case_id, set(ids) - set(dict(partial.outcomes)))

    def test_real_load_tests_can_hide_or_repeat_cases(self):
        path = self.home / 'test_inventory.py'
        original = ('import unittest\n'
                    'class Inventory(unittest.TestCase):\n'
                    '    def test_first(self): self.assertEqual(2 + 2, 4)\n')
        path.write_text(original)
        old_ids, baseline = self.python_leaf(path)
        self.assertEqual(reconcile({'python': old_ids}, [baseline]), 1)

        expanded = original + '    def test_added(self): self.assertTrue(1 < 2)\n'
        path.write_text(expanded)
        ids, full = self.python_leaf(path)
        self.assertEqual(reconcile({'python': ids}, [full]), 2)
        with self.assertRaisesRegex(CoverageError, 'unexpected_id'):
            reconcile({'python': old_ids}, [full])

        # Discovery and execution both honor load_tests. The declaration
        # inventory must stay independent, even if the suite size matches.
        for copies, reason in [(1, 'missing_id'), (2, 'duplicate_id')]:
            with self.subTest(copies=copies):
                path.write_text(expanded +
                                'def load_tests(loader, tests, pattern):\n'
                                '    return unittest.TestSuite(Inventory("test_first") '
                                f'for _ in range({copies}))\n')
                declared, actual = self.python_leaf(path)
                self.assertEqual(declared, ids)
                self.assertEqual(actual, Observation('python', 0, copies,
                                                     baseline.outcomes * copies))
                with self.assertRaisesRegex(CoverageError, reason) as caught:
                    reconcile({'python': declared}, [actual])
                self.assertEqual(caught.exception.case_id, ids[1] if copies == 1 else ids[0])

    def test_real_empty_selection(self):
        ids, empty = self.python_leaf(PYTHON, '-k', 'deliberately_no_such_case')
        self.assertEqual((empty.executed, empty.outcomes), (0, ()))
        # Python versions differ on whether discovering zero tests exits nonzero.
        with self.assertRaisesRegex(CoverageError, 'process_exit|invalid_count'):
            reconcile({'python': ids}, [empty])

    def test_real_child_failure(self):
        path = self.home / 'test_negative.py'
        path.write_text('import unittest\nclass Negative(unittest.TestCase):\n'
                        '    def test_red(self): self.fail("private diagnostic")\n')
        ids, failed = self.python_leaf(path)
        self.assertEqual((failed.exit_code, failed.executed), (1, 1))
        with self.assertRaisesRegex(CoverageError, '^process_exit$') as caught:
            reconcile({'python': ids}, [failed])
        self.assertEqual(caught.exception.case_id, 'test_negative.Negative.test_red')


class AccountingTests(unittest.TestCase):
    def test_node_version_lock_rejects_manifest_and_lock_drift(self):
        from runtime import locked_node_version

        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            root = Path(directory)
            lock_dir = root / 'scripts/qualification/full'
            lock_dir.mkdir(parents=True)
            (lock_dir / '.node-version').write_text('26.13.1\n')
            (lock_dir / 'package.json').write_text(json.dumps({
                'name': 'fixtures', 'engines': {'node': '26.13.1'}}))
            (lock_dir / 'package-lock.json').write_text(json.dumps({
                'packages': {'': {'engines': {'node': '26.13.1'}}}}))
            self.assertEqual(locked_node_version(root), '26.13.1')

            (lock_dir / 'package.json').write_text(json.dumps({
                'name': 'fixtures', 'engines': {'node': '26.13.2'}}))
            with self.assertRaisesRegex(Exception, '^node_version_manifest_drift$'):
                locked_node_version(root)

            (lock_dir / 'package.json').write_text(json.dumps({
                'name': 'fixtures', 'engines': {'node': '26.13.1'}}))
            (lock_dir / 'package-lock.json').write_text(json.dumps({
                'packages': {'': {'engines': {'node': '26.13.2'}}}}))
            with self.assertRaisesRegex(Exception, '^node_version_lock_drift$'):
                locked_node_version(root)

    def test_checkpoint_discovery_keeps_registered_denominator(self):
        # A discovery interruption must retain the IDs already registered.  A
        # stale success report must never be able to replace that denominator.
        from ledger import Evidence, Ledger
        from run import checkpoint

        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            output = Path(directory) / 'checkpoint.json'
            ledger = Ledger()
            ledger.add('rust:probe', ['case'], lambda: Evidence(0, 1, [('case', 'passed')]))
            report = dict(ok=False, total=0, passed=0, failed=0, skipped=0, executed=0)

            checkpoint(output, report, ledger, 'discovery', 'rust')

            data = json.loads(output.read_text())
        self.assertFalse(data['ok'])
        self.assertFalse(data['complete'])
        self.assertEqual(data['stage'], 'discovery')
        self.assertEqual(data['total'], 1)
        self.assertEqual(data['passed'], 0)
        self.assertEqual(data['failed'], 1)
        self.assertEqual(data['executed'], 0)
        self.assertEqual(data['planned_shards'], 1)
        self.assertEqual(data['planned_audits'], 0)
        self.assertEqual(data['first_failure'],
                         {'shard': 'infrastructure', 'reason': 'run_incomplete', 'case_id': None})

    def test_invalid_evidence(self):
        good = Observation('a', 0, 1, (('one', 'passed'),))
        plan = {'a': ('one',)}
        for reason, runs in [
            ('invalid_count', [Observation('a', 0, 0, ())]),
            ('count_mismatch', [Observation('a', 0, 2, good.outcomes)]),
            ('unexpected_id', [Observation('a', 0, 1, (('other', 'passed'),))]),
            ('duplicate_id', [Observation('a', 0, 2, good.outcomes * 2)]),
            ('duplicate_shard', [good, good]),
            ('unexpected_shard', [good, Observation('b', 0, 1, good.outcomes)]),
            ('process_exit', [Observation('a', 7, 1, good.outcomes)]),
        ]:
            with self.subTest(reason=reason), self.assertRaisesRegex(CoverageError, reason):
                reconcile(plan, runs)
        for status in ('failed', 'skipped', 'unsupported', 'ignored'):
            with self.subTest(status=status), self.assertRaisesRegex(CoverageError, 'not_passed'):
                reconcile(plan, [Observation('a', 0, 1, (('one', status),))])

    def test_invalid_plan(self):
        for reason, plan in [
            ('empty_plan', {}),
            ('empty_shard', {'a': ()}),
            ('invalid_plan_id', {'a': ('one', 'one')}),
            ('invalid_plan_id', {'a': ('one',), 'b': ('one',)}),
        ]:
            with self.subTest(plan=plan), self.assertRaisesRegex(CoverageError, reason):
                reconcile(plan, [])


if __name__ == '__main__':
    unittest.main()
