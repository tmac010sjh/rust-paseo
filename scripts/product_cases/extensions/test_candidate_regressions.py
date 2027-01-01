"""Single-CLI assertions must remain attached to their reviewed candidates."""
import os
import unittest

from scripts.product_cases.extensions import audit, ledger, profiles, regression, review, test_recount
from scripts.product_cases.extensions.test_placements import TERMINAL_PATHS


NAMES = ('doctor', 'daemon-serve', 'force', 'kill-timeout', 'format-cli', 'version-V')


def candidates(version):
    policy = profiles.read(profiles.HERE / 'decisions.json')
    review.check_decisions(policy)
    items = policy['candidates']
    rows = []
    for name in NAMES:
        item = items[name]
        cid = item['regression']
        item.update(independent=[cid], rust_only_assertion=True)
        if version == review.LEGACY_VERSION:
            item['regression_gap'] = 'legacy-action:' + name
        rows.append(dict(case_id=cid, assertion_ok=True))
    return items, rows


def shared_fields(rows):
    # Keep every field outside the exact rendering and path changes, including
    # failures, RPC order, process outcomes and every original assertion.
    records = []
    for row in rows:
        item = dict(row)
        cid = row['case_id']
        if '.cli.project.rename.' in cid:
            continue
        if row.get('check') == 'help' and row['placement'].split(':')[0] in {
            'host.ls', 'host.add', 'host.update', 'host.inspect', 'host.enable', 'host.disable', 'host.rm',
            'daemon.status', 'daemon.stop', 'agent.ls', 'agent.import', 'agent.logs', 'agent.stop',
            'agent.inspect', 'agent.archive', 'workspace.ls', 'project.create', 'project.ls', 'project.delete',
        }:
            del item['stdout_sha256'], item['control_sha256']
        elif '.cli.project.create.' in cid and cid.endswith('-unexpected-value.r1'):
            del item['case_sha256'], item['stderr_sha256']
        elif '.cli.project.create.action-' in cid:
            del item['case_sha256']
        elif '.cli.root.format-' in cid:
            del item['stdout_sha256']
        elif '.cli.doctor.' in cid and row['assertion_ok']:
            item.pop('normalized_sha256', None)
            if '.remote-' in cid:
                item.pop('case_sha256')
            del item['stdout_sha256']
        records.append(item)
    return records


class CandidateRegressions(unittest.TestCase):
    def test_quiet_ids_preserve_colliding_rows_and_override_json(self):
        import extension_lists as lists

        rows = lists.fixture('agent')[-1]
        self.assertNotEqual(rows[0]['id'], rows[1]['id'])
        self.assertEqual(lists.render('agent', rows, 'ids'), 'abcdeff\nabcdeff')
        for row in rows:
            self.assertIn(row['id'], lists.render('agent', rows, 'json'))
        cases = [(meta['args'], out) for meta, _, out in lists.cases()
                 if meta['journey'] == 'render-agent-list' and 'quiet' in meta['scenario']]
        expected = (0, lists.sha(b'abcdeff\nabcdeff\n'), lists.sha(b''))
        self.assertEqual(cases, [(['agent', 'ls', '--quiet'], expected),
                                 (['agent', 'ls', '--json', '-q'], expected)])

    def check_previous_quiet_controls(self, stable):
        # Compare the previous full-ID control hashes independently of the
        # live short-ID receipts. This projection is never an execution report.
        import extension_lists as lists

        previous = {r['case_id']: dict(r) for r in stable}
        full = lists.sha(b'abcdeff0-0000-4000-8000-000000000002\n'
                         b'abcdeff0-0000-4000-8000-000000000001\n')
        for meta, calls, outputs in lists.cases():
            if meta['journey'] != 'render-agent-list' or meta['scenario'] not in ('quiet', 'short-quiet'):
                continue
            row = previous[meta['case_id']]
            self.assertIs(row['assertion_ok'], True)
            self.assertEqual(row['stdout_sha256'], lists.sha(b'abcdeff\nabcdeff\n'))
            self.assertEqual(row['case_sha256'], meta.pop('case_sha256'))
            (request, response), = calls
            old_outputs = (outputs[0], full, outputs[2])
            row.update(stdout_sha256=full, case_sha256=lists.digest([meta, request, response, old_outputs]))
        prior = list(previous.values())
        self.assertEqual(ledger.execution(prior)['evidence'],
                         '0dfef9f9769f9c1e118ba237cc6c9bad5520edc514d755d5d1dda1ade5639dc5')
        self.assertEqual(ledger.execution(shared_fields(prior))['evidence'],
                         '17ee52e54cf7f34a5cd44f9ce4b24e70ef7eb321eb067fb4426a575424d97729')

    def test_each_verdict_requires_its_own_receipt_and_legacy_gap(self):
        for version in review.VERSIONS:
            items, rows = candidates(version)
            test_recount.check_rust_regressions(version, items, rows)
            for index, name in enumerate(NAMES):
                row, other = rows[index], rows[index - 1]['case_id']
                for change, receipts in (
                    ('missing', rows[:index] + rows[index + 1:]),
                    ('duplicate', [*rows, row]),
                    ('number', [*rows[:index], dict(row, assertion_ok=1), *rows[index + 1:]]),
                ):
                    with self.subTest(version=version, name=name, change=change), self.assertRaises(ValueError):
                        test_recount.check_rust_regressions(version, items, receipts)
                owner = items[name]
                for change, altered in (
                    ('flip', dict(owner, rust_only_assertion=False)),
                    ('type', dict(owner, rust_only_assertion=1)),
                    ('omit', {k: v for k, v in owner.items() if k != 'rust_only_assertion'}),
                    ('reuse', dict(owner, independent=[other])),
                    ('reassign', dict(owner, independent=[other], regression=other)),
                    ('gap', dict(owner, regression_gap='legacy-action:other')),
                ):
                    with self.subTest(version=version, name=name, change=change), self.assertRaises(ValueError):
                        test_recount.check_rust_regressions(version, {**items, name: altered}, rows)

    def test_failed_assertion_stays_false_and_cannot_be_reused(self):
        for version in review.VERSIONS:
            items, rows = candidates(version)
            rows[0]['assertion_ok'] = False
            with self.assertRaises(ValueError):
                test_recount.check_rust_regressions(version, items, rows)
            items['doctor']['rust_only_assertion'] = False
            test_recount.check_rust_regressions(version, items, rows)
            for patch in (dict(rust_only_assertion=False), dict(independent=items['doctor']['independent']),
                          dict(independent=['rp13b.extensions.cli.root.unknown.r1'])):
                altered = dict(items['mcp-injection'], **patch)
                with self.subTest(version=version, change=patch), self.assertRaises(ValueError):
                    test_recount.check_rust_regressions(version, {**items, 'mcp-injection': altered}, rows)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_reviewed_checks_against_live_rust_receipts(self):
        report = regression.execute(profiles.public_plan(), os.environ['RP13L_TEST_CLI'])
        observed = regression.fingerprint(report)
        ledger.verify(audit.observations()[review.VERSION]['extensions'], observed)
        # Compare all 768 current receipts above, then independently check
        # the original 741 in order against the pre-OpenCode replay.
        inventory = report['inventory']
        added = [*TERMINAL_PATHS, 'project.rename']
        missing = inventory['node_paths_absent_from_candidate']
        self.assertTrue(set(added).isdisjoint(missing))
        self.assertEqual(inventory['candidate_cli_count'], 54)
        prior = [p for p in inventory['additional_global_placements'] if not p.startswith('project.rename:')]
        self.assertEqual(len(prior), 129)
        old = dict(inventory, candidate_cli_count=43, additional_global_placements=prior,
                   node_paths_absent_from_candidate=sorted([*missing, *added]))
        historical = audit.baseline()['profiles'][review.VERSION]['live']['extensions']
        stable = [regression.project(r, report['stop_stderr_sha256']) for r in report['results']]
        self.check_previous_quiet_controls(stable)
        unchanged = ledger.execution(shared_fields(stable))
        self.assertEqual(unchanged['evidence'], '06d4d4e13082fdfd0c9edbc2d12a5f3366f60382a645f0e9f73047b4ae934779')
        self.assertEqual(historical['evidence'], '478b7aa3c9627bd9fa06f94d650b32526500e725a71f99415d1afcc735ac8b53')
        self.assertEqual(historical['count'], 741)
        self.assertEqual(observed['count'] - unchanged['count'], 27)
        self.assertEqual(historical['inventory'], ledger.digest(old))
        for key in ('count', 'order'):
            self.assertEqual(historical[key], unchanged[key])
        for key in ('failed', 'unimplemented'):
            self.assertEqual(historical[key], observed[key])
        for version in review.VERSIONS:
            items, _ = candidates(version)
            test_recount.check_rust_regressions(version, items, report['results'])
