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


class CandidateRegressions(unittest.TestCase):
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
        # Only the ten new CLI registrations distinguish this replay's inventory.
        # All 741 original witnesses, including the 59 failures, must still agree.
        inventory = report['inventory']
        missing = inventory['node_paths_absent_from_candidate']
        self.assertTrue(set(TERMINAL_PATHS).isdisjoint(missing))
        self.assertEqual(inventory['candidate_cli_count'], 53)
        old = dict(inventory, candidate_cli_count=43,
                   node_paths_absent_from_candidate=sorted([*missing, *TERMINAL_PATHS]))
        historical = audit.baseline()['profiles'][review.VERSION]['live']['extensions']
        ledger.verify(historical, dict(observed, inventory=ledger.digest(old)))
        for version in review.VERSIONS:
            items, _ = candidates(version)
            test_recount.check_rust_regressions(version, items, report['results'])
