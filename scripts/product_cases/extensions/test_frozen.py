"""An exact reviewed difference ledger is never a waiver for unresolved behavior."""
from contextlib import redirect_stdout
from copy import deepcopy
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import audit, ledger, placements, profiles, review
from scripts.product_cases.extensions.test_pending import pending_rows


def check_mutations(test, frozen):
    ledger.guard(frozen, deepcopy(frozen))
    for version in review.VERSIONS:
        for part, surface in (('static','cli'), ('static','default'), ('live','sequence')):
            changed = deepcopy(frozen)
            group = changed['profiles'][version][part]['groups'][surface]
            names = next(group[d] for d in ledger.DIRECTIONS if group.get(d))
            names[-1] = 'unexpected'
            message = f'{version} {part} ledger drift: {surface}'
            with test.subTest(version=version, surface=surface), test.assertRaisesRegex(
                    ValueError, '^' + re.escape(message) + '$'):
                ledger.guard(frozen, changed)
        changed = deepcopy(frozen)
        live = changed['profiles'][version]['live']
        live['sdk_repeat'], live['sdk_events'] = live['sdk_events'], live['sdk_repeat']
        with test.subTest(version=version), test.assertRaisesRegex(ValueError, '^unreviewed ledger drift$'):
            ledger.guard(frozen, changed)


class FrozenAudit(unittest.TestCase):
    def test_historical_execution_and_group_drift(self):
        frozen = audit.baseline()
        check_mutations(self, frozen)
        for version, parts in frozen['profiles'].items():
            live = parts['live']
            ids = [cid for cid, _ in placements.original_plan(version)]
            self.assertEqual(live['placements']['count'], len(ids))
            self.assertEqual(live['placements']['order'], ledger.digest(ids))
            self.assertNotEqual(live['sdk_repeat'], live['sdk_events'])

    def test_historical_pending_is_not_the_current_checklist(self):
        frozen = audit.baseline()
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for value in (None, ledger.PUBLIC_PENDING[version], frozen['profiles'][other]['live']['pending']):
                changed = deepcopy(frozen)
                changed['profiles'][version]['live']['pending'] = value
                with self.subTest(version=version, value=value), self.assertRaisesRegex(
                        ValueError, '^' + re.escape(version) + ' pending obligation drift$'):
                    ledger.guard(frozen, changed)

    def test_matching_old_pending_cannot_certify_modified_ledgers(self):
        frozen = audit.baseline()

        def reject_drift(changed):
            # A changed ledger must fail the archive comparison and cannot
            # claim the archive's pending lists when compared with itself.
            with self.assertRaisesRegex(ValueError, '^unreviewed ledger drift$'):
                ledger.guard(frozen, changed)
            with self.assertRaisesRegex(ValueError, r'^0\.21\.0 pending obligation drift$'):
                ledger.guard(changed, deepcopy(changed))

        with self.subTest(change='workspace digest'):
            changed = deepcopy(frozen)
            changed['inputs']['workspace'] = ledger.digest('another workspace')
            reject_drift(changed)

        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            changed = deepcopy(frozen)
            live = changed['profiles'][version]['live']
            # Keep both pending lists, the original count and the execution order.
            live['host_actions']['evidence'] = frozen['profiles'][other]['live']['host_actions']['evidence']
            with self.subTest(version=version, change='foreign evidence'):
                reject_drift(changed)
            del live['host_actions']
            with self.subTest(version=version, change='missing receipt'):
                reject_drift(changed)

    def test_publish_rejects_historical_replay(self):
        frozen = audit.baseline()
        with (tempfile.TemporaryDirectory(dir=profiles.ROOT) as folder,
              patch.object(audit, 'ROOT', Path(folder)), redirect_stdout(None)):
            with self.assertRaisesRegex(ValueError, r'^0\.21\.0 pending obligation drift$'):
                audit.publish(frozen, dict(blockers=[]))
            # Updating just one checklist leaves the other profile historical.
            # Keep every old receipt so the first profile can also have execution drift.
            for updated, stale in zip(review.VERSIONS, reversed(review.VERSIONS)):
                mixed = deepcopy(frozen)
                mixed['profiles'][updated]['live']['pending'] = ledger.PUBLIC_PENDING[updated]
                with self.subTest(stale=stale), self.assertRaisesRegex(
                        ValueError, '^' + re.escape(stale) + ' pending obligation drift$'):
                    audit.publish(mixed, dict(blockers=[]))

            # Both checklists now match, but the archived executions still follow the old plan.
            refreshed = deepcopy(frozen)
            for version in review.VERSIONS:
                refreshed['profiles'][version]['live']['pending'] = ledger.PUBLIC_PENDING[version]
            with self.assertRaisesRegex(ValueError, '^unreviewed ledger drift$'):
                audit.publish(refreshed, dict(blockers=[]))
            # Comparing identical copies removes the final archive diff as a reason to fail.
            with self.assertRaisesRegex(ValueError, '^unreviewed ledger drift$'):
                ledger.guard(refreshed, deepcopy(refreshed))

    def test_reviewed_inputs_and_execution_order(self):
        static = audit.registrations()
        plans, pending = profiles.profiles()
        ledger.verify(profiles.read(profiles.HERE / 'incidents.json'), pending)
        for version, profile in plans.items():
            ledger.verify(static[version]['plan'], ledger.digest(profile['plan']))
            ledger.verify(static[version]['upstream'], profile['snapshot'])
            self.assertEqual(ledger.digest(pending_rows(profile['plan'])), ledger.PUBLIC_PENDING[version])
            for key, source in (('dual','cases'), ('reference','reference_cases')):
                ids = [row['case_id'] for item in profile['plan'] for row in item.get(source, ())]
                self.assertEqual((len(ids), ledger.digest(ids)), ledger.PUBLIC_ORDERS[version][key])
