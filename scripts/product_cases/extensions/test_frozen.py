"""An exact reviewed difference ledger is never a waiver for unresolved behavior."""
from copy import deepcopy
import re
import unittest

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
    def test_reviewed_inputs_and_execution_order(self):
        frozen = audit.baseline()
        check_mutations(self, frozen)
        ledger.verify(frozen['inputs'], ledger.inputs())
        static, local = audit.registrations(), audit.observations()
        plans, pending = profiles.profiles()
        ledger.verify(profiles.read(profiles.HERE / 'incidents.json'), pending)
        for version, profile in plans.items():
            parts = frozen['profiles'][version]
            live = parts['live']
            ledger.verify(parts['static'], static[version])
            ledger.verify(static[version]['plan'], ledger.digest(profile['plan']))
            ledger.verify(static[version]['upstream'], profile['snapshot'])
            ledger.verify(local[version], {k:live[k] for k in local[version]})
            self.assertEqual(live['pending'], ledger.digest(pending_rows(profile['plan'])))
            for key, source in (('dual','cases'), ('reference','reference_cases')):
                ids = [row['case_id'] for item in profile['plan'] for row in item.get(source, ())]
                self.assertEqual(live[key]['count'], len(ids))
                self.assertEqual(live[key]['order'], ledger.digest(ids))
            placements.verify(version, dict(execution=live['placements']))
            self.assertNotEqual(live['sdk_repeat'], live['sdk_events'])
