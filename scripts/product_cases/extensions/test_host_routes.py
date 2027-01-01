"""Registered routes and physical links must survive independent review."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import claims, evidence, host_routes, journey, profiles, review, test_recount


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class RegisteredHosts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.local = {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in review.VERSIONS:
                legacy = version == profiles.LEGACY_VERSION
                folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
                oracle, _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
                profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
                peers = dict(node=journey.side(version, profile), rust=journey.side(version, profile, cli.path))
                cls.local[version] = dict(host_multiplexing=evidence.host_multiplexing(version, peers),
                                          host_routes=host_routes.execute(version, profile, cli.path))

    def test_registered_actions_do_not_waive_differences(self):
        for version, local in self.local.items():
            action = claims.multiplexing_boundary(version, local)
            self.assertIs(action['witness'], False)
            registered = action['registered']
            rows = local['host_routes']
            self.assertEqual(registered['case_ids'], [r['case_id'] for r in rows])
            self.assertEqual(registered['opened'], [rows[i]['case_id'] for i in (1, 2, 4, 7)])
            self.assertEqual(registered['different'], [rows[i]['case_id'] for i in (0, 1, 2, 4, 6, 7, 9)])
            self.assertEqual(rows[1]['differences'], ['features', 'hostMultiplexing', 'permissions'])
            self.assertIn('error', rows[9]['differences'])
            self.assertEqual('fields' in rows[0]['differences'], version == '0.18.2')

    def test_independent_recount_on_live_receipts(self):
        for version, local in self.local.items():
            self.assertEqual(test_recount.recount_multiplexing_boundary(version, local),
                             claims.multiplexing_boundary(version, local))
            for change, altered in test_recount.changed_route_receipts(local):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    test_recount.recount_multiplexing_boundary(version, altered)

    def test_route_must_survive_review_with_recomputed_differences(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            local = self.local[version]
            claims.multiplexing_boundary(version, local)
            for change in ('missing', 'link', 'wrong-version', 'wrong-boot', 'dropped', 'order',
                           'stale-response', 'wrong-scope', 'null-bit', 'changed-grants', 'disabled',
                           'wrong-error', 'count-type', 'extra-field', 'skipped-restart'):
                altered = deepcopy(local)
                rows = altered['host_routes']
                if change == 'missing':
                    del altered['host_routes']
                elif change == 'link':
                    altered['host_routes'] = altered['host_multiplexing']
                elif change == 'wrong-version':
                    rows[0] = deepcopy(self.local[other]['host_routes'][0])
                elif change == 'wrong-boot':
                    rows[1]['node']['boot'] = True
                elif change == 'dropped':
                    rows.pop(2)
                elif change == 'order':
                    rows.reverse()
                elif change == 'stale-response':
                    rows[3]['node']['sequence'].append('raw:hosts.route.frame')
                elif change == 'wrong-scope':
                    rows[4]['rust']['scope'] = 'rp13l-B'
                elif change == 'null-bit':
                    rows[1]['rust']['hostMultiplexing'] = None
                elif change == 'changed-grants':
                    rows[2]['rust']['permissions'].append('daemon.manage')
                elif change == 'disabled':
                    rows[-2]['node']['code'] = 'host_unknown'
                elif change == 'wrong-error':
                    rows[-2]['rust']['error'] = rows[-2]['node']['error']
                elif change == 'count-type':
                    rows[-1]['rust']['count'] = False
                elif change == 'extra-field':
                    rows[0]['rust']['fields'].append('unexpected')
                else:
                    rows[6:] = []
                for row in rows:
                    row['differences'] = evidence.delta(row['node'], row['rust'])
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    claims.multiplexing_boundary(version, altered)
