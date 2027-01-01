"""Physical link and unknown destination observations on isolated real peers."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import claims, evidence, journey, profiles, review


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class HostMultiplexing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.samples = {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in review.VERSIONS:
                legacy = version == profiles.LEGACY_VERSION
                folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
                oracle, _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
                profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
                peers = dict(node=journey.side(version, profile), rust=journey.side(version, profile, cli.path))
                cls.samples[version] = evidence.host_multiplexing(version, peers)

    def test_observe_server_close_after_the_outbound_request(self):
        for version, rows in self.samples.items():
            for row in rows:
                with self.subTest(version=version, boot=row['boot']):
                    start = ['in:hosts.route.close.request', 'in:hosts.list.request']
                    end = ['raw:hosts.list.response', 'sdk:hosts.list.response']
                    event = ['raw:hosts.route.closed', 'sdk:hosts.route.closed']
                    self.assertEqual(row['node']['close']['sequence'], start + event + end)
                    self.assertEqual(row['rust']['close']['sequence'], start + end)

    def test_link_does_not_clear_the_registered_route_gap(self):
        for version, rows in self.samples.items():
            with self.subTest(version=version):
                proof = claims.physical_link_boundary(version, dict(host_multiplexing=rows))
                self.assertFalse(proof['witness'])
                self.assertTrue(proof['boundary'])
                self.assertEqual(proof['different'], [r['case_id'] for r in rows])

    def test_altered_fields_are_not_equivalent(self):
        for version, rows in self.samples.items():
            for stage, key, value in [('hello', 'frame', 'unexpected'), ('refusal', 'request_type', 'wrong'),
                                      ('close', 'events', False), ('open', 'extra', True)]:
                changed = deepcopy(rows)
                changed[0]['rust'][stage][key] = value
                with self.subTest(version=version, key=key), self.assertRaises(ValueError):
                    claims.physical_link_boundary(version, dict(host_multiplexing=changed))
