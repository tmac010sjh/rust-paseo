"""Check independent SDK evidence against each boot and each advertised feature."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import claims, evidence, journey, review
from scripts.product_cases.extensions.profiles import VERSION, LEGACY_VERSION, catalog
import process
import sdk


def field(value):
    return dict(type='boolean' if type(value) is bool else 'number', sha256=catalog.digest(value))


def announcements(version):
    result = []
    for boot in range(1, len(journey.ACTIONS) + 1):
        key = evidence.case_id(version, f'session.{boot}.features')
        shared = {k:field(True) for k in ('connectedClients','projectList','terminalCollection')}
        node = dict(shared, missing=field(True))
        rust = dict(shared, unexpected=field(True), disabled=field(False), mistyped=field(0))
        result.append(dict(boot=boot, case_id=key, action='connect',
                           node=dict(features=dict(wire=node, sdk=node.copy())),
                           rust=dict(features=dict(wire=rust, sdk=rust.copy()))))
    return result


def current_client():
    case, = (c for c in sdk.compile_sdk(sdk.sdk_specs(False)) if c['scenario'] == 'current-client')
    peer = dict(outcome='ok', correlated=True, sequence=['in:daemon.clients.list.request',
                'out:daemon.clients.list.response'], assertion_ok=True, success=True,
                trace_sha256='a'*64, disk_sha256=None, requests=1, received=1)
    return process.result(case, peer, deepcopy(peer))


class CapabilityReview(unittest.TestCase):
    def test_typed_bidirectional_inventory_and_incomplete_coverage(self):
        data = announcements(VERSION)
        status = claims.declarations(VERSION, data, {})
        self.assertEqual(len(status['without_action']), 6)
        for key, names in status['without_action'].items():
            self.assertEqual(names, ['connectedClients','mistyped','projectList','terminalCollection','unexpected'])
            self.assertEqual(status['node_only'][key], ['missing'])
            self.assertIn('unexpected', status['rust_only'][key])
            self.assertIn('disabled', status['rust_only'][key])
        with self.assertRaises(ValueError):
            claims.declarations(VERSION, [*data[:2], data[0]], {})
        with self.assertRaises(ValueError):
            claims.declarations(LEGACY_VERSION, data, {})

    def test_different_or_relabelled_trace_cannot_supply_evidence(self):
        row = current_client()
        proof = claims.check_action(VERSION, 'connectedClients', [row])
        self.assertTrue(proof['witness'])
        self.assertEqual(proof['positive'], [row['case_id']])
        row['rust']['trace_sha256'] = 'b'*64
        with self.assertRaises(ValueError):
            claims.check_action(VERSION, 'connectedClients', [row])
        row.update(status='different', differences=['trace_sha256'])
        proof = claims.check_action(VERSION, 'connectedClients', [row])
        self.assertFalse(proof['witness'])
        self.assertEqual(proof['different'], [row['case_id']])
        self.assertFalse(proof['positive'])

    def test_case_identity_layer_and_version(self):
        row = current_client()
        for change in [dict(related=[]), dict(driver='cli'), dict(kind='rejection'), dict(case_sha256='1'*64),
                       dict(scenario='empty-projects'), dict(behavior_id='api:client:DaemonClientCore.listProjects')]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                claims.check_action(VERSION, 'connectedClients', [dict(row, **change)])
        for version, feature, rows in [(LEGACY_VERSION,'connectedClients',[row]),
                                      (VERSION,'connectedClients',[row,row]),
                                      (VERSION,'projectList',[row]),(VERSION,'ownedSubscriptions',[])]:
            with self.subTest(feature=feature), self.assertRaises(ValueError):
                claims.check_action(version, feature, rows)

    def test_shared_wire_bit_does_not_cancel_missing_sdk_action(self):
        data = announcements(VERSION)
        proof = claims.check_action(VERSION,'connectedClients',[current_client()])
        data[1]['node']['features']['sdk'].pop('connectedClients')
        data[2]['rust']['features']['wire']['connectedClients'] = field(1)
        summary = claims.declarations(VERSION, data, {'connectedClients':proof})
        self.assertNotIn('connectedClients',summary['without_action']['1.wire'])
        for key in ('2.sdk','2.wire','3.sdk','3.wire'):
            self.assertIn('connectedClients',summary['without_action'][key])
        self.assertIn('connectedClients',summary['changed']['3.wire'])

    def test_project_boundary_is_not_a_general_witness(self):
        for version in review.VERSIONS:
            case, = claims.contract(version)['projectList']
            layer = [dict(subscription='absent', total='absent', error='none')]
            peer = dict(outcome='ok', correlated=True, sequence=['in:project.list.request','out:project.list.response'],
                        assertion_ok=True, success=True, trace_sha256=catalog.digest(process.listing_trace(case)),
                        disk_sha256=None, requests=1, received=1, listing=dict(wire=layer, sdk=layer))
            item = claims.check_action(version, 'projectList', [process.result(case, peer, deepcopy(peer))])
            self.assertTrue(item['positive'])
            self.assertFalse(item['witness'])
            self.assertNotIn('terminalCollection', claims.contract(version))
            self.assertEqual(len(claims.contract(version)['ownedSubscriptions']), 12)
            self.assertEqual('connectedClients' in claims.contract(version), version == VERSION)
