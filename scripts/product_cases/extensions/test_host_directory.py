"""Check SDK greetings, empty directories and the separate CLI source migration."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import claims, evidence, host_routes, journey, profiles, review
import cli_host
import cli_list


_MESSAGE_FEATURES = ('agentMessageProvenance', 'agentMessageBatching', 'agentActiveTurnBehaviors')


def _action_witnesses(version, actions):
    # check_links rebuilds the action receipts. Only these non-boundary
    # journeys can supply a witness, and only on the SDK that ran them.
    boundaries = {'connectedHosts', 'hostMultiplexing', 'projectList', 'archivedAgentsFilter'}
    eligible = {'ownedSubscriptions'}
    if version == '0.21.0':
        eligible.add('connectedClients')
    if set(actions) != boundaries | eligible:
        raise ValueError(f'unreviewed or missing capability action for {version}')
    witnessed = set()
    for name, action in actions.items():
        success = name in eligible and bool(action['positive']) and not action['different']
        if action['boundary'] is not (name in boundaries) or action['witness'] is not success:
            raise ValueError(f'inconsistent action verdict for {name}')
        if success:
            witnessed.add(name)
    return witnessed


def _check_declarations(version, greetings, capabilities):
    """Derive every list from the actual declarations, including SDK omissions."""
    witnesses = _action_witnesses(version, capabilities['actions'])
    enabled = dict(type='boolean', sha256=profiles.catalog.digest(True))
    disabled = dict(type='boolean', sha256=profiles.catalog.digest(False))
    expected = {group: {} for group in ('node_only', 'rust_only', 'changed', 'layer_drift',
                                         'without_action', 'witnessed')}
    for greeting in greetings:
        drift = set()
        for side in ('node', 'rust'):
            layers = greeting[side].get('features', {})
            if (not isinstance(layers, dict) or set(layers) != {'wire', 'sdk'}
                    or not all(isinstance(fields, dict) for fields in layers.values())):
                raise ValueError(f'incomplete {side} feature layers')
            wire, sdk = layers['wire'], layers['sdk']
            drift.update(wire.keys() ^ sdk.keys())
            drift.update(name for name in wire.keys() & sdk.keys() if wire[name] != sdk[name])
        expected['layer_drift'][greeting['case_id']] = sorted(drift)
        for layer in ('wire', 'sdk'):
            key = f"{greeting['boot']}.{layer}"
            node, rust = (greeting[side]['features'][layer] for side in ('node', 'rust'))
            for name in ('connectedHosts', *_MESSAGE_FEATURES):
                if node.get(name) != enabled or rust.get(name) != enabled:
                    raise ValueError(f'expected boolean true for {name} at {key}')
            shared = node.keys() & rust.keys()
            expected['node_only'][key] = sorted(node.keys() - shared)
            expected['rust_only'][key] = sorted(rust.keys() - shared)
            expected['changed'][key] = sorted(name for name in shared if node[name] != rust[name])
            proven = {name for name in (witnesses & shared) - drift if node[name] == rust[name] == enabled}
            expected['witnessed'][key] = sorted(proven)
            expected['without_action'][key] = sorted(name for name in rust.keys() - proven if rust[name] != disabled)
    for group, rows in expected.items():
        if capabilities.get(group) != rows:
            raise ValueError(f'detached {version} capability inventory: {group}')


def check_directory(version, local, capabilities):
    """Recount from both sides without using the collector's projection or verdict."""
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
    ids = [f'rp13l.extensions.sdk.hosts.empty.{i}.{tag}.r1' for i in (1, 2, 3)]
    action = dict(case_ids=ids, positive=ids, different=[], boundary=True, witness=False)
    if profiles.catalog.digest(capabilities['actions'].get('connectedHosts')) != profiles.catalog.digest(action):
        raise ValueError('empty directory used as a general witness or misattributed')
    greetings = [r for r in local['results'] if 'features' in r['node'] or 'features' in r['rust']]
    for i, (cid, row, greeting) in enumerate(zip(ids, local.get('host_directory', []), greetings, strict=True), 1):
        if (set(row) != {'case_id', 'boot', 'initial_sha256', 'node', 'rust'}
                or row['case_id'] != cid or type(row['boot']) is not int or row['boot'] != i
                or greeting['case_id'] != f'rp13l.extensions.session.{i}.features.{tag}.r1'
                or type(greeting['boot']) is not int or greeting['boot'] != i or greeting['action'] != 'connect'
                or row['initial_sha256'] != journey.initial_hash(i)
                or greeting.get('initial_sha256') != row['initial_sha256']):
            raise ValueError('directory from a different connection')
        for side in ('node', 'rust'):
            receipt = row[side]
            if (set(receipt) != {'case_id', 'count', 'sequence'} or receipt['case_id'] != cid
                    or type(receipt['count']) is not int or receipt['count'] != 0
                    or receipt['sequence'] != ['in:hosts.list.request', 'raw:hosts.list.response',
                                                'sdk:hosts.list.response']):
                raise ValueError('unexpected directory response or event')
    _check_declarations(version, greetings, capabilities)


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class HostDirectory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.samples, cls.batches, cls.routes = {}, {}, {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in review.VERSIONS:
                legacy = version == profiles.LEGACY_VERSION
                folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
                oracle, _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
                profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
                cls.routes[version] = host_routes.execute(version, profile, cli.path)
                cls.samples[version] = dict(node=journey.side(version, profile),
                                            rust=journey.side(version, profile, cli.path))

                # agents-max belongs to the full eight-step agent-pages journey.
                selected = [case for group in claims.contract(version).values() for case in group]
                journeys = {case['journey'] for case in selected if 'journey' in case}
                sdk = profiles.run.sdk
                cases = [c for c in sdk.compile_sdk(sdk.sdk_specs(legacy), legacy=legacy)
                         if c.get('journey') in journeys or c in selected]
                rows = profiles.run.run_sdk(cases, cli.path, oracle)
                hosts = [c for c in cli_list.list_cases(legacy=legacy) if c['journey'] == cli_host.JOURNEY]
                history = profiles.run.run_cli_list(hosts, cli.path, oracle)
                cli_list.check_list_history(hosts, history)
                rows.extend(history)
                cls.batches[version] = dict(upstream_version=version, results=rows, case_count=len(rows),
                                            snapshot_sha256=profiles.file_hash(folder / 'snapshot.json'))

    def local(self, version):
        peers = self.samples[version]
        results = []
        for boot, (left, right) in enumerate(zip(peers['node'], peers['rust'], strict=True), 1):
            initial = left['initial_sha256']
            self.assertEqual(initial, right['initial_sha256'])
            results.append(dict(case_id=evidence.case_id(version, f'session.{boot}.features'), boot=boot,
                                action='connect', initial_sha256=initial, node=dict(features=left['features']),
                                rust=dict(features=right['features'])))
        return deepcopy(dict(results=results, host_directory=evidence.host_directory(peers),
                             host_multiplexing=evidence.host_multiplexing(version, peers),
                             host_routes=self.routes[version]))

    def test_receipts_must_survive_review(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            dual = self.batches[version]
            proof = claims.review(version, self.local(version), dual)
            check_directory(version, self.local(version), proof)
            for change in ('missing', 'skipped', 'wrong-version', 'extra-event', 'count-type', 'order',
                           'wrong-boot', 'wrong-initial', 'disabled'):
                local = self.local(version)
                rows = local['host_directory']
                if change == 'missing':
                    del local['host_directory']
                elif change == 'skipped':
                    rows.pop(1)
                elif change == 'wrong-version':
                    rows[1] = self.local(other)['host_directory'][1]
                elif change == 'extra-event':
                    rows[1]['rust']['sequence'].append('raw:unexpected')
                elif change == 'count-type':
                    rows[1]['node']['count'] = False
                elif change == 'order':
                    rows.reverse()
                elif change == 'wrong-boot':
                    rows[0]['boot'] = True
                elif change == 'wrong-initial':
                    local['results'][0]['initial_sha256'] = rows[1]['initial_sha256']
                else:
                    local['results'][2]['rust']['features']['sdk']['connectedHosts']['sha256'] = evidence.DIGEST(False)
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    claims.review(version, local, dual)
                with self.subTest(version=version, recount=change), self.assertRaises(ValueError):
                    check_directory(version, local, proof)

    def test_empty_directory_never_clears_a_claim(self):
        for version, dual in self.batches.items():
            local = self.local(version)
            proof = claims.review(version, local, dual)
            for change in ('promoted', 'omitted', 'witnessed'):
                changed = deepcopy(proof)
                if change == 'promoted':
                    changed['actions']['connectedHosts']['witness'] = True
                elif change == 'omitted':
                    changed['without_action']['3.sdk'].remove('connectedHosts')
                else:
                    changed['witnessed']['1.wire'].append('connectedHosts')
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    check_directory(version, local, changed)

    def test_advertised_message_features_keep_their_own_blockers(self):
        for version, dual in self.batches.items():
            local = self.local(version)
            proof = claims.review(version, local, dual)
            check_directory(version, local, proof)
            for name in ('agentMessageProvenance', 'agentMessageBatching', 'agentActiveTurnBehaviors'):
                for change in ('omit', 'witness', 'duplicate', 'promote', 'number', 'missing-sdk', 'disabled'):
                    changed, data = deepcopy(proof), deepcopy(local)
                    if change == 'omit':
                        changed['without_action']['2.wire'].remove(name)
                    elif change == 'witness':
                        changed['witnessed']['3.sdk'].append(name)
                    elif change == 'duplicate':
                        changed['without_action']['1.sdk'].append(name)
                    elif change == 'promote':
                        changed['actions'][name] = dict(changed['actions']['connectedHosts'], witness=True)
                    elif change == 'number':
                        data['results'][2]['rust']['features']['wire'][name] = dict(
                            type='number', sha256=profiles.catalog.digest(1))
                    elif change == 'missing-sdk':
                        del data['results'][0]['node']['features']['sdk'][name]
                    else:
                        # Matching peers and layers can still drift from the reviewed default.
                        for side in ('node', 'rust'):
                            for layer in ('wire', 'sdk'):
                                bit = data['results'][1][side]['features'][layer][name]
                                bit['sha256'] = profiles.catalog.digest(False)
                    with self.subTest(version=version, feature=name, change=change), self.assertRaises(ValueError):
                        check_directory(version, data, changed)

    def test_recount_covers_every_declared_feature(self):
        for version, dual in self.batches.items():
            local = self.local(version)
            proof = claims.review(version, local, dual)
            check_directory(version, local, proof)
            for change in ('omit', 'replace', 'duplicate', 'promote', 'borrow', 'disabled', 'array',
                           'new-claim', 'missing-sdk', 'extra-boot', 'node_only', 'rust_only', 'changed',
                           'layer_drift'):
                data, altered = deepcopy(local), deepcopy(proof)
                pending = altered['without_action']['2.wire']
                rust = data['results'][1]['rust']['features']
                name = 'terminalCollection'
                if change == 'omit':
                    pending.remove(name)
                elif change == 'replace':
                    pending[pending.index(name)] = 'unknown'
                elif change == 'duplicate':
                    pending.append(name)
                elif change in ('promote', 'borrow'):
                    pending.remove(name)
                    altered['witnessed']['2.wire'].append(name)
                    if change == 'borrow':
                        altered['actions'][name] = dict(altered['actions']['projectList'], boundary=False, witness=True)
                elif change == 'disabled':
                    pending.append('directorySync')
                elif change == 'array':
                    pending.remove('frameCodecs')
                elif change == 'new-claim':
                    for layer in ('wire', 'sdk'):
                        rust[layer]['unexpected'] = deepcopy(rust[layer][name])
                elif change == 'missing-sdk':
                    del rust['sdk'][name]
                elif change == 'extra-boot':
                    altered['witnessed']['4.sdk'] = []
                elif change == 'layer_drift':
                    altered[change][data['results'][1]['case_id']].append(name)
                else:
                    altered[change]['2.sdk'].append(name)
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    check_directory(version, data, altered)

    def test_source_drift_behind_unchanged_public_differences(self):
        for version, dual in self.batches.items():
            legacy = version == profiles.LEGACY_VERSION
            cases = [c for c in cli_list.list_cases(legacy=legacy) if c['journey'] == cli_host.JOURNEY]
            for field in ('stdout_sha256', 'disk_sha256'):
                altered = deepcopy(dual)
                history = [r for r in altered['results'] if r.get('journey') == cli_host.JOURNEY]
                # Keep both the edit and its retry internally consistent.
                history[4]['rust'][field] = '0' * 64
                if field == 'disk_sha256':
                    history[5]['rust']['before_sha256'] = history[4]['rust'][field]
                cli_list.check_list_history(cases, history)
                for case, row in zip(cases, history, strict=True):
                    self.assertEqual(row['differences'], profiles.run.differences(row['node'], row['rust'], case))
                with self.subTest(version=version, field=field), self.assertRaises(ValueError):
                    claims.review(version, self.local(version), altered)

    def test_source_output_precedes_first_persisted_update(self):
        for version, dual in self.batches.items():
            rows = [r for r in dual['results'] if r.get('journey') == cli_host.JOURNEY]
            ids = {r['step']: r['case_id'] for r in rows}
            grouped = dict(dual, results=sorted(dual['results'], key=lambda r: r['behavior_id']))
            proof = claims.review(version, self.local(version), grouped)
            self.assertEqual(proof['host_source_differences'],
                             dict(output=[ids[i] for i in (1, 2, 5, 6, 7, 9, 10, 11, 12)],
                                  disk=[ids[i] for i in range(5, 12)]))
            self.assertFalse(proof['actions']['connectedHosts']['witness'])
            missing = [r for r in dual['results'] if r['case_id'] != ids[6]]
            for changed in (dict(dual, results=missing, case_count=len(missing)), dict(dual, snapshot_sha256='0'*64)):
                with self.subTest(version=version), self.assertRaises(ValueError):
                    claims.review(version, self.local(version), changed)

    def test_list_after_each_real_greeting(self):
        for version, peers in self.samples.items():
            for side, boots in peers.items():
                with self.subTest(version=version, side=side):
                    self.assertEqual(len(boots), 3)
                    for i, boot in enumerate(boots, 1):
                        for layer in ('wire', 'sdk'):
                            self.assertEqual(boot['features'][layer]['connectedHosts'],
                                             dict(type='boolean', sha256=evidence.DIGEST(True)))
                        expected = dict(case_id=evidence.case_id(version, f'sdk.hosts.empty.{i}'), count=0,
                                        sequence=['in:hosts.list.request', 'raw:hosts.list.response',
                                                  'sdk:hosts.list.response'])
                        self.assertFalse(evidence.delta(expected, boot['host_directory']))

    def test_host_multiplexing_receipts_keep_route_order_and_projection_drift(self):
        for version, dual in self.batches.items():
            local = self.local(version)
            proof = claims.review(version, local, dual)
            action = proof['actions']['hostMultiplexing']
            self.assertFalse(action['witness'])
            self.assertTrue(action['boundary'])
            self.assertEqual(action['case_ids'], [r['case_id'] for r in local['host_multiplexing']])
            self.assertTrue(action['different'])
            for change in ('missing', 'wrong-case', 'open-order', 'refusal-code', 'close-event'):
                altered = deepcopy(local)
                if change == 'missing':
                    del altered['host_multiplexing']
                elif change == 'wrong-case':
                    altered['host_multiplexing'][0]['node']['case_id'] = 'wrong'
                elif change == 'open-order':
                    altered['host_multiplexing'][1]['rust']['open']['sequence'].reverse()
                elif change == 'refusal-code':
                    altered['host_multiplexing'][1]['node']['refusal']['code'] = 'permission_denied'
                else:
                    altered['host_multiplexing'][2]['rust']['close']['events'] = 1
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    claims.review(version, altered, dual)
