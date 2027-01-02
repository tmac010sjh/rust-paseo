"""Use the real registration helper and both daemons, then mutate copies in memory.

Run `python3 -B -m scripts.product_cases.extensions.test_live_mutations --stage`
to build private products and run the restart check. The printed directory can
be reused as RP13L_CONTROL_DIR and its rust-paseo as RP13L_TEST_CLI.
"""
from copy import deepcopy
import os
from pathlib import Path
import subprocess
import sys
import unittest

from scripts.product_cases.extensions import audit, build, evidence, exercise, inventory, profiles
from scripts.product_cases.extensions.profiles import catalog
from scripts.product_cases.extensions.test_defaults import check_settings
from scripts.product_cases.extensions.test_evidence import check_disk
from scripts.product_cases.extensions.test_recount import pending_reasons
from scripts.product_cases.extensions.test_scope_outcomes import check_provider_controls, current_provider_groups


# Full paired observation digests, including every CLI, HTTP, SDK and disk receipt.
# Verified against the archive by replaying the four-provider response and the
# feature set before workspace pinning and recovery were advertised.
CURRENT_OBSERVATIONS = {
    '0.21.0': 'a9ed3eb9d38b135ab67046b550f7ece8a52dbdc6d056a47440909553f64fc2d5',
    '0.18.2': 'd3dda3178d0eea9da63a79d4b37b7dcc701b752ddbde657f870d1aa6e1e6aaec',
}


def restart_groups(version):
    frozen = audit.observations()[version]['groups']
    groups = {k: frozen[k] for k in ('config-value', 'member', 'sequence', 'capability')}
    groups.update(current_provider_groups())
    # Every case retains its original direction. The aggregate includes both
    # the new features and the complete five-provider response on each boot.
    observations = frozen['observation']
    groups['observation'] = dict(shared=observations['shared'], changed=observations['changed'],
                                 sha256=CURRENT_OBSERVATIONS[version])
    return groups


def verify_restart_inventory(groups, node, rust):
    # Both peers must now advertise these exact booleans at every boot. Only
    # Rust gained the keys, so keep Node's entries in the archive comparison.
    enabled = dict(type='boolean', sha256=catalog.digest(True))
    previous = rust.copy()
    for boot in (1, 2, 3):
        for layer in ('wire', 'sdk'):
            for name in ('workspacePinning', 'workspaceRecovery'):
                key = ('capability', f'{boot}.{layer}:{name}')
                if node.get(key) != enabled or previous.pop(key, None) != enabled:
                    raise ValueError('unexpected workspace capability: ' + key[1])

    inventory.verify(groups, node, previous)


class RestartInventory(unittest.TestCase):
    @staticmethod
    def _inventory():
        enabled = dict(type='boolean', sha256=catalog.digest(True))
        node = {}
        rust_base = {}
        for boot in (1, 2, 3):
            for layer in ('wire', 'sdk'):
                for name in ('workspacePinning', 'workspaceRecovery'):
                    node['capability', f'{boot}.{layer}:{name}'] = enabled
        shared = ('observation', 'session.1.greeting')
        node[shared] = catalog.digest('same greeting')
        rust_base[shared] = node[shared]
        rust = {**rust_base, **node}
        return node, rust_base, rust

    def test_restart_groups_replace_only_current_provider_and_observation_digests(self):
        frozen = audit.observations()
        before = {version: frozen[version]['groups'] for version in frozen}
        for version in ('0.21.0', '0.18.2'):
            groups = restart_groups(version)
            historical = before[version]
            self.assertEqual(groups['config-value'], historical['config-value'])
            self.assertEqual(groups['member'], historical['member'])
            self.assertEqual(groups['sequence'], historical['sequence'])
            self.assertEqual(groups['capability'], historical['capability'])
            self.assertEqual(groups['advertised-provider'], current_provider_groups()['advertised-provider'])
            self.assertEqual(groups['availability'], current_provider_groups()['availability'])
            self.assertEqual(groups['observation']['shared'], historical['observation']['shared'])
            self.assertEqual(groups['observation']['changed'], historical['observation']['changed'])
            self.assertEqual(groups['observation']['sha256'], CURRENT_OBSERVATIONS[version])
            self.assertEqual(audit.observations()[version]['groups'], historical)

    def test_workspace_capabilities_and_observation_summary_are_required(self):
        node, rust_base, rust = self._inventory()
        groups = inventory.freeze(node, rust_base)
        verify_restart_inventory(groups, node, rust)
        for side in ('node', 'rust'):
            for boot in (1, 2, 3):
                for layer in ('wire', 'sdk'):
                    for name in ('workspacePinning', 'workspaceRecovery'):
                        key = ('capability', f'{boot}.{layer}:{name}')
                        altered = {'node': node.copy(), 'rust': rust.copy()}
                        del altered[side][key]
                        with self.subTest(side=side, key=key), self.assertRaisesRegex(ValueError, 'workspace capability'):
                            verify_restart_inventory(groups, **altered)
        altered = rust.copy()
        altered['observation', 'session.1.greeting'] = catalog.digest('changed greeting')
        with self.assertRaisesRegex(ValueError, 'observation'):
            verify_restart_inventory(groups, node, altered)

    def test_matching_invalid_capabilities_cannot_certify_a_restart(self):
        node, rust_base, rust = self._inventory()
        for key in node:
            if key[0] != 'capability':
                continue
            for value in (dict(type='boolean', sha256=catalog.digest(False)),
                          dict(type='number', sha256=catalog.digest(1)), True):
                # A self-consistent summary would otherwise accept the bad Node
                # value after removing the corresponding Rust entry.
                left, right = {**node, key: value}, {**rust, key: value}
                groups = inventory.freeze(left, rust_base)
                with (self.subTest(key=key, value=value),
                      self.assertRaisesRegex(ValueError, 'workspace capability')):
                    verify_restart_inventory(groups, left, right)


@unittest.skipUnless(os.environ.get('RP13L_CONTROL_DIR'), 'requires staged CLI and registration helper')
class RealControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = Path(os.environ['RP13L_CONTROL_DIR']).resolve(strict=True)
        cls.cli, cls.helper = folder / build.CLI, folder / build.HELPER
        cls.hashes = {path:profiles.file_hash(path) for path in (cls.cli, cls.helper)}
        cls.plans, _ = profiles.profiles()

    @classmethod
    def tearDownClass(cls):
        if any(profiles.file_hash(path) != digest for path,digest in cls.hashes.items()):
            raise ValueError('private test binary changed')

    def test_pending_totals_cannot_hide_one_changed_decision(self):
        _, rust = audit.discover(self.helper)
        for version, frozen, static in audit.check_registrations(self.plans, rust, lambda *_: None):
            self.assertEqual(pending_reasons(static, frozen), {'pending-exclusion', 'pending-review'})
            for change in ('approve-old', 'missing', 'duplicate', 'reorder', 'type', 'approve-cut',
                           'source', 'allow', 'approve-doctor', 'owner', 'default', 'unknown'):
                altered = deepcopy(dict(history=static['history'], review=static['review']))
                history, policy = altered['history'], altered['review']
                cuts, doctor = policy['cuts'], policy['candidates']['doctor']
                if change == 'approve-old':
                    history[0]['decision'] = 'approved'
                elif change == 'missing':
                    history.pop()
                elif change == 'duplicate':
                    history[-1] = history[0]
                elif change == 'reorder':
                    history[0], history[1] = history[1], history[0]
                elif change == 'type':
                    history[0]['registration'] = int(history[0]['registration'])
                elif change == 'approve-cut':
                    cuts['speech']['decision'] = 'approved'
                elif change == 'source':
                    cuts['plugins']['node'] = cuts['speech']['node']
                elif change == 'allow':
                    policy['allow'].append('doctor')
                elif change == 'approve-doctor':
                    doctor['decision'] = 'approved'
                elif change == 'owner':
                    doctor['owner'] = 'agents'
                elif change == 'default':
                    doctor['default'] = 'offline'
                else:
                    doctor['waiver'] = True
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    pending_reasons(altered, frozen)

    def test_hidden_command_and_default_are_detected_in_full_registrations(self):
        data, rust = audit.discover(self.helper)
        old = inventory.registration(data)
        extras = {k:v for k,v in rust.items() if k not in old}
        hidden = deepcopy(data)
        worker, = [c for c in hidden['commands'] if c['path'] == ['daemon-serve']]
        self.assertTrue(worker['hidden'])
        hidden['commands'].append(dict(worker, path=['unexpected'], arguments=[], aliases=[]))
        changed = deepcopy(data)
        root, = [c for c in changed['commands'] if not c['path']]
        arg, = [a for a in root['arguments'] if a['long'] == 'quiet']
        self.assertEqual(arg['defaults'], ['false'])
        arg['defaults'] = ['true']
        mutations = [(hidden,'cli'), (changed,'default')]
        for kind, name in [('method','Client.rpc'), ('default','Config.event_capacity'),
                           ('variant','Event.Reconnected')]:
            other = deepcopy(data)
            member, = [row for row in other['sdk'] if row[:2] == [kind, name]]
            member[2] = '129' if kind == 'default' else 'unexpected'
            mutations.append((other, 'sdk-' + kind))
        for version, profile in self.plans.items():
            node = inventory.node_sources(profile)
            groups = audit.registrations()[version]['groups']
            inventory.verify(groups,node,rust)
            for case, surface in mutations:
                mutated = {**extras, **inventory.registration(case)}
                with self.subTest(version=version, surface=surface), self.assertRaisesRegex(ValueError,surface):
                    inventory.verify(groups,node,mutated)

    def test_typed_config_and_events_after_real_restarts(self):
        self.assertEqual(set(self.plans), {profiles.VERSION, profiles.LEGACY_VERSION})
        for version, profile in self.plans.items():
            observed = exercise.extra(profile, self.cli, version)
            rows = evidence.local(version, observed)
            for peer in ('node', 'rust'):
                for boot, report in enumerate(observed[peer], 1):
                    with self.subTest(version=version, peer=peer, boot=boot):
                        check_disk(self, report)
            check_settings(self, version, {r['case_id']: r for r in rows})
            providers = [row for row in rows if row['action'] == 'listAvailableProviders']
            check_provider_controls(self, version, providers, current=True)
            node, rust = (evidence.observed(rows, side) for side in ('node', 'rust'))
            groups = restart_groups(version)
            verify_restart_inventory(groups, node, rust)
            # Even one archived surface must fail against the current paired receipts.
            frozen = audit.observations()[version]['groups']
            for surface in ('advertised-provider', 'availability', 'observation'):
                with self.subTest(version=version, archived=surface), self.assertRaisesRegex(ValueError, surface):
                    verify_restart_inventory({**groups, surface: frozen[surface]}, node, rust)
            key = ('config-value', '3.wire:mcp.enabled')
            disabled = dict(type='boolean', sha256=catalog.digest(False))
            enabled = dict(type='boolean', sha256=catalog.digest(True))
            self.assertEqual(rust[key], disabled)
            changes = [(key, enabled),
                       (('capability', '3.wire:unexpected'), enabled),
                       (('capability', '1.sdk:workspacePinning'), dict(type='number', sha256=catalog.digest(1))),
                       (('capability', '2.wire:workspaceRecovery'), disabled),
                       (('advertised-provider', '3:opencode'), 3),
                       (('availability', '2.sdk:opencode'), True),
                       (('observation', 'sdk.providers.3'), rust['observation', 'sdk.providers.2']),
                       (('observation', 'session.1.features'), catalog.digest('changed features')),
                       (('sequence', 'sdk.reopen'), [*rust['sequence', 'sdk.reopen'], 'raw:unexpected'])]
            for key, value in changes:
                with self.subTest(version=version, key=key), self.assertRaisesRegex(ValueError, key[0]):
                    verify_restart_inventory(groups, node, {**rust, key: value})
            missing = ('capability', '3.sdk:workspaceRecovery')
            for side in ('node', 'rust'):
                peers = dict(node=node.copy(), rust=rust.copy())
                del peers[side][missing]
                with self.subTest(version=version, side=side), self.assertRaisesRegex(ValueError, 'capability'):
                    verify_restart_inventory(groups, **peers)


def stage_restarts():
    revision = build.revision()
    with (build.queued(build.HELPER) as helper, build.workspace() as products,
          build.queued(build.STATUS) as status):
        products[build.HELPER] = helper
        products[build.STATUS] = status
        folder = audit.output_folder('controls-')
        audit.retain_products(folder, products, revision)
    return folder / 'products'


if __name__ == '__main__':
    if sys.argv[1:] != ['--stage']:
        raise SystemExit('usage: python3 -B -m scripts.product_cases.extensions.test_live_mutations --stage')
    stage = stage_restarts()
    print(f'RP13L_CONTROL_DIR={stage}', flush=True)
    # The skip condition is evaluated when unittest imports the module.
    result = subprocess.run(
        [sys.executable, '-B', '-m', 'unittest', '-v',
         'scripts.product_cases.extensions.test_live_mutations.RealControls.test_typed_config_and_events_after_real_restarts'],
        cwd=profiles.ROOT, env=dict(os.environ, RP13L_CONTROL_DIR=str(stage)))
    raise SystemExit(result.returncode)
