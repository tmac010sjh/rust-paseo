"""Use the real registration helper and both daemons, then mutate copies in memory."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import audit, build, evidence, exercise, inventory, profiles
from scripts.product_cases.extensions.profiles import catalog
from scripts.product_cases.extensions.test_defaults import check_settings
from scripts.product_cases.extensions.test_evidence import check_disk
from scripts.product_cases.extensions.test_recount import pending_reasons
from scripts.product_cases.extensions.test_scope_outcomes import check_provider_controls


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
        for version, profile in self.plans.items():
            observed = exercise.extra(profile, self.cli, version)
            rows = evidence.local(version, observed)
            for peer in ('node', 'rust'):
                for boot, report in enumerate(observed[peer], 1):
                    with self.subTest(version=version, peer=peer, boot=boot):
                        check_disk(self, report)
            check_settings(self, version, {r['case_id']: r for r in rows})
            providers = [row for row in rows if row['action'] == 'listAvailableProviders']
            check_provider_controls(self, version, providers)
            node, rust = [evidence.observed(rows,side) for side in ('node','rust')]
            groups = {k:v for k,v in audit.observations()[version]['groups'].items() if not k.startswith('mcp-')}
            inventory.verify(groups,node,rust)
            key = ('config-value','3.wire:mcp.enabled')
            self.assertEqual(rust[key],dict(type='boolean',sha256=catalog.digest(False)))
            changes = [(key,dict(type='boolean',sha256=catalog.digest(True))),
                       (('capability','3.wire:unexpected'),dict(type='boolean',sha256=catalog.digest(True))),
                       (('sequence','sdk.reopen'),[*rust['sequence','sdk.reopen'],'raw:unexpected'])]
            for key, value in changes:
                with self.subTest(version=version, key=key), self.assertRaisesRegex(ValueError,key[0]):
                    inventory.verify(groups,node,{**rust,key:value})
