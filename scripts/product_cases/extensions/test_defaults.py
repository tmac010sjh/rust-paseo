"""Control the overrides independently of what either daemon happens to report."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import bindings, evidence, journey, review


def settings_rows(version):
    rows = {}
    for boot, suffix in enumerate(('', '.2', '.3'), 1):
        enabled, inject = (dict(type='boolean', sha256=evidence.DIGEST(flag))
                           for flag in (boot != 1, boot == 2))
        config = {'mcp.enabled': enabled, 'mcp.injectIntoAgents': inject}
        for label in ('providers', 'config'):
            cid = evidence.case_id(version, 'sdk.' + label + suffix)
            peer = dict(name=label, ok=True, correlated=True)
            if label == 'providers':
                peer.update(ids=['pi', 'claude'], availability={
                    layer: [['pi', False], ['claude', False]] for layer in ('wire', 'sdk')})
            else:
                peer.update(wire=config, sdk=config)
            rows[cid] = dict(case_id=cid, boot=boot, initial_sha256=journey.initial_hash(boot),
                             action=evidence.METHODS[label], node=peer, rust=deepcopy(peer),
                             success_witness=True, differences=[])
    return rows


def check_settings(test, version, rows):
    other, = [v for v in review.VERSIONS if v != version]
    for label in ('providers', 'config'):
        controls = bindings.settings(version, rows, label)
        test.assertEqual(len(controls), 3)
        for boot, suffix in enumerate(('', '.2', '.3'), 1):
            key = 'sdk.' + label + suffix
            cid = evidence.case_id(version, key)
            row = rows[cid]
            changes = {
                'version': dict(case_id=evidence.case_id(other, key)),
                'initial': dict(initial_sha256=journey.initial_hash(boot % 3 + 1)),
                'boot-type': dict(boot=True if boot == 1 else float(boot)),
                'delta': dict(differences=[] if row['differences'] else ['ok']),
            }
            for side in ('node', 'rust'):
                for field, value in [('name', 'retry'), ('ok', 1), ('correlated', False)]:
                    changes[side + '-' + field] = {side: dict(row[side], **{field: value})}
                if label == 'providers':
                    peer = deepcopy(row[side])
                    peer['availability']['wire'].reverse()
                    changes[side + '-order'] = {side: peer}
                    changes[side + '-ids'] = {side: dict(row[side], ids=[])}
            for name, patch in changes.items():
                altered = dict(row, **patch)
                if name != 'delta':
                    altered['differences'] = evidence.delta(altered['node'], altered['rust'])
                with test.subTest(case_id=cid, change=name), test.assertRaises(ValueError):
                    bindings.settings(version, {**rows, cid: altered}, label)


class Defaults(unittest.TestCase):
    def test_absent_is_separate_from_enabled_and_disabled(self):
        self.assertTrue(journey.initial(1)['daemon']['mcp']['enabled'] is False)
        self.assertEqual(journey.initial(2)['daemon']['mcp'],dict(enabled=True, injectIntoAgents=True))
        self.assertNotIn('mcp', journey.initial(3)['daemon'])
        self.assertEqual(len({journey.initial_hash(i) for i in (1,2,3)}),3)
        for actions in journey.ACTIONS:
            self.assertIn('providers',actions)
            self.assertIn('config',actions)

    def test_availability_never_collapses_to_a_provider_name(self):
        def provider(boot, wire, sdk):
            key = 'sdk.providers' + ('' if boot == 1 else '.' + str(boot))
            return dict(boot=boot, case_id=evidence.case_id('0.21.0',key),
                        rust=dict(ids=['antigravity'], availability={'wire':wire,'sdk':sdk}))
        off, on = [['antigravity', False]], [['antigravity', True]]
        observed = evidence.observed([provider(1, off, off),provider(2, on, off)],'rust')
        self.assertIs(observed['availability','1.wire:antigravity'], False)
        self.assertIs(observed['availability','2.wire:antigravity'], True)
        self.assertIs(observed['availability','2.sdk:antigravity'], False)

    def test_no_equivalence_from_an_off_only_check(self):
        version = '0.18.2'
        cases = settings_rows(version)
        outcome = bindings.settings(version,cases,'config')
        self.assertEqual(len(outcome),3)
        self.assertEqual(outcome[-1]['node']['sdk'], [True,False])
        with self.assertRaises(ValueError):
            bindings.settings('0.21.0',cases,'config')
        del cases[evidence.case_id(version, 'sdk.config.3')]
        with self.assertRaises(ValueError):
            bindings.settings(version,cases,'config')

    def test_controls_require_the_original_boot_and_both_replies(self):
        for version in review.VERSIONS:
            check_settings(self, version, settings_rows(version))

    def test_probe_keeps_missing_or_wrong_type_distinct_from_false(self):
        self.assertIs(bindings.boolean({'type':'boolean','sha256':evidence.DIGEST(False)}),False)
        for bad in [None,{},dict(type='number',sha256=evidence.DIGEST(0)),
                    dict(type='boolean',sha256=evidence.DIGEST(0))]:
            with self.assertRaises(ValueError):
                bindings.boolean(bad)
