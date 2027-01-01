"""Keep hidden options and independent action evidence bound across both installations."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import (action_peer, alias_actions as actions, audit, build,
                                               evidence, ledger, profiles, review)


def fixture(version):
    result = []
    for batch in actions.journeys(version):
        for case in batch:
            node, rust = (actions.expected(version, case, side) for side in ('node','rust'))
            result.append(dict(case, node=node, rust=rust, differences=evidence.delta(node, rust)))
    return result


def successful_receipt(row):
    conflict = row['name'] == 'name' and row['variant'] == 'both'
    refused = row['step'] == 'refused'
    for side in ('node', 'rust'):
        observation = row[side]
        trace = [event['type'] for event in observation['trace']]
        code = observation['exit']
        if type(code) is not int:
            raise ValueError('invalid exit code')
        if conflict and side == 'rust':
            if trace or code != 2:
                raise ValueError('missing local rejection')
            continue
        final = 'agent.create.response'
        if refused:
            final = 'rpc_error'
        elif row['path'] == 'onboard':
            final = 'daemon.config.reload.response' if side == 'node' else 'daemon.get_pairing_offer.response'
        if not trace or trace[-1] != final or code != int(refused):
            raise ValueError('unverified alias receipt')
    return not conflict and not refused


def check_actions(version, rows, candidates):
    """Reconstruct the seven locations independently of journeys(), expected() and summary()."""
    tag = {profiles.VERSION:'v021', profiles.LEGACY_VERSION:'v0182'}[version]
    pending = iter(rows)
    for name, boundary in [('name','both'), ('background','short'), ('detach',None), ('allowed-hosts','both')]:
        expected = dict(action_cases=[], action_success=[], action_differences=[], independent=[], action_controls=[])
        for path in (('onboard',) if name == 'allowed-hosts' else ('run','agent.run')):
            aliases = {}
            for variant in ('alias', 'control', boundary):
                if variant is None:
                    continue
                steps = ('boundary',) if variant == boundary else ('first','refused','retry')
                for step in steps:
                    cid = f'rp13l.extensions.action.{path}.{name}.{variant}.{step}.{tag}.r1'
                    row = next(pending, None)
                    if not row or [row[k] for k in ('case_id','name','path','variant','step')] != [
                            cid, name, path, variant, step]:
                        raise ValueError('wrong alias operation')
                    expected['action_cases'].append(cid)
                    if evidence.delta(row['node'], row['rust']):
                        expected['action_differences'].append(cid)
                    if variant == 'alias':
                        aliases[step] = row
                        expected['independent'].append(cid)
                    elif variant == 'control':
                        alias = aliases.pop(step)
                        expected['action_controls'].append(dict(alias=alias['case_id'], control=cid,
                            node=evidence.delta(alias['node'],row['node']), rust=evidence.delta(alias['rust'],row['rust'])))
                    if successful_receipt(row):
                        expected['action_success'].append(cid)
        ledger.verify(expected, {k:candidates[name][k] for k in expected})
    if list(pending):
        raise ValueError('extra alias action')


class Actions(unittest.TestCase):
    def test_rust_greeting_capability_is_in_the_full_trace(self):
        hello = dict(type='hello', clientId='rust-cli-$pid', clientType='cli', protocolVersion=1,
                     capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                                       agent_active_turn_behaviors=True))
        expected = dict(type='hello', sha256=profiles.catalog.digest(hello))
        for version in review.VERSIONS:
            case = next(actions.journeys(version))[0]
            with self.subTest(version=version):
                self.assertEqual(action_peer.contract(version, case, 'rust')[0], expected)
            for key, value in [('agent_active_turn_behaviors', False), ('agent_active_turn_behaviors', 1),
                               ('agent_active_turn_behaviors', None), ('unexpected', True)]:
                altered = deepcopy(hello)
                if value is None:
                    del altered['capabilities'][key]
                else:
                    altered['capabilities'][key] = value
                rows = fixture(version)
                rows[0]['rust']['trace'][0]['sha256'] = profiles.catalog.digest(altered)
                rows[0]['differences'] = evidence.delta(rows[0]['node'], rows[0]['rust'])
                with self.subTest(version=version, key=key, value=value), self.assertRaisesRegex(
                        ValueError, 'unknown or incomplete alias action'):
                    actions.summary(version, rows)

    def test_success_requires_a_receipt_and_the_reviewed_path(self):
        for version in review.VERSIONS:
            rows = fixture(version)
            candidates = actions.summary(version, rows)
            check_actions(version, rows, candidates)
            for change in ('receipt', 'conflict', 'step', 'control', 'siblings'):
                altered, linked = deepcopy(rows), deepcopy(candidates)
                if change == 'receipt':
                    altered[0]['rust']['trace'][-1]['type'] = 'rpc_error'
                elif change == 'conflict':
                    linked['name']['action_success'].append(altered[6]['case_id'])
                elif change == 'step':
                    altered[1]['step'] = 'retry'
                elif change == 'control':
                    linked['background']['action_controls'][0]['node'] = []
                else:
                    linked['name']['independent'] = linked['detach']['independent']
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    check_actions(version, altered, linked)

    def test_reviewed_journeys_and_controls(self):
        for version in review.VERSIONS:
            rows = fixture(version)
            self.assertEqual(len(rows), 47)
            self.assertEqual(len(set(actions.case_ids(version))), 47)
            self.assertTrue(all('--help' not in row['args'] for row in rows))
            self.assertEqual(sum(r['step'] == 'refused' for r in rows), 14)
            result = actions.summary(version, rows)
            for name, count in [('name',6), ('background',6), ('detach',6), ('allowed-hosts',3)]:
                item = result[name]
                self.assertEqual(len(item['independent']), count)
                self.assertEqual(len(item['action_controls']), count)
                self.assertEqual(item['action_cases'], item['action_differences'])
                for control in item['action_controls']:
                    self.assertEqual(control['node'], ['stderr'] if name == 'background' else [])
                    self.assertFalse(control['rust'])
            self.assertEqual(sum(len(item['action_success']) for item in result.values()), 31)

    def test_replaced_or_missing_action(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            rows = fixture(version)
            for bad in (None, [], rows[:-1], rows[::-1], [*rows, rows[0]], fixture(other),
                        [rows[1], *rows[1:]], [dict(rows[0], args=['--help']), *rows[1:]]):
                with self.subTest(version=version), self.assertRaises(ValueError):
                    actions.summary(version, bad)

    def test_agreed_mutation_cannot_pass_even_with_recomputed_differences(self):
        version = profiles.LEGACY_VERSION
        for field, value in [('exit', False), ('trace', []), ('stdout', '0'*64),
                             ('client_after','private'), ('config_change','same'),
                             ('config_after',dict(hostnames=[], sha256='1'*64))]:
            rows = fixture(version)
            row = next(r for r in rows if r['name'] == 'allowed-hosts' and r['step'] == 'first')
            for side in ('node','rust'):
                row[side][field] = value
            row['differences'] = evidence.delta(row['node'], row['rust'])
            with self.subTest(field=field), self.assertRaises(ValueError):
                actions.summary(version, rows)

    def test_wrong_rejection_reordered_frames_or_silent_warning(self):
        version = profiles.VERSION
        original = fixture(version)
        for change in ('accept', 'order', 'warning', 'lost-first', 'extra-rpc', 'host-overwrite', 'both'):
            rows = deepcopy(original)
            if change == 'accept':
                rows[1]['rust'] = rows[2]['rust']
            elif change == 'order':
                rows[0]['node']['trace'].reverse()
            elif change == 'warning':
                row = next(r for r in rows if r['name'] == 'background')
                row['node']['stderr'] = rows[0]['node']['stderr']
            elif change == 'lost-first':
                rows[2]['node']['client_before'] = 'absent'
            elif change == 'extra-rpc':
                rows[2]['rust']['trace'].append(dict(type='wait_for_finish_request',sha256='a'*64))
            elif change == 'both':
                next(r for r in rows if r['variant'] == 'both')['rust'] = rows[0]['rust']
            else:
                rows[-1]['rust']['config_after']['hostnames'] = rows[-1]['node']['config_after']['hostnames']
            for row in rows:
                row['differences'] = evidence.delta(row['node'],row['rust'])
            with self.subTest(change=change), self.assertRaises(ValueError):
                actions.summary(version, rows)

    @unittest.skipUnless(os.environ.get('RP13L_CONTROL_DIR'), 'requires staged CLI and registration helper')
    def test_real_dual_cli_receipts_and_registration_links(self):
        stage = Path(os.environ['RP13L_CONTROL_DIR']).resolve(strict=True)
        cli = stage / build.CLI
        fingerprint = profiles.file_hash(cli)
        _, rust = audit.discover(stage / build.HELPER)
        plans, _ = profiles.profiles()
        # Check the CLI freeze here. The full gate still checks every surface.
        frozen = audit.registrations()
        for version in review.VERSIONS:
            with self.subTest(version=version):
                current, static = ledger.static(plans[version], version, rust)
                for surface in ('cli', 'registration', 'option', 'alias', 'default'):
                    ledger.verify(frozen[version]['groups'][surface], current['groups'][surface])
                rows = actions.execute(version, plans[version], cli)
                summary = actions.summary(version, rows)
                candidates = static['review']['candidates']
                for name, item in summary.items():
                    links = actions.registrations(version, static['entries'], name)
                    candidates[name].update(item, action_registrations=links,
                        compatibility_cases=list(item['action_cases']), incompatible=list(item['action_differences']))
                actions.verify_links(version, static, rows)
                check_actions(version, rows, candidates)
                for key in ('action_registrations','independent','incompatible','action_success'):
                    broken = deepcopy(static)
                    broken['review']['candidates']['name'][key] = candidates['detach'][key]
                    with self.subTest(key=key), self.assertRaises(ValueError):
                        actions.verify_links(version, broken, rows)
                print('alias-actions', version, ledger.execution(rows), flush=True)
        self.assertEqual(profiles.file_hash(cli), fingerprint)
