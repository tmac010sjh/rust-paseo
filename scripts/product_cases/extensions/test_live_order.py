"""Run complete real SDK journeys twice and mutate only the in-memory evidence."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import build, ledger, profiles, scope
from scripts.product_cases.extensions.profiles import catalog, run
from scripts.product_cases.extensions.sdk_repeat import drift, workspace_summary


JOURNEYS = ('browser-host','signals-services','workspace-watch','workspace-title')


def cycle(profile, cli):
    cases = [c for item in profile['plan'] for c in item['cases'] if c.get('journey') in JOURNEYS]
    if set(c['journey'] for c in cases) != set(JOURNEYS) or any(c['driver'] != 'sdk' for c in cases):
        raise ValueError('missing reviewed SDK journey')
    rows = run.dispatch.checked_batch(cases, run.run_sdk(cases,cli,profile['oracle']))
    for case, row in zip(cases,rows,strict=True):
        delta = run.differences(row['node'],row['rust'],case)
        if row['differences'] != delta or row['status'] != ('different' if delta else 'matched'):
            raise ValueError('wrong SDK differences')
    for name in ('workspace-watch','workspace-title'):
        run.workspace_title.check_history(rows, catalog.digest, name)
    return rows


class Order(unittest.TestCase):
    def test_drift_requires_the_same_unique_operations(self):
        peer = dict(sequence=['in:ping', 'out:pong'])
        row = dict(case_id='ping', case_sha256='a'*64, node=peer, rust=peer, step=1, boot=1,
                   related=['ws:session.in:ping'], status='matched', differences=[])
        for patch in (dict(case_sha256='b'*64), dict(step=True), dict(boot=2), dict(related=[]),
                      dict(status='different'), dict(differences=['sequence'])):
            with self.subTest(change=patch), self.assertRaises(ValueError):
                drift([row], [dict(row, **patch)])
        with self.assertRaises(ValueError):
            drift([row, row], [row, row])

    def test_repeated_failures_keep_field_and_event_differences(self):
        peer = dict(sequence=['in:request','out:update','out:reply'], received=2,
                    disk_sha256='a'*64, watch=dict(updates=1, identities=False))
        row = dict(case_id='watch', node=deepcopy(peer), rust=peer, status='different')
        changed = deepcopy(row)
        changed['rust']['sequence'].append('out:update')
        changed['rust'].update(received=3, disk_sha256='b'*64, watch=dict(updates=2,identities=0))
        changed['node']['watch']['identities'] = True
        self.assertEqual(drift([row], [changed]), {
            'node.fields':['watch'], 'rust.events':['watch'],
            'node.watch.identities':['watch'], 'rust.watch.identities':['watch'],
            'rust.watch.updates':['watch'], 'rust.disk_sha256':['watch'], 'rust.received':['watch']})

    def test_error_observation_is_ordered(self):
        peer = dict(sequence=['in:audio_played','in:ping','out:rpc_error','out:pong'])
        before = dict(case_id='played',node=peer,rust=peer,status='different')
        after = deepcopy(before)
        after['rust'] = dict(sequence=[*peer['sequence'][:2],'out:pong','out:rpc_error'])
        self.assertEqual(drift([before],[after]), {'rust.order':['played']})
        with self.assertRaises(ValueError):
            ledger.verify(ledger.execution([before]), ledger.execution([after]))
        with self.assertRaises(ValueError):
            drift([before],[])

    @unittest.skipUnless(os.environ.get('RP13L_ORDER_CLI'), 'requires staged CLI for two full SDK cycles')
    def test_real_repeat_and_negative_controls(self):
        cli = Path(os.environ['RP13L_ORDER_CLI']).resolve(strict=True)
        self.assertEqual(cli.name,build.CLI)
        fingerprint = profiles.file_hash(cli)
        plans, _ = profiles.profiles()
        for version, profile in plans.items():
            with self.subTest(version=version):
                first, second = cycle(profile,cli), cycle(profile,cli)
                self.assertEqual(profiles.file_hash(cli), fingerprint)
                controls = scope.services(version,{r['case_id']:r for r in first})
                self.assertEqual(sum(map(len,controls.values())),12)
                expected = ledger.execution(first)
                observed = ledger.execution(second)
                changes = drift(first,second)
                print('repeat',version,len(first),{k:len(v) for k,v in changes.items()},flush=True)
                print('workspace timestamps', version, workspace_summary(first),
                      workspace_summary(second), flush=True)
                for key, ids in changes.items():
                    if key.endswith(('.order','.events')):
                        peer = key.split('.')[0]
                        for before, after in zip(first,second,strict=True):
                            if before['case_id'] in ids:
                                print(key,before['case_id'],before[peer]['sequence'],after[peer]['sequence'])
                if changes:
                    with self.assertRaises(ValueError):
                        ledger.verify(expected,observed)
                else:
                    ledger.verify(expected,observed)
                for change in ('missing','extra-event','order','direction'):
                    mutated = deepcopy(first)
                    target = next(r for r in mutated if r['scenario']=='played-retry')
                    sequence = target['rust']['sequence']
                    self.assertGreaterEqual(len(sequence),2)
                    if change == 'missing':
                        mutated.remove(target)
                    elif change == 'extra-event':
                        sequence.append('out:unexpected')
                    elif change == 'order':
                        sequence.reverse()
                    else:
                        self.assertTrue(sequence[0].startswith('in:'))
                        sequence[0] = 'out:' + sequence[0][3:]
                    with self.subTest(change=change), self.assertRaises(ValueError):
                        ledger.verify(expected,ledger.execution(mutated))
                for field in ('timestamp_format', 'disk_sha256'):
                    mutated = deepcopy(first)
                    target = min((r for r in mutated if r.get('journey') == 'workspace-watch'),
                                 key=lambda r: r['status'] != 'different')
                    rust = target['rust']
                    if field == 'timestamp_format':
                        rust['workspace'][field] = ('millis' if rust['workspace'][field] != 'millis'
                                                    else 'submillis')
                        path = 'rust.workspace.timestamp_format'
                    else:
                        digest = rust[field]
                        self.assertEqual(len(digest), 64)
                        rust[field] = ('1' if digest[0] == '0' else '0') + digest[1:]
                        path = 'rust.disk_sha256'
                    with self.subTest(field=field):
                        self.assertEqual(drift(first, mutated), {
                            'rust.fields': [target['case_id']], path: [target['case_id']]})
                        with self.assertRaises(ValueError):
                            ledger.verify(expected, ledger.execution(mutated))
