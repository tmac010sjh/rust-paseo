"""Negative controls for the host ls receipts used to review a fresh draft."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import evidence, host_actions, host_peer, review
from scripts.product_cases.extensions.test_host_actions import check_hosts, permission_mutations
from scripts.product_cases.extensions.test_ledger import host_rows
from scripts.product_cases.extensions import render_history


def mutations(rows):
    yield from permission_mutations(rows)
    for step in ('format-cli', 'format-table'):
        yield 'missing-' + step, [r for r in rows if r['step'] != step]
    for step, other in (('default', 'no-headers'), ('fields-empty', 'fields-live')):
        changed = deepcopy(rows)
        listing = {r['step']: r for r in changed if r['path'] == 'host.ls'}
        for key in ('node', 'rust', 'differences'):
            listing[step][key], listing[other][key] = listing[other][key], listing[step][key]
        yield 'swap-' + step, changed

    for step, name in (('default', 'args'), ('quiet', 'quiet-output'), ('fields-live', 'json-output'),
                       ('default', 'default-output'), ('format-cli', 'alias-output'),
                       ('format-table', 'control-output'), ('format-cli', 'extra-event'),
                       ('refused', 'error'), ('json', 'differences'), ('fields-absent', 'client')):
        changed = deepcopy(rows)
        row, = [r for r in changed if r['path'] == 'host.ls' and r['step'] == step]
        if name == 'args':
            row['args'].append('--quiet')
        elif name == 'extra-event':
            row['rust']['trace'].append(dict(type='unexpected', sha256=evidence.DIGEST('unexpected')))
        elif name == 'error':
            row['rust']['stderr'] = row['rust']['stdout']
        elif name == 'client':
            row['node']['client_change'] = 'created'
        elif name == 'differences':
            row['differences'] = []
            yield name, changed
            continue
        else:
            for side in ('node', 'rust'):
                row[side]['stdout'] = evidence.DIGEST('unexpected output')
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, changed


class HostListOutput(unittest.TestCase):
    def test_table_alias_and_control_run_after_default_without_help(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            with self.subTest(version=version):
                cases = host_actions.cases(version)
                start = next(i for i, case in enumerate(cases) if case['step'] == 'default')
                expected = [dict(case_id=f'rp13l.extensions.host.ls.{step}.{tag}.r1',
                                 path='host.ls', step=step, args=['--home', './home', 'host', 'ls', *flags])
                            for step, flags in (('default', []), ('format-cli', ['--format=cli']),
                                                ('format-table', ['--format=table']))]
                self.assertEqual(cases[start:start + 3], expected)
                rows = host_rows(version)
                check_hosts(version, rows)
                for side in ('node', 'rust'):
                    default = rows[start][side]
                    self.assertEqual([event['type'] for event in default['trace']],
                                     ['hello', 'status', 'hosts.list.request', 'hosts.list.response'])
                    for other in rows[start + 1:start + 3]:
                        self.assertEqual(other[side], default)
                # Identical outputs cannot establish which spelling actually ran.
                rows[start + 1]['args'] = rows[start + 2]['args']
                with patch.dict(host_peer.LIST_ARGS, {'format-cli': ['--format=table']}):
                    for verify in (host_actions.blocked, check_hosts):
                        with self.subTest(check=verify.__name__), self.assertRaises(ValueError):
                            verify(version, rows)

    def test_permission_cases_change_only_the_array_before_recovery(self):
        _, _, fields, _ = render_history.fixture('host')
        hosts = fields['directory']['hosts']
        live = host_peer.list_directory(hosts, 'fields-live')
        variants = {
            'fields-null-permissions': None,
            'fields-unknown-permission': ['workspace.read', 'fixture.unknown', 'daemon.read'],
        }
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            with self.subTest(version=version):
                steps = ('fields-absent', 'fields-empty', *variants, 'fields-live')
                cases = [case for case in host_actions.cases(version) if case['step'].startswith('fields-')]
                self.assertEqual(cases, [dict(case_id=f'rp13l.extensions.host.ls.{step}.{tag}.r1',
                                              path='host.ls', step=step,
                                              args=['--home', './home', 'host', 'ls', '--json']) for step in steps])
                for step, permissions in variants.items():
                    expected = deepcopy(live)
                    expected['hosts'][0]['permissions'] = permissions
                    self.assertEqual(host_peer.list_directory(hosts, step), expected)
                self.assertEqual(host_peer.list_directory(hosts, 'fields-live'), live)

    def test_joint_output_changes_cannot_keep_the_same_verdict(self):
        for version in review.VERSIONS:
            original = host_rows(version)
            check_hosts(version, original)
            for change, altered in mutations(original):
                for verify in (host_actions.blocked, check_hosts):
                    with self.subTest(version=version, change=change, check=verify.__name__), self.assertRaises(ValueError):
                        verify(version, altered)
