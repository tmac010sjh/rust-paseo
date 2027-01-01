"""Recount host list handshakes separately from directory errors."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import action_peer, evidence, host_actions, profiles


def greetings(tag):
    version = {'v021': '0.21.0', 'v0182': '0.18.2'}[tag]
    base = dict(status='server_info', protocolVersion=1, version=version)
    manager = dict(base, serverId='rp13l-server')
    enabled = dict(connectedHosts=True)
    return {
        'missing': dict(manager, features={}),
        'disabled': dict(manager, features=dict(connectedHosts=False)),
        'hello-public': base,
        'hello-capability': dict(base, features=enabled),
        'hello-manager': manager,
        'hello-number': dict(manager, features=dict(connectedHosts=1)),
        'hello-retry': dict(manager, features=enabled),
    }


def check_handshakes(tag, rows, baseline):
    for (step, info), row in zip(greetings(tag).items(), rows, strict=True):
        expected = dict(case_id=f'rp13l.extensions.host.ls.{step}.{tag}.r1', step=step,
                        path='host.ls', args=['--home', './home', 'host', 'ls', '--json'])
        status = dict(type='status', sha256=profiles.catalog.digest(dict(type='status', payload=info)))
        for side in ('node', 'rust'):
            original = baseline[side]
            if step == 'hello-retry':
                expected[side] = original
                continue
            node = side == 'node'
            if node and 'serverId' not in info:
                error = dict(code='DAEMON_UNREACHABLE', message='Cannot connect to daemon at home $home: Connection timed out',
                             details='Start with: paseo daemon start --home "$home"')
            elif info.get('features', {}).get('connectedHosts') is True:
                error = dict(code='server_id_mismatch', message='Missing or invalid selected host identity')
            else:
                message = 'Update the managing daemon to use connected hosts'
                if not node:
                    message = 'CLI stopped before the host request. ' + message + ' (connectedHosts).'
                error = dict(code='unsupported_capability', message=message)
            expected[side] = dict(original, exit=1, trace=[original['trace'][0], status],
                                  stdout=action_peer.fingerprint(b''),
                                  stderr=action_peer.fingerprint(action_peer.encode(dict(error=error))))
            if node and step == 'missing':
                expected[side].update(client_before='absent', client_change='created')
        expected['differences'] = evidence.delta(expected['node'], expected['rust'])
        if profiles.catalog.digest(row) != profiles.catalog.digest(expected):
            raise ValueError('wrong host handshake receipt: ' + expected['case_id'])


class HostListHandshake(unittest.TestCase):
    def test_inputs_and_queries_for_both_versions(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            cases = [case for case in host_actions.cases(version) if case['path'] == 'host.ls']
            with self.subTest(version=version):
                selected = [case for case in cases if case['step'] in greetings(tag)]
                self.assertEqual([case['step'] for case in selected], list(greetings(tag)))
                for case, info in zip(selected, greetings(tag).values(), strict=True):
                    self.assertEqual(profiles.catalog.digest(action_peer.status(version, case)),
                                     profiles.catalog.digest(info))
                    for side in ('node', 'rust'):
                        requests = [dict(type='hosts.list.request')] if case['step'] == 'hello-retry' else []
                        self.assertEqual(list(action_peer.requests(case, side)), requests)

    def test_recount_rejects_joint_status_swaps(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            rows = {}
            for case in host_actions.cases(version):
                if case['path'] == 'host.ls':
                    node, rust = (host_actions.expected(version, case, side) for side in ('node', 'rust'))
                    rows[case['step']] = dict(case, node=node, rust=rust, differences=evidence.delta(node, rust))
            receipts = [rows[step] for step in greetings(tag)]
            check_handshakes(tag, receipts, rows['json'])
            for first, second in ((0, 1), (2, 3), (4, 5), (5, 6)):
                changed = deepcopy(receipts)
                for side in ('node', 'rust'):
                    a, b = (changed[i][side]['trace'] for i in (first, second))
                    a[1], b[1] = b[1], a[1]
                with self.subTest(version=version, first=first), self.assertRaises(ValueError):
                    check_handshakes(tag, changed, rows['json'])

    def test_timeout_binds_both_home_references(self):
        self.assertEqual(action_peer.bind_timeout_home(b'/tmp/a /tmp/a', '/tmp/a'), b'$home $home')
        for bad in (b'$home $home', b'/tmp/a /tmp/b', b'/tmp/a /tmp/a $home'):
            with self.assertRaises(ValueError):
                action_peer.bind_timeout_home(bad, '/tmp/a')
