"""Independent checks of the redacted bytes and ordered send journey."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import action_peer, evidence, profiles, send_contract
from cli_config import encode, fingerprint
import extension_actions


def check_sends(version, rows):
    # No collector classification or precomputed differences are used to decide the outcome.
    cases = [case for case in extension_actions.cases() if case[0]['behavior_id'] == 'rust:cli:agent.send']
    info = dict(type='status', payload=dict(status='server_info', protocolVersion=1, serverId='rp13l-server',
                                           version=version, features=dict(nonAgentMessageQueue=True)))
    if len(cases) != 12:
        raise ValueError('incomplete public send plan')
    for (meta, _, outputs), row in zip(cases, rows, strict=True):
        if (row['case_id'], row['case_sha256']) != (meta['case_id'], meta['case_sha256']):
            raise ValueError('substituted send case')
        scenario = meta['scenario']
        refused = scenario == 'refused'
        quiet = scenario in ('quiet', 'short-quiet')
        node, rust = row['node'], row['rust']
        for side, result in [('node', node), ('rust', rust)]:
            lookup = [] if side == 'node' else ['fetch_agent_request', 'fetch_agent_response']
            end = 'rpc_error' if refused else 'send_agent_message_response'
            trace = result['trace']
            if ([item['type'] for item in trace] != ['hello', 'status', *lookup, 'send_agent_message_request', end]
                    or trace[1]['sha256'] != profiles.catalog.digest(info)
                    or trace[-2]['target'] != ('short' if side == 'node' else 'full')
                    or type(result['exit']) is not int or result['exit'] != int(refused)
                    or result['config_change'] != 'same' or result['config_before'] != result['config_after']
                    or result['client_before'] != 'absent'
                    or result['client_after'] != ('private' if side == 'node' else 'absent')
                    or result['client_change'] != ('created' if side == 'node' else 'same')):
                raise ValueError('unexpected send exchange or disk change')
        if (node['trace'][-1] != rust['trace'][-1] or node['trace'][0] == rust['trace'][0]
                or (rust['exit'], rust['stdout'], rust['stderr']) != outputs
                or (node['stdout'] == rust['stdout']) != (quiet or refused)
                or (node['stderr'] == rust['stderr']) != (not refused)):
            raise ValueError('unexpected send projection')


class SendContract(unittest.TestCase):
    def test_preserve_the_exact_rejection_request(self):
        key = '00000000-0000-4000-8000-000000000001'
        marker = b'$request-1'
        raw = encode(dict(requestId=key))
        self.assertEqual(action_peer.bind_streams(b'', raw, [key]), (b'', encode(dict(requestId='$request-1'))))
        for out, err in ((marker, raw), (b'', marker), (b'', raw + marker)):
            with self.assertRaises(ValueError):
                action_peer.bind_streams(out, err, [key])

    def test_same_mismatch_cannot_hide_changed_bytes(self):
        rows = send_contract.expected_rows(profiles.VERSION)
        # All these are still "different" from the Rust fixture and must fail individually.
        for scenario, raw in [
            ('json', encode(dict(agentId=extension_actions.AGENT, status='queued',
                                 activeTurnBehavior='queue', message='Later'))),
            ('override', encode(dict(agentId='abcdeff', status='queued', activeTurnBehavior=True, message='Later'))),
            ('recovered', encode(dict(status='queued', agentId='abcdeff', activeTurnBehavior='queue', message='Later'))),
            ('refused', encode(dict(error=dict(code='action_refused', requestId='stale')))),
            ('yaml', b'agentId: abcdeff\nstatus: queued\nactiveTurnBehavior: queue\nmessage: Later\n'),
            ('no-headers', b'abcdeff       queued        Later\n'),
        ]:
            changed = deepcopy(rows)
            row = next(r for r in changed if r['scenario'] == scenario)
            row['node']['stderr' if scenario == 'refused' else 'stdout'] = fingerprint(raw)
            self.assertEqual(row['differences'], evidence.delta(row['node'], row['rust']))
            with self.subTest(scenario=scenario), self.assertRaises(ValueError):
                send_contract.blocked(profiles.VERSION, changed)

    def test_incomplete_stale_or_unbound_evidence(self):
        rows = send_contract.expected_rows(profiles.VERSION)
        other = send_contract.expected_rows(profiles.LEGACY_VERSION)
        for bad in (None, [], rows[:-1], rows[::-1], [rows[0], *rows[:-1]], other):
            with self.assertRaises(ValueError):
                send_contract.blocked(profiles.VERSION, bad)
        for field, value in [('exit', False), ('client_after', 'absent'), ('config_change', 'replaced'),
                             ('trace', other[0]['node']['trace']), ('trace', rows[0]['node']['trace'] * 2)]:
            changed = deepcopy(rows)
            changed[0]['node'][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                send_contract.blocked(profiles.VERSION, changed)
        for field in ('case_sha256', 'output_difference', 'differences'):
            changed = deepcopy(rows)
            del changed[0][field]
            with self.assertRaises(ValueError):
                send_contract.blocked(profiles.VERSION, changed)
