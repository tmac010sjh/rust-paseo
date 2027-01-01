"""Host presentation must reach the requested RPC without weakening the public output checks."""
from copy import deepcopy
from itertools import chain
import os
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import action_peer, cli_peer, evidence, host_actions, host_peer, profiles, regression, review
from scripts.product_cases.extensions import test_host_list_directory as directory
from scripts.product_cases.extensions import test_host_list_handshake as handshake
from scripts.product_cases.extensions.test_host_list_public import check_public_list
import extension_actions
import extension_lists
from scripts.product_cases.extensions import render_history


def check_hosts(version, rows):
    """Recount capability refusals, the write, the rejection and recovery without the collector."""
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
    steps = ('missing', 'disabled', 'first', 'refused', 'retry')
    listing = rows[len(steps):]
    check_list(tag, listing)
    # Each journey starts in its own empty home. The same two denials precede
    # the first RPC, so only reuse the list baselines after verifying them.
    baseline = {row['step']: row for row in listing}
    _, args, calls, _, _ = next(c for c in render_history.host_contracts() if c[0] == 'host.add')
    (request, (kind, fields)), = calls
    query = dict(request, requestId='$request-1')
    host = regression.host_summary(fields['host'])
    success = dict(type=kind, payload=dict(requestId=query['requestId'], host=host))
    for step, row in zip(steps, rows[:len(steps)], strict=True):
        expected = dict(case_id=f'rp13l.extensions.host.add.{step}.{tag}.r1', step=step, path='host.add',
                        args=['--home', './home', 'host', 'add', *args, '--json'])
        for side in ('node', 'rust'):
            if step in ('missing', 'disabled'):
                expected[side] = baseline[step][side]
                continue
            original = baseline['json'][side]
            refused = step == 'refused'
            reply = refusal(query) if refused else success
            trace = [*original['trace'][:2], *action_peer.trace([query, reply])]
            expected[side] = dict(original, trace=trace, stdout=directory.output(host))
            if refused:
                expected[side].update(exit=1, stdout=action_peer.fingerprint(b''),
                                      stderr=refusal_output(reply, side == 'node'))
        expected['differences'] = evidence.delta(expected['node'], expected['rust'])
        if profiles.catalog.digest(row) != profiles.catalog.digest(expected):
            raise ValueError('wrong host add receipt: ' + expected['case_id'])


def refusal(query):
    payload = dict(requestId=query['requestId'], requestType=query['type'],
                   code='action_refused', error='Fixture refused')
    return dict(type='rpc_error', payload=payload)


def refusal_output(reply, node):
    payload = reply['payload']
    error = dict(code=payload['code'], message=payload['error'])
    if node:
        kind = payload['requestType']
        error = dict(name='DaemonRpcError', requestId=payload['requestId'], requestType=kind,
                     code=payload['code'], serverId='rp13l-server', userMessage=payload['error'],
                     message=f'Fixture refused requestType={kind} code=action_refused')
    return directory.output(dict(error=error))


def list_stdout(step, hosts, node):
    if step not in ('default', 'no-headers', 'quiet'):
        return directory.output(hosts)
    fmt = {'default': 'table', 'no-headers': 'body', 'quiet': 'ids'}[step]
    text = extension_lists.render('host', hosts, fmt)
    if node and step != 'quiet':
        # The public five-column formatter leaves STATUS unpadded. Node pads
        # both headings to eight characters for these two disabled hosts.
        suffixes = ['  ' + h['source']['id'] + '/' + h['source']['key'] for h in hosts]
        if step == 'default':
            suffixes.insert(0, '    SOURCE  ')
        text = '\n'.join(line + suffix for line, suffix in zip(text.splitlines(), suffixes, strict=True))
    return action_peer.fingerprint((text + '\n').encode())


def client_hello(version, side):
    """Rebuild the client frame before any server_info, independent of the peer and ledger."""
    frame = dict(type='hello', protocolVersion=1, clientType='cli')
    # paseo-cli/src/client.rs and the two Node CLI connection bundles.
    caps = dict(selective_agent_timeline=True, owned_subscriptions=True, agent_active_turn_behaviors=True)
    if side == 'rust':
        return dict(frame, clientId='rust-cli-$pid', capabilities=caps)
    caps.update(dict.fromkeys((
        'terminal_chunked_replay', 'binary_chunking_v1', 'hello_rejection', 'all_providers',
        'reasoning_merge_enum', 'custom_mode_icons', 'terminal_reflowable_snapshot', 'provider_subagents',
        'projected_subagent_timeline', 'project_updates', 'compact_provider_snapshots',
        'provider_snapshot_references', 'timeline_replacement_invalidation', 'timeline_notifications',
        'plugin_timeline_items', 'workspace_setup_blocked', 'workspace_setup_observation',
        'plugin_binary_payloads', 'background_agents', 'explicit_event_subscriptions',
    ), True))
    if version == '0.21.0':
        caps.update(evolvable_hello_rejection=True, timeline_rewind_operations=True,
                    timeline_provider_switches=True, workspace_waiting_status=True)
        frame['clientInfo'] = dict(appKind='cli', name='$hostname', platform='linux', osName='Linux')
    return dict(frame, clientId='$file', appVersion=version, capabilities=caps)


def check_list(tag, rows):
    """Rebuild the baseline before using it for directory and handshake controls."""
    online = '2026-01-02T03:04:05.000Z'
    field_steps = {
        'fields-absent': (),
        'fields-empty': (None, [], None),
        'fields-null-permissions': ('0.21.0', None, online),
        'fields-unknown-permission': ('0.21.0', ['workspace.read', 'fixture.unknown', 'daemon.read'], online),
        'fields-live': ('0.21.0', ['workspace.read', 'daemon.read'], online),
    }
    table = {'default': [], 'format-cli': ['--format=cli'], 'format-table': ['--format=table']}
    steps = (*table, 'no-headers', 'quiet', 'json', 'refused', 'retry', *field_steps)
    split = 2 + len(steps)
    if len(rows) < split:
        raise ValueError('missing dual host list receipts')
    flags = {**table, 'no-headers': ['--no-headers'], 'quiet': ['--quiet']}
    status = handshake.greetings(tag)['hello-retry']
    request, kind, fields, _ = render_history.fixture('host')
    query = dict(request, requestId='$request-1')
    config = dict(sha256=directory.output(action_peer.initial('$listen')), hostnames='$absent')
    empty = action_peer.fingerprint(b'')
    for step, row in zip(steps, rows[2:split], strict=True):
        expected = dict(case_id=f'rp13l.extensions.host.ls.{step}.{tag}.r1', step=step, path='host.ls',
                        args=['--home', './home', 'host', 'ls', *flags.get(step, ['--json'])])
        refused = step == 'refused'
        if refused:
            reply = refusal(query)
        else:
            hosts = [regression.host_summary(h) for h in fields['directory']['hosts']]
            if step in field_steps:
                hosts[0].update(enabled=True, status='online', lastOnlineAt=online)
                if values := field_steps[step]:
                    hosts[0].update(zip(('version', 'permissions', 'connectedAt'), values, strict=True))
            result = dict(self=dict(serverId='rp13l-server', label='manager'), hosts=hosts)
            reply = dict(type=kind, payload=dict(requestId=query['requestId'], directory=result))
        for side in ('node', 'rust'):
            node = side == 'node'
            hello = client_hello(status['version'], side)
            trace = action_peer.trace([hello, dict(type='status', payload=status), query, reply])
            invalid = not node and step in ('fields-null-permissions', 'fields-unknown-permission')
            out = err = empty
            if refused:
                err = refusal_output(reply, node)
            elif invalid:
                err = directory.output(dict(error=dict(code='PROTOCOL_ERROR', message='Invalid host registration')))
            else:
                out = list_stdout('default' if step in table else step, result['hosts'], node)
            client = 'private' if node else 'absent'
            expected[side] = dict(exit=int(refused or invalid), stdout=out, stderr=err, trace=trace,
                                  config_before=config, config_after=config, config_change='same',
                                  client_before=client, client_after=client, client_change='same')
        expected['differences'] = evidence.delta(expected['node'], expected['rust'])
        if profiles.catalog.digest(row) != profiles.catalog.digest(expected):
            raise ValueError('wrong host list receipt: ' + expected['case_id'])
    baseline = rows[2 + steps.index('json')]
    end = split + len(directory.STEPS)
    directory.check_directory(tag, rows[split:end], baseline)
    handshake.check_handshakes(tag, [*rows[:2], *rows[end:]], baseline)


def permission_mutations(rows):
    null, unknown, live = 'fields-null-permissions', 'fields-unknown-permission', 'fields-live'
    for step in (null, unknown):
        yield 'missing-' + step, [row for row in rows if row['step'] != step]
    for step, other in ((null, unknown), (unknown, live), (live, unknown)):
        changed = deepcopy(rows)
        index = {row['step']: row for row in changed}
        for key in ('node', 'rust', 'differences'):
            index[step][key] = index[other][key]
        yield step + '-as-' + other, changed

    empty = host_actions.list_hosts(live)
    empty[0]['permissions'] = []
    for step, side, field, value in (
        (null, 'node', 'stdout', directory.output(empty)),
        (unknown, 'node', 'stdout', directory.output(host_actions.list_hosts(live))),
        (unknown, 'rust', 'exit', True),
        (null, 'rust', 'stderr', action_peer.fingerprint(b'')),
    ):
        changed = deepcopy(rows)
        row, = [r for r in changed if r['step'] == step]
        row[side][field] = value
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield (step, side, field), changed


class HostActions(unittest.TestCase):
    def check_client_hellos(self, version, rows):
        other = {'0.21.0': '0.18.2', '0.18.2': '0.21.0'}[version]
        original = {side: action_peer.hello(version, side) for side in ('node', 'rust')}
        for side, frame in original.items():
            self.assertEqual(profiles.catalog.digest(frame),
                             profiles.catalog.digest(client_hello(version, side)))
        for change in ('extra', 'disabled', 'numeric', 'missing', 'other-version', 'other-info'):
            frames = deepcopy(original)
            rust = frames['rust']['capabilities']
            node = frames['node']
            if change == 'extra':
                rust['all_providers'] = True
            elif change == 'disabled':
                rust['selective_agent_timeline'] = False
            elif change == 'numeric':
                rust['agent_active_turn_behaviors'] = 1
            elif change == 'missing':
                del node['capabilities']['plugin_binary_payloads']
            elif change == 'other-version':
                node['capabilities'] = action_peer.hello(other, 'node')['capabilities']
            else:
                node.pop('clientInfo', None)
                if info := action_peer.hello(other, 'node').get('clientInfo'):
                    node['clientInfo'] = info

            # Rebuild every trace with the changed peer, including refusals and retries.
            altered = deepcopy(rows)
            with patch.object(action_peer, 'hello', lambda _version, side: frames[side]):
                for row in altered:
                    for side in frames:
                        trace = action_peer.contract(version, row, side)
                        self.assertEqual(trace[1:], row[side]['trace'][1:])
                        row[side]['trace'] = trace
                    self.assertEqual(row['differences'], evidence.delta(row['node'], row['rust']))
                self.assertNotEqual(altered, rows)
                with self.subTest(version=version, change=change, check='ledger'):
                    with self.assertRaisesRegex(ValueError, 'unreviewed host action'):
                        host_actions.blocked(version, altered)
                with self.subTest(version=version, change=change, check='recount'):
                    with self.assertRaisesRegex(ValueError, 'wrong host list receipt'):
                        check_hosts(version, altered)

    def test_client_hello_drift_with_matching_peer(self):
        from scripts.product_cases.extensions.test_ledger import host_rows
        for version in review.VERSIONS:
            rows = host_rows(version)
            check_hosts(version, rows)
            self.check_client_hellos(version, rows)

    def check_add_default(self, version, rows):
        # Changing both the returned registration and its display keeps the
        # Node/Rust delta intact. Neither review may accept an enabled host.
        changed = deepcopy(rows)
        retry, = [r for r in changed if r['path'] == 'host.add' and r['step'] == 'retry']
        host = dict(host_peer.added(), enabled=True, status='offline')
        payload = dict(requestId='$request-1', host=host)
        response = profiles.catalog.digest(dict(type='hosts.add.response', payload=payload))
        for side in ('node', 'rust'):
            retry[side]['trace'][-1]['sha256'] = response
            retry[side]['stdout'] = directory.output(host)
        self.assertEqual(retry['differences'], evidence.delta(retry['node'], retry['rust']))
        for verify in (host_actions.blocked, check_hosts):
            with self.subTest(version=version, enabled=True, check=verify.__name__), self.assertRaises(ValueError):
                verify(version, changed)

    def check_field_mutations(self, version, rows):
        # A common regression in both CLIs would leave the delta unchanged.
        for change in ('version', 'permissions', 'connectedAt', 'permission-order'):
            hosts = host_actions.list_hosts('fields-live')
            if change == 'permission-order':
                hosts[0]['permissions'].reverse()
            else:
                del hosts[0][change]
            altered = deepcopy(rows)
            item, = [row for row in altered if row['step'] == 'fields-live']
            for side in ('node', 'rust'):
                item[side]['stdout'] = action_peer.fingerprint(action_peer.encode(hosts))
            item['differences'] = evidence.delta(item['node'], item['rust'])
            with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                host_actions.blocked(version, altered)
            with self.subTest(version=version, recount=change), self.assertRaises(ValueError):
                check_hosts(version, altered)

    def test_host_capability_is_scoped_and_typed(self):
        for step, expected in [('missing', {}), ('disabled', {'connectedHosts': False}),
                               ('first', {'connectedHosts': True})]:
            case = dict(path='host.add', step=step)
            status = action_peer.status('0.21.0', case)
            self.assertEqual(status['features'].keys(), expected.keys())
            if expected:
                self.assertIs(status['features']['connectedHosts'], expected['connectedHosts'])
            for side in ('node', 'rust'):
                requests = list(action_peer.requests(case, side))
                self.assertEqual([r['type'] for r in requests], ['hosts.add.request'] if step == 'first' else [])
        self.assertNotIn('connectedHosts', action_peer.status('0.21.0', dict(path='run'))['features'])

    def test_changed_public_payload_is_not_silently_replaced(self):
        fields = dict(status='server_info', protocolVersion=1, version='0.21.0')
        for change in (dict(protocolVersion=True), dict(features={}), dict(serverId='other')):
            with self.assertRaises(ValueError):
                host_peer.render_payload('status', {**fields, **change})
        with self.assertRaises(ValueError):
            host_peer.summary(dict(extension_actions.HOST, extra='value'))
        with self.assertRaises(ValueError):
            host_peer.render_payload('hosts.list.response',
                                     dict(requestId='id', directory=dict(self={}, hosts=[])))

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_real_dual_host_add(self):
        cli = os.environ['RP13L_TEST_CLI']
        control = cli_peer.public_host_rejection(cli)
        for patch in (dict(exit_code=True), dict(trace=['hosts.add.request']), dict(unchanged=False),
                      dict(stderr_sha256=control['stdout_sha256'])):
            with self.assertRaises(ValueError):
                cli_peer.check_host_rejection(dict(control, **patch))
        for version in review.VERSIONS:
            legacy = version != profiles.VERSION
            folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
            oracle, _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
            rows = host_actions.execute(version, {'oracle': oracle}, cli)
            check_hosts(version, rows)
            self.check_client_hellos(version, rows)
            directory.check_peer_swaps(self, version, rows)
            self.assertTrue(host_actions.blocked(version, rows))
            self.check_field_mutations(version, rows)
            self.check_add_default(version, rows)
            for change, altered in chain(directory.mutations(rows), permission_mutations(rows)):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    host_actions.blocked(version, altered)
                with self.subTest(version=version, recount=change), self.assertRaises(ValueError):
                    check_hosts(version, altered)
            self.assertEqual(rows[0]['rust']['stderr'], control['stderr_sha256'])
            listing = {row['step']: row for row in rows if row['path'] == 'host.ls'}
            default = listing['default']
            for step, side, field, value in (
                ('default', 'node', 'stdout', default['rust']['stdout']),
                ('default', 'rust', 'stdout', listing['no-headers']['rust']['stdout']),
                ('disabled', 'rust', 'trace', default['rust']['trace']),
                ('default', 'node', 'trace', [*default['node']['trace'], dict(type='extra')]),
                ('quiet', 'rust', 'exit', False),
                ('refused', 'node', 'stderr', rows[3]['node']['stderr']),
                ('retry', 'rust', 'trace', listing['refused']['rust']['trace']),
                ('json', 'node', 'config_change', 'replaced'),
                ('fields-empty', 'node', 'stdout', listing['fields-absent']['node']['stdout']),
                ('fields-live', 'rust', 'trace', listing['fields-empty']['rust']['trace']),
            ):
                changed = deepcopy(rows)
                item, = [r for r in changed if r['case_id'] == listing[step]['case_id']]
                item[side][field] = value
                item['differences'] = evidence.delta(item['node'], item['rust'])
                with self.subTest(version=version, step=step, side=side, field=field), self.assertRaises(ValueError):
                    host_actions.blocked(version, changed)
                with self.subTest(version=version, recount=step, side=side, field=field), self.assertRaises(ValueError):
                    check_hosts(version, changed)
            for bad in (rows[:-1], rows[::-1], [rows[0], *rows[:-1]]):
                with self.assertRaises(ValueError):
                    host_actions.blocked(version, bad)
            for name in ('node', 'rust'):
                for key, value in (('trace', rows[1][name]['trace']), ('exit', False),
                                   ('client_change', 'created'), ('config_change', 'replaced')):
                    changed = deepcopy(rows)
                    changed[2][name][key] = value
                    with self.assertRaises(ValueError):
                        host_actions.blocked(version, changed)
                changed = deepcopy(rows)
                changed[2][name]['trace'][1]['sha256'] = rows[0][name]['trace'][1]['sha256']
                with self.assertRaises(ValueError):
                    host_actions.blocked(version, changed)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_real_host_rendering(self):
        binary = os.environ['RP13L_TEST_CLI']
        controls = cli_peer.public_list_rejections(binary)
        check_public_list(controls)
        # The diagnostic must leave the two public positive probes intact.
        for control in controls:
            source = control['source']
            case, = [c for c in render_history.list_cases() if c[0]['case_id'] == source]
            with self.subTest(source=source), self.assertRaises(RuntimeError) as caught:
                render_history.probe(binary, *case)
            self.assertEqual(str(caught.exception), 'Rust render exchange failed: ' + source)
        cases = [case for case in (*render_history.action_cases(), *render_history.list_cases())
                 if case[0]['args'][0] == 'host']
        self.assertEqual(len(cases), 7 * len(extension_lists.STEPS))
        rows = []
        for case in cases:
            row = cli_peer.render(binary, *case)
            rows.append(row)
            self.assertTrue(row['unchanged'], row['case_id'])
            self.assertEqual(row['exit_code'], int(row['scenario'] == 'refused'), row['case_id'])
        extension_lists.check_rendering(rows, cases)
        # Complete summaries change the serialized output. Never promote those
        # rows to matches just because the request and receipt succeeded.
        for row in rows:
            drift = {'json', 'yaml', 'override', 'recovered'}
            if row['behavior_id'] != 'rust:cli:host.ls':
                drift.update(('default', 'table', 'alias', 'no-headers', 'no-color'))
            self.assertIs(row['assertion_ok'], row['scenario'] not in drift, row['case_id'])
            regression.project(row)

        # A different unexpected output still fails the public assertion. The exact
        # observation must also fail review even with a valid new evidence digest.
        for path, scenario, output in (
            ('host.add', 'default', b'registrationId: h2\n'),
            ('host.update', 'json', action_peer.encode(dict(label='', registrationId='h1'))),
            ('host.ls', 'yaml', b'-\n  "registrationId": "h2"\n'),
        ):
            changed = next(r.copy() for r in rows if r['behavior_id'] == 'rust:cli:' + path
                           and r['scenario'] == scenario)
            self.assertFalse(changed['assertion_ok'])
            del changed['evidence_sha256']
            changed['stdout_sha256'] = action_peer.fingerprint(output)
            changed['evidence_sha256'] = regression.digest(changed)
            with self.subTest(path=path), self.assertRaises(ValueError):
                regression.project(changed)
