"""A shared stop command and a successful exit do not prove an idle no-op."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, audit, evidence, profiles, regression
from cli_config import encode, fingerprint
from extension_lists import check_request

AGENT = peer.AGENT['id']
PATHS = ('stop', 'agent.stop')
STEPS = ('refused', 'retry', 'idle')
LIST = 'fetch_agents_request'
GET = 'fetch_agent_request'
CANCEL = 'cancel_agent_request'


def cases(version, path):
    for step in STEPS:
        yield dict(case_id=evidence.case_id(version, f'cli.{path}.{step}'), path=path, step=step,
                   args=['--home', './home', *path.split('.'), AGENT[:7], '--json'], tty=False)


def exchange(listener, proc, version, case, side, client, ids):
    idle = dict(peer.AGENT, status='idle')
    agent = idle if case['step'] == 'idle' else peer.AGENT
    checkout = dict(cwd=agent['cwd'], isGit=False, currentBranch=None, remoteUrl=None,
                    worktreeRoot=None, isPaseoOwnedWorktree=False, mainRepoRoot=None)
    project = dict(projectKey='p-one', projectName='fixture', checkout=checkout)
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        peer.upgrade(stream, conn)
        hello, identity = peer.read_hello(stream, proc.pid, version, side, client)
        peer.reply(conn, 'status', status='server_info', protocolVersion=1, version=version,
                   serverId='rp13l-server')
        trace = [profiles.catalog.digest(hello), 'server_info']
        # Observe whether the CLI actually cancels, including on an idle snapshot.
        while stream.peek(1)[:1] not in (b'', b'\x88'):
            frame = peer.receive(stream)
            message = frame['message']
            key, kind = message['requestId'], message['type']
            valid = peer.UUID.fullmatch(key) if side == 'node' else key == f'cli-{proc.pid}-{len(trace) // 2}'
            if not valid or key in ids or len(trace) > 6:
                raise ValueError('unexpected stop request or ID')
            ids.add(key)
            if kind == LIST:
                request = dict(type=LIST, filter=dict(includeArchived=True))
                response = 'fetch_agents_response'
                payload = dict(entries=[dict(agent=agent, project=project)],
                               pageInfo=dict(hasMore=False, nextCursor=None, prevCursor=None))
            elif kind == GET:
                request = dict(type=GET, agentId=AGENT[:7])
                response, payload = 'fetch_agent_response', dict(agent=agent, error=None)
            elif kind == CANCEL:
                request = dict(type=CANCEL, agentId=AGENT)
                if case['step'] == 'refused':
                    response = 'rpc_error'
                    payload = dict(requestType=CANCEL, code='action_refused', error='Fixture refused')
                else:
                    response, payload = 'cancel_agent_response', dict(agentId=AGENT, agent=idle, error=None)
            else:
                raise ValueError('unknown stop operation')
            check_request(frame, request, key, None)
            peer.reply(conn, response, requestId=key, **payload)
            reply = dict(type=response, status=agent['status']) if kind in (LIST, GET) else response
            trace.extend((request, reply))
        # bind_streams rejects a literal placeholder before folding the actual process prefix.
        return [f'cli-{proc.pid}-'] if side == 'rust' else [], trace, identity


def collect(version, oracle, cli):
    node, base = oracle
    rows = []
    for path in PATHS:
        batch = list(cases(version, path))
        left = peer.execute([node, base / 'cli/bin/paseo'], version, 'node', batch, render_exchange=exchange)
        right = peer.execute([cli], version, 'rust', batch, render_exchange=exchange)
        for case, a, b in zip(batch, left, right, strict=True):
            rows.append(dict(case, node=a, rust=b, differences=evidence.delta(a, b)))
    return rows


def expected(version, side, step):
    node = side == 'node'
    state = 'idle' if step == 'idle' else 'running'
    trace = [profiles.catalog.digest(peer.hello(version, side)), 'server_info']
    if node:
        trace.extend([dict(type=LIST, filter=dict(includeArchived=True)),
                      dict(type='fetch_agents_response', status=state)])
    trace.extend([dict(type=GET, agentId=AGENT[:7]), dict(type='fetch_agent_response', status=state)])
    refused = step == 'refused'
    if not node or step != 'idle':
        trace.extend([dict(type=CANCEL, agentId=AGENT), 'rpc_error' if refused else 'cancel_agent_response'])

    ids = [] if refused or (node and step == 'idle') else [AGENT]
    out, err = encode(dict(stoppedCount=len(ids), agentIds=ids)), b''
    if refused and node:
        err = (f'Warning: Failed to stop agent {AGENT[:7]}: Fixture refused '
               'requestType=cancel_agent_request code=action_refused\n').encode()
    elif refused:
        out = b''
        err = regression.refusal('$PID').replace(b'cli-$PID-', b'$request-1')
    disk = dict(sha256=fingerprint(encode(peer.initial('$listen'))), hostnames='$absent')
    created = node and refused
    return dict(trace=trace, exit=int(refused and not node), stdout=fingerprint(out), stderr=fingerprint(err),
                client_before='private' if node and not created else 'absent',
                client_after='private' if node else 'absent', client_change='created' if created else 'same',
                config_before=disk, config_after=disk, config_change='same')


def check(version, rows):
    plan = [case for path in PATHS for case in cases(version, path)]
    if len(rows) != len(plan):
        raise ValueError('incomplete stop evidence')
    for case, row in zip(plan, rows, strict=True):
        a, b = (expected(version, side, case['step']) for side in ('node', 'rust'))
        fields = evidence.delta(row, dict(case, node=a, rust=b, differences=evidence.delta(a, b)))
        if fields:
            raise ValueError(f"wrong stop evidence {case['case_id']} {fields}")


def mutations(rows):
    for offset in (0, len(STEPS)):
        refused, retry, idle = rows[offset:offset + len(STEPS)]
        extra = [*idle['node']['trace'], *retry['node']['trace'][-2:]]
        for name, original, side, field, value in (
            ('silent-refusal', refused, 'node', 'stderr', retry['node']['stderr']),
            ('lost-details', refused, 'rust', 'stderr', retry['rust']['stderr']),
            ('false-success', refused, 'rust', 'exit', 0),
            ('missing-retry', retry, 'node', 'trace', retry['node']['trace'][:-2]),
            ('changed-config', retry, 'rust', 'config_change', 'modified'),
            ('extra-cancel', idle, 'node', 'trace', extra),
            ('hidden-cancel', idle, 'rust', 'trace', idle['rust']['trace'][:-2]),
            ('false-count', idle, 'node', 'stdout', retry['node']['stdout']),
            ('lost-count', idle, 'rust', 'stdout', idle['node']['stdout']),
            ('exit-type', idle, 'rust', 'exit', False),
        ):
            changed = deepcopy(original)
            changed[side][field] = value
            changed['differences'] = evidence.delta(changed['node'], changed['rust'])
            yield (original['path'], name), [changed if r is original else r for r in rows]


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class Stop(unittest.TestCase):
    def test_stop_by_prefix(self):
        plans, _ = profiles.profiles()
        self.assertEqual(tuple(plans), (profiles.VERSION, profiles.LEGACY_VERSION))
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                groups = audit.registrations()[version]['groups']
                self.assertTrue(set(PATHS) <= set(groups['cli']['shared']))
                self.assertIn(CANCEL, groups['route']['shared'])
                self.assertIn('cancel_agent_response', groups['emit']['shared'])
                rows = collect(version, profile['oracle'], cli.path)
                check(version, rows)
                for row in rows:
                    print(row['case_id'], 'node', row['node']['exit'], 'rust', row['rust']['exit'],
                          'different', row['differences'], flush=True)
                for changed in (rows[:-1], rows[::-1], [rows[0], *rows[:-1]]):
                    with self.assertRaisesRegex(ValueError, 'stop evidence'):
                        check(version, changed)
                for name, changed in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(ValueError, 'wrong stop'):
                        check(version, changed)
