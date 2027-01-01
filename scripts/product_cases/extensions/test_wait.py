"""Check both standalone wait commands independently of send's internal wait RPC."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, audit, evidence, profiles
from cli_config import encode, fingerprint
from extension_lists import check_request

AGENT = peer.AGENT['id']
WAIT = 'wait_for_finish_request'
TIMELINE = 'fetch_agent_timeline_request'
PATHS = ('wait', 'agent.wait')
STEPS = ('zero', 'blank', 'absent', 'idle', 'timeout', 'permission', 'refused', 'retry')


def cases(version, path):
    for step in STEPS:
        identifier = '   ' if step == 'blank' else AGENT[:7]
        args = ['--home', './home', *path.split('.'), identifier, '--json']
        if step in ('zero', 'timeout'):
            args += ['--timeout', '0' if step == 'zero' else '1m2s']
        yield dict(case_id=evidence.case_id(version, 'cli.' + path + '.' + step),
                   path=path, step=step, args=args, tty=False)


def timeline():
    entry = dict(provider='pi', item=dict(type='assistant_message', text='离线回执'),
                 timestamp=peer.AGENT['createdAt'], seqStart=1, seqEnd=1, collapsed=[],
                 sourceSeqRanges=[dict(startSeq=1, endSeq=1)])
    cursor = dict(epoch='one', seq=1)
    return dict(agentId=AGENT, agent=None, direction='tail', projection='projected',
                epoch='one', reset=False, staleCursor=False, gap=False,
                window=dict(minSeq=1, maxSeq=1, nextSeq=2), startCursor=cursor, endCursor=cursor,
                hasOlder=False, hasNewer=False, entries=[entry], error=None)


def exchange(listener, proc, version, case, side, client, ids):
    step = case['step']
    if side != 'node' or step in ('zero', 'blank'):
        raise ValueError('unexpected standalone wait connection')
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        peer.upgrade(stream, conn)
        hello, identity = peer.read_hello(stream, proc.pid, version, side, client)
        peer.reply(conn, 'status', status='server_info', protocolVersion=1, version=version,
                   serverId='rp13l-server')
        trace = [profiles.catalog.digest(hello), 'server_info']

        def request(**fields):
            frame = peer.receive(stream)
            key = frame['message']['requestId']
            if not peer.UUID.fullmatch(key) or key in ids:
                raise ValueError('invalid standalone wait request ID')
            ids.add(key)
            check_request(frame, fields, key, None)
            trace.append({name: value for name, value in frame['message'].items() if name != 'requestId'})
            return key

        timeout = dict(timeoutMs=62_000) if step == 'timeout' else {}
        key = request(type=WAIT, agentId=AGENT[:7], **timeout)
        if step == 'refused':
            peer.reply(conn, 'rpc_error', requestId=key, requestType=WAIT,
                       code='wait_refused', error='Fixture refused')
            trace.append('rpc_error')
        else:
            status = {'absent': 'error', 'retry': 'idle'}.get(step, step)
            final = None if step == 'absent' else dict(peer.AGENT, status='idle' if status == 'idle' else 'running')
            peer.reply(conn, 'wait_for_finish_response', requestId=key, status=status, final=final,
                       error='Agent not found' if step == 'absent' else None, lastMessage=None)
            trace.append('wait_for_finish_response')
            if status in ('idle', 'timeout'):
                key = request(type=TIMELINE, agentId=AGENT, direction='tail', projection='projected', limit=0)
                peer.reply(conn, 'fetch_agent_timeline_response', requestId=key, **timeline())
                trace.append('fetch_agent_timeline_response')
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('extra RPC after standalone wait')
        return [], trace, identity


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


def streams(path, step, node):
    if not node:
        usage = 'rust-paseo agent' if path == 'agent.wait' else 'rust-paseo'
        err = ("error: unrecognized subcommand 'wait'\n\n"
               f"Usage: {usage} [OPTIONS] <COMMAND>\n\nFor more information, try '--help'.\n")
        return 2, b'', err.encode()
    errors = {
        'zero': dict(code='INVALID_TIMEOUT', message='Invalid timeout value', details='Timeout must be positive'),
        'blank': dict(code='MISSING_AGENT_ID', message='Agent ID is required', details='Usage: paseo agent wait <id>'),
        'absent': dict(code='AGENT_NOT_FOUND', message='Agent not found',
                       details='Use `paseo ls` to list available agents'),
        'refused': dict(code='WAIT_FAILED', message='Failed to wait for agent: Fixture refused '
                        'requestType=wait_for_finish_request code=wait_refused'),
    }
    if step in errors:
        return 1, b'', encode(dict(error=errors[step]))
    status = 'idle' if step == 'retry' else step
    activity = '\nLast 5 activity items:\n离线回执'
    message = {
        'idle': 'Agent is idle.' + activity,
        'timeout': f'Agent did not finish within 62 seconds. Run `paseo wait {AGENT}` again to keep waiting.' + activity,
        'permission': 'Agent is waiting for permission',
    }[status]
    return 0, encode(dict(agentId=AGENT, status=status, message=message)), b''


def expected(version, path, step, side):
    node = side == 'node'
    trace = []
    connected = node and step not in ('zero', 'blank')
    if connected:
        wait = dict(type='wait_for_finish_request', agentId=AGENT[:7])
        if step == 'timeout':
            wait['timeoutMs'] = 62_000
        trace = [profiles.catalog.digest(peer.hello(version, side)), 'server_info', wait,
                 'rpc_error' if step == 'refused' else 'wait_for_finish_response']
        if step in ('idle', 'retry', 'timeout'):
            trace.extend([dict(type='fetch_agent_timeline_request', agentId=AGENT, direction='tail',
                               projection='projected', limit=0), 'fetch_agent_timeline_response'])
    code, out, err = streams(path, step, node)
    config = dict(version=1, daemon=dict(listen='$listen', relay=dict(enabled=False), mcp=dict(enabled=False)))
    disk = dict(sha256=fingerprint(encode(config)), hostnames='$absent')
    created = connected and step == 'absent'
    return dict(trace=trace, exit=code, stdout=fingerprint(out), stderr=fingerprint(err),
                client_before='private' if connected and not created else 'absent',
                client_after='private' if connected else 'absent', client_change='created' if created else 'same',
                config_before=disk, config_after=disk, config_change='same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    plan = [case for path in PATHS for case in cases(version, path)]
    if len(rows) != len(plan):
        raise ValueError('incomplete wait evidence')
    for case, row in zip(plan, rows, strict=True):
        path, step = case['path'], case['step']
        cid = f'rp13l.extensions.cli.{path}.{step}.{tag}.r1'
        comparison = dict(case, node=row['node'], rust=row['rust'],
                          differences=evidence.delta(row['node'], row['rust']))
        if row['case_id'] != cid or evidence.delta(row, comparison):
            raise ValueError('misassociated wait comparison')
        for side in ('node', 'rust'):
            if fields := evidence.delta(expected(version, path, step, side), row[side]):
                raise ValueError(f'wrong wait evidence {cid} {side} {fields}')


def mutations(rows):
    for offset in (0, len(STEPS)):
        zero, blank, absent, idle, timeout, permission, refused, retry = rows[offset:offset + len(STEPS)]
        hello, info, request, response, query, result = idle['node']['trace']
        default_zero = [hello, info, dict(request, timeoutMs=0), response, query, result]
        unresolved = [hello, info, request, response, dict(query, agentId=AGENT[:7]), result]
        for name, step, side, key, value in (
            ('wrong-error', zero, 'node', 'stderr', blank['node']['stderr']),
            ('zero-connected', zero, 'node', 'trace', absent['node']['trace']),
            ('absent-as-refusal', absent, 'node', 'stderr', refused['node']['stderr']),
            ('explicit-zero', idle, 'node', 'trace', default_zero),
            ('prefix-history', idle, 'node', 'trace', unresolved),
            ('extra-timeout', idle, 'node', 'trace', timeout['node']['trace']),
            ('missing-activity', timeout, 'node', 'trace', timeout['node']['trace'][:-2]),
            ('wrong-output', timeout, 'node', 'stdout', idle['node']['stdout']),
            ('permission-history', permission, 'node', 'trace', idle['node']['trace']),
            ('false-success', idle, 'node', 'exit', False),
            ('stale-client', retry, 'node', 'client_change', 'created'),
            ('no-retry', retry, 'node', 'trace', []),
            ('wrong-usage', idle, 'rust', 'stderr', rows[len(STEPS) - offset]['rust']['stderr']),
            ('unexpected-rpc', idle, 'rust', 'trace', permission['node']['trace']),
            ('changed-config', retry, 'rust', 'config_change', 'modified'),
        ):
            altered = deepcopy(step)
            altered[side][key] = value
            if profiles.catalog.digest(altered) == profiles.catalog.digest(step):
                raise ValueError('ineffective wait mutation')
            altered['differences'] = evidence.delta(altered['node'], altered['rust'])
            yield (step['path'], name), [altered if item is step else item for item in rows]


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class Wait(unittest.TestCase):
    def test_standalone_wait(self):
        plans, _ = profiles.profiles()
        self.assertEqual(tuple(plans), (profiles.VERSION, profiles.LEGACY_VERSION))
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                groups = audit.registrations()[version]['groups']
                self.assertTrue(set(PATHS) <= set(groups['cli']['node_only']))
                self.assertIn(WAIT, groups['route']['shared'])
                self.assertIn('wait_for_finish_response', groups['emit']['shared'])
                rows = collect(version, profile['oracle'], cli.path)
                check(version, rows)
                for row in rows:
                    print(row['case_id'], 'node', row['node']['exit'], 'rust', row['rust']['exit'],
                          'different', row['differences'], flush=True)
                for changed in (rows[:-1], rows[::-1], [rows[0], *rows[:-1]]):
                    with self.assertRaisesRegex(ValueError, 'wait'):
                        check(version, changed)
                for path in PATHS:
                    changed = [dict(r, tty=0) if r['path'] == path and r['step'] == 'timeout' else r for r in rows]
                    with self.subTest(version=version, path=path), self.assertRaisesRegex(ValueError, 'misassociated'):
                        check(version, changed)
                for name, changed in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(ValueError, 'wrong wait'):
                        check(version, changed)
