"""Compare batch cancellation order, partial confirmation and a stateful retry."""
from copy import deepcopy
import os
import select
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, audit, evidence, profiles
from scripts.product_cases.extensions.test_stop import CANCEL, LIST, PATHS
from cli_config import encode, fingerprint
from extension_lists import check_request

A, B, C, IDLE, ARCHIVED, BACKGROUND = [f'{i:08x}-0000-4000-8000-000000000001'
                                      for i in range(16, 112, 16)]
STEPS = ('partial', 'retry', 'idle', 'success', 'visibility')
ORDER = (A, IDLE, B, C)
OK = 'cancel_agent_response'
ERROR = 'rpc_error'


def cases(version, path):
    for step in STEPS:
        yield dict(case_id=evidence.case_id(version, f'cli.{path}.all-{step}'), path=path, step=step,
                   args=['--home', './home', *path.split('.'), '--all', '--json'], tty=False)


def entry(uid, active):
    agent = dict(peer.AGENT, id=uid, status='running' if uid in active else 'idle')
    if uid == ARCHIVED:
        agent['archivedAt'] = agent['updatedAt']
    if uid == BACKGROUND:
        agent['background'] = True
    checkout = dict(cwd=agent['cwd'], isGit=False, currentBranch=None, remoteUrl=None,
                    worktreeRoot=None, isPaseoOwnedWorktree=False, mainRepoRoot=None)
    return dict(agent=agent, project=dict(projectKey='p-one', projectName='fixture', checkout=checkout))


def batch_peer():
    # A new directory per side and command. Keep acknowledgements through retry and idle.
    active = {A, B, C}

    def exchange(listener, proc, version, case, side, client, ids):
        step = case['step']
        if step == 'success':
            active.update((A, B, C))
        if step == 'visibility':
            active.update((ARCHIVED, BACKGROUND))
        conn, _ = listener.accept()
        # A one-byte buffer keeps the next frame visible to select after an exact read.
        with conn, conn.makefile('rb', buffering=1) as stream:
            conn.settimeout(8)
            peer.upgrade(stream, conn)
            hello, identity = peer.read_hello(stream, proc.pid, version, side, client)
            peer.reply(conn, 'status', status='server_info', protocolVersion=1, version=version,
                       serverId='rp13l-server')
            events = []
            ordinal = 0

            def request():
                nonlocal ordinal
                ordinal += 1
                frame = peer.receive(stream)
                key = frame['message']['requestId']
                valid = peer.UUID.fullmatch(key) if side == 'node' else key == f'cli-{proc.pid}-{ordinal}'
                if not valid or key in ids:
                    raise ValueError('invalid batch request ID')
                ids.add(key)
                return frame, key

            frame, key = request()
            query = (dict(type=LIST, filter=dict(includeArchived=True)) if side == 'node' else
                     dict(type=LIST, filter=dict(includeBackground=True), page=dict(limit=200)))
            check_request(frame, query, key, None)
            visible = list(ORDER)
            if step == 'visibility':
                if query['filter'].get('includeArchived'):
                    visible.append(ARCHIVED)
                if query['filter'].get('includeBackground'):
                    visible.append(BACKGROUND)
            entries = [entry(uid, active) for uid in visible]
            peer.reply(conn, 'fetch_agents_response', requestId=key, entries=entries,
                       pageInfo=dict(hasMore=False, nextCursor=None, prevCursor=None))
            before = [uid for uid in visible if uid in active]
            while stream.peek(1)[:1] not in (b'', b'\x88'):
                pending = {}
                while True:
                    frame, key = request()
                    uid = frame['message']['agentId']
                    if uid not in visible or uid in pending or ordinal > len(visible) + 1:
                        raise ValueError('unexpected batch target')
                    check_request(frame, dict(type=CANCEL, agentId=uid), key, None)
                    events.append([CANCEL, uid])
                    pending[uid] = key
                    # Both clients see the same barrier. Reply in reverse arrival order.
                    if len(pending) >= len(active) or not select.select([conn], [], [], 0.5)[0]:
                        break
                for uid, key in reversed(pending.items()):
                    if step == 'partial' and uid == B:
                        peer.reply(conn, ERROR, requestId=key, requestType=CANCEL,
                                   code='action_refused', error='Fixture refused')
                        events.append([ERROR, uid])
                    else:
                        peer.reply(conn, OK, requestId=key, agentId=uid, agent=entry(uid, set())['agent'], error=None)
                        events.append([OK, uid])
                        active.discard(uid)
            trace = dict(hello=profiles.catalog.digest(hello), query=query, visible=visible, running=before,
                         events=events, remaining=[uid for uid in visible if uid in active])
            return [f'cli-{proc.pid}-'] if side == 'rust' else [], trace, identity

    return exchange


def collect(version, oracle, cli):
    node, base = oracle
    rows = []
    for path in PATHS:
        batch = list(cases(version, path))
        left = peer.execute([node, base / 'cli/bin/paseo'], version, 'node', batch, render_exchange=batch_peer())
        right = peer.execute([cli], version, 'rust', batch, render_exchange=batch_peer())
        for case, a, b in zip(batch, left, right, strict=True):
            rows.append(dict(case, node=a, rust=b, differences=evidence.delta(a, b)))
    return rows


def expected(version, side, step):
    node = side == 'node'
    query = (dict(type=LIST, filter=dict(includeArchived=True)) if node else
             dict(type=LIST, filter=dict(includeBackground=True), page=dict(limit=200)))
    visible = [A, IDLE, B, C]
    err = b''
    if step == 'partial':
        running = [A, B, C]
        if node:
            events = [[CANCEL, A], [CANCEL, B], [CANCEL, C], [OK, C], [ERROR, B], [OK, A]]
            remaining, stopped = [B], [A, C]
            err = (f'Warning: Failed to stop agent {B[:7]}: Fixture refused '
                   'requestType=cancel_agent_request code=action_refused\n').encode()
        else:
            events = [[CANCEL, A], [OK, A], [CANCEL, B], [ERROR, B]]
            remaining, stopped = [B, C], None
            details = (f'phase=cancel_agent; currentAgent={B}; confirmedStopped=["{A}"]; '
                       'requestPrefix=$request-1; inspect the target and retry stop to confirm termination')
            err = encode(dict(error=dict(code='action_refused', message='Fixture refused', details=details)))
    elif step == 'retry':
        running = stopped = [B] if node else [B, C]
        events = [[CANCEL, B], [OK, B]] if node else [[CANCEL, B], [OK, B], [CANCEL, C], [OK, C]]
        remaining = []
    elif step == 'idle':
        running, events, remaining, stopped = [], [], [], []
    elif step == 'success':
        running = stopped = [A, B, C]
        events = ([[CANCEL, A], [CANCEL, B], [CANCEL, C], [OK, C], [OK, B], [OK, A]] if node else
                  [[CANCEL, A], [OK, A], [CANCEL, B], [OK, B], [CANCEL, C], [OK, C]])
        remaining = []
    elif step == 'visibility':
        running = [ARCHIVED] if node else [BACKGROUND]
        visible.extend(running)
        events = [] if node else [[CANCEL, BACKGROUND], [OK, BACKGROUND]]
        remaining, stopped = ([ARCHIVED], []) if node else ([], [BACKGROUND])
    else:
        raise ValueError('unknown batch step')
    out = b'' if stopped is None else encode(dict(stoppedCount=len(stopped), agentIds=stopped))
    trace = dict(hello=profiles.catalog.digest(peer.hello(version, side)), query=query, visible=visible,
                 running=running, events=events, remaining=remaining)
    created = node and step == 'partial'
    disk = dict(sha256=fingerprint(encode(peer.initial('$listen'))), hostnames='$absent')
    return dict(trace=trace, exit=int(stopped is None), stdout=fingerprint(out), stderr=fingerprint(err),
                client_before='private' if node and not created else 'absent',
                client_after='private' if node else 'absent', client_change='created' if created else 'same',
                config_before=disk, config_after=disk, config_change='same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    if len(rows) != len(PATHS) * len(STEPS):
        raise ValueError('incomplete batch evidence')
    for index, row in enumerate(rows):
        path, step = PATHS[index // len(STEPS)], STEPS[index % len(STEPS)]
        cid = f'rp13l.extensions.cli.{path}.all-{step}.{tag}.r1'
        args = ['--home', './home', *path.split('.'), '--all', '--json']
        a, b = (expected(version, side, step) for side in ('node', 'rust'))
        reviewed = dict(case_id=cid, path=path, step=step, args=args, tty=False,
                        node=a, rust=b, differences=evidence.delta(a, b))
        if fields := evidence.delta(row, reviewed):
            raise ValueError(f'wrong batch evidence {cid} {fields}')


def mutations(rows):
    for offset in (0, len(STEPS)):
        partial, retry, idle, success, visibility = rows[offset:offset + len(STEPS)]
        serial = success['rust']['trace']['events']
        swapped = [*serial[:-2], [CANCEL, IDLE], [OK, IDLE]]
        for name, row, side, key, value in (
            ('missing-warning', partial, 'node', 'stderr', fingerprint(b'')),
            ('lost-confirmation', partial, 'rust', 'stderr', fingerprint(b'')),
            ('premature-stop', partial, 'node', 'remaining', [B, C]),
            ('after-refusal', partial, 'rust', 'events', [*partial['rust']['trace']['events'], [CANCEL, C]]),
            ('retry-all', retry, 'node', 'running', [A, B, C]),
            ('lost-retry', retry, 'rust', 'stdout', retry['node']['stdout']),
            ('idle-cancel', idle, 'rust', 'events', [[CANCEL, IDLE], [OK, IDLE]]),
            ('changed-client', idle, 'node', 'client_change', 'created'),
            ('serialized', success, 'node', 'events', serial),
            ('wrong-target', success, 'rust', 'events', swapped),
            ('reply-order', success, 'node', 'stdout', fingerprint(encode(dict(stoppedCount=3, agentIds=[C, B, A])))),
            ('exit-type', success, 'rust', 'exit', False),
            ('archived', visibility, 'node', 'events', [[CANCEL, ARCHIVED], [OK, ARCHIVED]]),
            ('filter-type', visibility, 'rust', 'query', dict(type=LIST, filter=dict(includeBackground=1),
                                                             page=dict(limit=200))),
        ):
            changed = deepcopy(row)
            target = changed[side]
            if key in target['trace']:
                target = target['trace']
            target[key] = value
            changed['differences'] = evidence.delta(changed['node'], changed['rust'])
            if not evidence.delta(row, changed):
                raise ValueError('ineffective batch mutation')
            yield (row['path'], name), [changed if r is row else r for r in rows]


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class StopAll(unittest.TestCase):
    def test_stop_all(self):
        plans, _ = profiles.profiles()
        self.assertEqual(tuple(plans), (profiles.VERSION, profiles.LEGACY_VERSION))
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                groups = audit.registrations()[version]['groups']
                self.assertTrue({path + ':--all' for path in PATHS} <= set(groups['option']['shared']))
                rows = collect(version, profile['oracle'], cli.path)
                check(version, rows)
                for row in rows:
                    a, b = row['node'], row['rust']
                    print(row['case_id'], 'exit', a['exit'], b['exit'],
                          'events', len(a['trace']['events']), len(b['trace']['events']),
                          'different', row['differences'], flush=True)
                for changed in (rows[:-1], rows[::-1], [rows[0], *rows[:-1]]):
                    with self.assertRaisesRegex(ValueError, 'batch evidence'):
                        check(version, changed)
                for name, changed in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(ValueError, 'wrong batch'):
                        check(version, changed)
