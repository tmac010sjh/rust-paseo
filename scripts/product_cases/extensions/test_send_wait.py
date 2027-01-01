"""Observe send's default wait through a real, quiet interval on both CLIs."""
from copy import deepcopy
import fcntl
import os
import select
import struct
import termios
import time
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from cli_config import encode, fingerprint
from extension_lists import check_request

AGENT = peer.AGENT['id']
ARGS = ['--home', './home', 'send', AGENT, '--prompt', '甲', '--json']
LOOKUP = 'fetch_agent_request'
SEND = 'send_agent_message_request'
WAIT = 'wait_for_finish_request'
SCENARIOS = ('immediate', 'delayed')


def unread(pipe):
    return struct.unpack('i', fcntl.ioctl(pipe, termios.FIONREAD, bytes(4)))[0]


def hold_reply(conn, stream, proc, trace):
    """Observe the pipes without consuming bytes needed by communicate()."""
    # End after the first Rust stderr tick and third Node ping, before the fourth ping.
    start = time.monotonic()
    watch = [conn, proc.stdout, proc.stderr]
    while (remaining := start + 33 - time.monotonic()) > 0:
        ready = select.select(watch, [], [], remaining)[0]
        if proc.stdout in ready or proc.poll() is not None:
            raise ValueError('premature send output or exit')
        if proc.stderr in ready:
            # The client's clock starts before the peer reads the wait request.
            trace.append('stderr' if time.monotonic() - start >= 29 else 'early-stderr')
            watch.remove(proc.stderr)
        if conn in ready:
            if peer.receive(stream) != {'type': 'ping'}:
                raise ValueError('unexpected message during send wait')
            # Top-level text envelope, separate from session RPCs.
            conn.sendall(b'\x81\x0f{"type":"pong"}')
            trace.extend(('ping', 'pong'))


def exchange(listener, proc, version, case, side, client, ids):
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        peer.upgrade(stream, conn)
        hello, identity = peer.read_hello(stream, proc.pid, version, side, client)
        peer.reply(conn, 'status', status='server_info', protocolVersion=1, version=version,
                   serverId='rp13l-server', features=dict(nonAgentMessageQueue=True))
        trace = ['server_info']
        ordinal = 0

        def request(kind, **fields):
            nonlocal ordinal
            ordinal += 1
            frame = peer.receive(stream)
            key = frame['message']['requestId']
            valid = peer.UUID.fullmatch(key) if side == 'node' else key == f'cli-{proc.pid}-{ordinal}'
            if not valid or key in ids:
                raise ValueError('invalid send wait request ID')
            ids.add(key)
            check_request(frame, dict(type=kind, agentId=AGENT, **fields), key, None)
            trace.append(kind)
            return frame['message']

        if side == 'rust':
            lookup = request(LOOKUP)
            peer.reply(conn, 'fetch_agent_response', requestId=lookup['requestId'], agent=peer.AGENT, error=None)
            trace.append('fetch_agent_response')
        send = request(SEND, text='甲', messageId='$uuid')
        if send['messageId'] in ids:
            raise ValueError('reused send message ID')
        ids.add(send['messageId'])
        peer.reply(conn, 'send_agent_message_response', requestId=send['requestId'], agentId=AGENT,
                   messageId=send['messageId'], accepted=True, error=None)
        trace.append('send_agent_message_response')
        wait = request(WAIT, timeoutMs=600_000)
        if case['scenario'] == 'delayed':
            hold_reply(conn, stream, proc, trace)
        before = dict(stdout=unread(proc.stdout), stderr=unread(proc.stderr))
        peer.reply(conn, 'wait_for_finish_response', requestId=wait['requestId'], status='idle',
                   final=None, error=None, lastMessage=None)
        trace.append('wait_for_finish_response')
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('extra request after send wait')
        return [], dict(hello=profiles.catalog.digest(hello), sequence=trace,
                        timeout_ms=wait['timeoutMs'], before_reply=before), identity


def collect(version, oracle, cli):
    node, base = oracle
    rows = []
    for scenario in SCENARIOS:
        case = dict(case_id=evidence.case_id(version, 'cli.send.wait-' + scenario), scenario=scenario,
                    path='send', tty=False, args=ARGS)
        row = dict(case_id=case['case_id'])
        for side, program in [('node', [node, base / 'cli/bin/paseo']), ('rust', [cli])]:
            row[side], = peer.execute(program, version, side, [case], render_exchange=exchange)
            result = row[side]
            trace = result['trace']
            if not trace:
                raise ValueError(f"missing send wait exchange {case['case_id']} {side}")
            print(case['case_id'], side, 'exit', result['exit'], 'timeout_ms', trace['timeout_ms'],
                  'before_reply', trace['before_reply'], trace['sequence'], flush=True)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        rows.append(row)
    return rows


def expected(version, side, scenario):
    node = side == 'node'
    sequence = ['server_info']
    if not node:
        sequence.extend(('fetch_agent_request', 'fetch_agent_response'))
    sequence.extend(('send_agent_message_request', 'send_agent_message_response', 'wait_for_finish_request'))
    err = b''
    if scenario == 'delayed':
        if node:
            sequence.extend(['ping', 'pong'] * 3)
        else:
            sequence.append('stderr')
            err = f'paseo: still waiting (workerId={AGENT}, waitingPhase=wait_for_finish)\n'.encode()
    sequence.append('wait_for_finish_response')
    trace = dict(hello=profiles.catalog.digest(peer.hello(version, side)), sequence=sequence,
                 timeout_ms=600_000, before_reply=dict(stdout=0, stderr=len(err)))
    out = encode(dict(agentId=AGENT, status='completed',
                      message='Agent completed processing the message'))
    config = dict(version=1, daemon=dict(listen='$listen', relay=dict(enabled=False), mcp=dict(enabled=False)))
    disk = dict(sha256=fingerprint(encode(config)), hostnames='$absent')
    return dict(trace=trace, exit=0, stdout=fingerprint(out), stderr=fingerprint(err),
                client_before='absent', client_after='private' if node else 'absent',
                client_change='created' if node else 'same', config_before=disk, config_after=disk,
                config_change='same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    if len(rows) != len(SCENARIOS):
        raise ValueError('incomplete send wait evidence')
    for scenario, row in zip(SCENARIOS, rows, strict=True):
        case_id = f'rp13l.extensions.cli.send.wait-{scenario}.{tag}.r1'
        if (set(row) != {'case_id', 'node', 'rust', 'differences'} or row['case_id'] != case_id
                or row['differences'] != evidence.delta(row['node'], row['rust'])):
            raise ValueError('incorrect send wait comparison')
        for side in ('node', 'rust'):
            if fields := evidence.delta(expected(version, side, scenario), row[side]):
                raise ValueError(f'wrong send wait evidence {case_id} {side} {fields}')


def mutations(rows):
    immediate, delayed = rows
    rust = delayed['rust']['trace']
    node = delayed['node']['trace']
    truncated = fingerprint(encode(dict(agentId=AGENT[:7], status='completed',
                                        message='Agent completed processing the message')))
    for name, side, field, value in (
        ('lost-pings', 'node', 'trace', immediate['node']['trace']),
        ('lost-tick', 'rust', 'trace', immediate['rust']['trace']),
        ('extra-ping', 'node', 'trace', dict(node, sequence=[*node['sequence'], 'ping'])),
        ('send-again', 'rust', 'trace', dict(rust, sequence=[*rust['sequence'][:-1], SEND, rust['sequence'][-1]])),
        ('late-stderr', 'rust', 'trace', dict(rust, before_reply=dict(stdout=0, stderr=0))),
        ('early-stdout', 'rust', 'trace', dict(rust, before_reply=dict(rust['before_reply'], stdout=1))),
        ('timeout', 'node', 'trace', dict(node, timeout_ms=60_000)),
        ('timeout-type', 'rust', 'trace', dict(rust, timeout_ms=600_000.0)),
        ('quiet', 'rust', 'stderr', immediate['rust']['stderr']),
        ('wrong-worker', 'rust', 'stderr', fingerprint(
            f'paseo: still waiting (workerId={AGENT[:7]}, waitingPhase=wait_for_finish)\n'.encode())),
        ('short-node-id', 'node', 'stdout', truncated),
        ('short-rust-id', 'rust', 'stdout', truncated),
        ('exit-type', 'rust', 'exit', False),
        ('client', 'node', 'client_change', 'same'),
        ('config', 'rust', 'config_change', 'modified'),
    ):
        changed = deepcopy(rows)
        row = changed[1]
        row[side][field] = value
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, changed


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class SendWait(unittest.TestCase):
    def test_default_wait(self):
        plans, _ = profiles.profiles()
        self.assertEqual(tuple(plans), (profiles.VERSION, profiles.LEGACY_VERSION))
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                rows = collect(version, profile['oracle'], cli.path)
                check(version, rows)
                for altered in (rows[:1], rows[::-1], [rows[0], rows[0]]):
                    with self.assertRaisesRegex(ValueError, 'send wait'):
                        check(version, altered)
                for name, changed in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong send wait evidence'):
                        check(version, changed)
