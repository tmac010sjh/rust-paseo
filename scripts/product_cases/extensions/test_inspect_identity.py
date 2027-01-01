"""Compare inspect on partial PID records and malformed identity fields."""
from copy import deepcopy
import json
import os
from pathlib import Path
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from scripts.product_cases.extensions import test_inspect_retry as retry, test_inspect_ticks as ticks
from cli_config import encode, fingerprint
from cli_list import transition


def describe(record, base):
    """Bind changing host values while retaining the complete record and JSON types."""
    data = json.loads(record.data, object_pairs_hook=profiles.unique)
    if record.mode != 0o600 or data.get('listen') != base['listen']:
        raise ValueError('unexpected inspect record mode or address')
    data['listen'] = '$listen'
    if data.get('pid') is not None:
        pid = data['pid']
        if type(pid) not in (int, str) or str(pid) != str(base['pid']):
            raise ValueError('unbound inspect owner')
        data['pid'] = type(pid)(0)  # Offset from the live acceptor, including text PID.
    if type(data.get('uid')) is int:
        data['uid'] -= os.getuid()
    if type(data.get('bootId')) is str:
        if data['bootId'] != Path('/proc/sys/kernel/random/boot_id').read_text().strip():
            raise ValueError('unbound inspect boot ID')
        data['bootId'] = '$boot'
    return data


def cases(base, _ticks, run):
    missing = base.copy()
    del missing['pid']
    records = {
        'missing': missing,
        'retry': base,
        'listen-only': dict(listen=base['listen']),
        'legacy': dict(listen=base['listen'], pid=base['pid']),
        'pid-null': dict(base, pid=None),
        'pid-text': dict(base, pid=str(base['pid'])),
        'server-bool': dict(base, serverId=True),
        'server-null': dict(base, serverId=None),
        'heartbeat-false': dict(base, heartbeat=False),
        'heartbeat-null': dict(base, heartbeat=None),
        'uid-text': dict(base, uid='wrong-type'),
        'boot-bool': dict(base, bootId=False),
    }
    rows = {}
    previous = None
    for step, data in records.items():
        record, row = run(data)
        if step in ('retry', 'legacy') and transition(previous, record) != 'replaced':
            raise ValueError('inspect record was not republished')
        rows[step] = dict(row, initial=describe(record, base))
        previous = record
    return rows


# Independent of the record writer. Zero offsets denote the live PID and UID.
FULL = dict(listen='$listen', pid=0, uid=0, serverId='rp13l-inspect', bootId='$boot',
            startedAt='2026-01-01T00:00:00Z', hostname='test-host')
CONTRACT = {
    'missing': {k: v for k, v in FULL.items() if k != 'pid'},
    'retry': FULL,
    'listen-only': dict(listen='$listen'),
    'legacy': dict(listen='$listen', pid=0),
    'pid-null': dict(FULL, pid=None),
    'pid-text': dict(FULL, pid='0'),
    'server-bool': dict(FULL, serverId=True),
    'server-null': dict(FULL, serverId=None),
    'heartbeat-false': dict(FULL, heartbeat=False),
    'heartbeat-null': dict(FULL, heartbeat=None),
    'uid-text': dict(FULL, uid='wrong-type'),
    'boot-bool': dict(FULL, bootId=False),
}


def expected(version, step, side):
    node = side == 'node'
    if step in ('retry', 'server-null') or (not node and step in ('legacy', 'heartbeat-null')):
        code, out, err = retry.streams('direct', node)
        trace = [dict(hello=profiles.catalog.digest(peer.hello(version, side))),
                 'fetch_agent_request', 'fetch_agent_response']
        waited = None
    else:
        if node:
            error = dict(code='DAEMON_STATE_READ_FAILED',
                         message='Cannot connect to daemon at home $home: Cannot read daemon state at '
                                 '$home/paseo.pid: Error: Invalid lock shape',
                         details='Start with: paseo daemon start --home "$home"')
        else:
            error = dict(code='DAEMON_INVALID_INSTANCE', message='Invalid daemon instance identity')
        code, out, err = 1, b'', encode(dict(error=error))
        trace = []
        waited = dict(reads=10, short=True) if node else True
    return dict(initial=CONTRACT[step], trace=trace, exit=code, stdout=fingerprint(out), stderr=fingerprint(err),
                waited=waited, client='private' if node and step != 'missing' else 'absent',
                change='created' if node and step == 'retry' else 'same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    for step, actual in zip(CONTRACT, rows, strict=True):
        cid = f'rp13l.extensions.cli.inspect.identity-{step}.{tag}.r1'
        left, right = (expected(version, step, side) for side in ('node', 'rust'))
        wanted = dict(case_id=cid, args=['--home', './home', 'inspect', peer.AGENT['id'], '--json'],
                      node=left, rust=right, differences=evidence.delta(left, right))
        if changed := evidence.delta(wanted, actual):
            raise ValueError(f'wrong inspect identity evidence {cid} {changed}')


def mutations(rows):
    by_step = dict(zip(CONTRACT, rows, strict=True))
    success = by_step['retry']['rust']['trace']
    for name, step, side, patch in (
        ('missing-as-null', 'missing', 'node', dict(initial=CONTRACT['pid-null'])),
        ('null-as-missing', 'pid-null', 'rust', dict(initial=CONTRACT['missing'])),
        ('pid-coerced', 'pid-text', 'node', dict(initial=FULL)),
        ('lost-uid-type', 'uid-text', 'rust', dict(initial=FULL)),
        ('boot-as-zero', 'boot-bool', 'node', dict(initial=dict(FULL, bootId=0))),
        ('server-as-one', 'server-bool', 'rust', dict(initial=dict(FULL, serverId=1))),
        ('heartbeat-absent', 'heartbeat-null', 'node', dict(initial=FULL)),
        ('new-default', 'retry', 'rust', dict(initial=dict(FULL, heartbeat=True))),
        ('early-dial', 'missing', 'rust', dict(trace=success[:1])),
        ('no-reread', 'listen-only', 'node', dict(waited=dict(reads=1, short=True))),
        ('early-return', 'pid-text', 'rust', dict(waited=False)),
        ('wrong-error', 'server-bool', 'node', dict(stderr=by_step['missing']['rust']['stderr'])),
        ('bad-client', 'missing', 'node', dict(change='created')),
        ('lost-retry', 'retry', 'node', dict(trace=[])),
        ('extra-event', 'legacy', 'rust', dict(trace=[*success, 'unexpected_event'])),
        ('lost-legacy', 'legacy', 'rust', by_step['listen-only']['rust'] | dict(initial=CONTRACT['legacy'])),
        ('null-as-false', 'heartbeat-null', 'rust', by_step['heartbeat-false']['rust'] |
         dict(initial=CONTRACT['heartbeat-null'])),
        ('lost-output', 'server-null', 'node', dict(stdout=fingerprint(b''))),
    ):
        altered = deepcopy(by_step)
        row = altered[step]
        row[side].update(patch)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, list(altered.values())


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class InspectIdentity(unittest.TestCase):
    def test_pid_and_optional_fields_before_first_dial(self):
        plans, _ = profiles.profiles()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in (profiles.VERSION, profiles.LEGACY_VERSION):
                node, base = plans[version]['oracle']
                left = ticks.observe([node, base / 'cli/bin/paseo'], version, 'node', cases=cases)
                right = ticks.observe([cli.path], version, 'rust', cases=cases)
                self.assertEqual(tuple(left), tuple(right))
                rows = []
                for step, a in left.items():
                    b = right[step]
                    cid = evidence.case_id(version, 'cli.inspect.identity-' + step)
                    rows.append(dict(case_id=cid, args=retry.ARGS, node=a, rust=b, differences=evidence.delta(a, b)))
                    print(cid, 'node', a['exit'], 'rust', b['exit'], 'dialed', bool(a['trace']), bool(b['trace']),
                          flush=True)
                check(version, rows)
                for name, altered in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong inspect identity evidence'):
                        check(version, altered)
                for altered in (rows[:-1], rows[::-1], [*rows[:-1], rows[0]]):
                    with self.subTest(version=version), self.assertRaises(ValueError):
                        check(version, altered)
