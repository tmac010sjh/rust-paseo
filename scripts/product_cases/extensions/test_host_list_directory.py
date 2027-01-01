"""Recount host ls directory responses separately from capability and RPC refusals."""
from copy import deepcopy
import hashlib
import json
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import action_peer, evidence, host_actions, host_peer, profiles, regression
from scripts.product_cases.extensions import render_history


STEPS = (
    'public', 'public-owned', 'no-owner', 'other-owner', 'owner-retry',
    'no-hosts', 'null-hosts', 'empty', 'reversed', 'same-server', 'same-source', 'duplicate',
    'blank-id', 'blank-source', 'blank-key', 'no-source', 'future-field', 'retry',
)


def plan(tag):
    return [dict(case_id=f'rp13l.extensions.host.ls.dir-{step}.{tag}.r1', step='dir-' + step,
                 path='host.ls', args=['--home', './home', 'host', 'ls', '--json']) for step in STEPS]


def output(value):
    return hashlib.sha256((json.dumps(value, indent=2, ensure_ascii=False) + '\n').encode()).hexdigest()


def expected_directories(public):
    """Construct the reviewed responses without consulting the peer or action ledger."""
    owner = dict(serverId='rp13l-server', label='manager')
    hosts = [regression.host_summary(row) for row in public]
    first, second = hosts
    source = second['source']

    def replace_second(**changes):
        return dict(self=owner, hosts=[first, dict(second, **changes)])

    return {
        'public': dict(hosts=public),
        'public-owned': dict(self=owner, hosts=public),
        'no-owner': dict(hosts=hosts),
        'other-owner': dict(self=dict(owner, serverId='other-manager'), hosts=hosts),
        'owner-retry': dict(self=owner, hosts=hosts),
        'no-hosts': dict(self=owner),
        'null-hosts': dict(self=owner, hosts=None),
        'empty': dict(self=owner, hosts=[]),
        'reversed': dict(self=owner, hosts=[second, first]),
        'same-server': replace_second(serverId=first['serverId']),
        'same-source': replace_second(source=first['source']),
        'duplicate': replace_second(registrationId=first['registrationId']),
        'blank-id': replace_second(registrationId=''),
        'blank-source': replace_second(source=dict(source, id='')),
        'blank-key': replace_second(source=dict(source, key='')),
        'no-source': dict(self=owner, hosts=[first, {k: v for k, v in second.items() if k != 'source'}]),
        'future-field': dict(self=owner, hosts=[dict(first, future_extension={'preserved': True}), second]),
        'retry': dict(self=owner, hosts=hosts),
    }


def check_directory(tag, rows, baseline):
    """Only the directory and resulting output may change from the successful JSON query."""
    if len(rows) != len(STEPS):
        raise ValueError('missing host directory receipts')
    errors = (
        ('server_id_mismatch', 'Host directory does not belong to the managing daemon',
         ('public', 'no-owner', 'other-owner')),
        ('PROTOCOL_ERROR', 'Invalid hosts directory', ('no-hosts', 'null-hosts')),
        ('PROTOCOL_ERROR', 'Invalid host registration', ('public-owned', 'no-source')),
        ('PROTOCOL_ERROR', 'Duplicate host registration', ('duplicate',)),
        ('PROTOCOL_ERROR', 'Missing host registration identity', ('blank-id', 'blank-source', 'blank-key')),
    )
    refusals = {step: output(dict(error=dict(code=code, message=message)))
                for code, message, steps in errors for step in steps}
    empty = hashlib.sha256(b'').hexdigest()
    _, kind, fields, _ = render_history.fixture('host')
    directories = expected_directories(fields['directory']['hosts'])
    for step, case, row in zip(STEPS, plan(tag), rows, strict=True):
        directory = directories[step]
        frame = dict(type=kind, payload=dict(requestId='$request-1', directory=directory))
        reply = dict(type=kind, sha256=profiles.catalog.digest(frame))
        stdout = empty if step == 'no-hosts' else output(directory['hosts'])
        expected = {}
        for side in ('node', 'rust'):
            original = baseline[side]
            result = dict(original, trace=[*original['trace'][:3], reply], stdout=stdout)
            if side == 'rust' and step == 'future-field':
                result['stdout'] = original['stdout']
            if side == 'rust' and step in refusals:
                result.update(exit=1, stdout=empty, stderr=refusals[step])
            if step in ('owner-retry', 'retry') and result != original:
                raise ValueError('host directory recovery changed the original query')
            expected[side] = result
        differences = evidence.delta(expected['node'], expected['rust'])
        if profiles.catalog.digest(row) != profiles.catalog.digest(dict(case, **expected, differences=differences)):
            raise ValueError('wrong host directory receipt: ' + case['case_id'])


def mutations(rows):
    """Keep the recomputed comparison intact even when both sides lose the same data."""
    for step in ('no-hosts', 'null-hosts', 'future-field'):
        yield 'missing-' + step, [r for r in rows if r['step'] != 'dir-' + step]
    for step, sides, field, replacement in (
        ('public', 'rust', 'stderr', 'public-owned'),
        ('no-owner', 'both', 'trace', 'other-owner'),
        ('other-owner', 'rust', 'trace', 'owner-retry'),
        ('owner-retry', 'rust', 'exit', False),
        ('no-hosts', 'both', 'trace', 'null-hosts'),
        ('no-hosts', 'node', 'stdout', 'empty'),
        ('no-hosts', 'rust', 'stderr', 'no-source'),
        ('null-hosts', 'both', 'trace', 'empty'),
        ('null-hosts', 'node', 'stdout', 'no-hosts'),
        ('null-hosts', 'rust', 'exit', 0),
        ('empty', 'node', 'stdout', 'null-hosts'),
        ('empty', 'both', 'stdout', 'retry'),
        ('reversed', 'both', 'stdout', 'retry'),
        ('same-server', 'rust', 'exit', 1),
        ('same-source', 'rust', 'stdout', 'duplicate'),
        ('duplicate', 'rust', 'stderr', 'blank-id'),
        ('blank-source', 'node', 'stdout', 'blank-key'),
        ('no-source', 'rust', 'stdout', 'retry'),
        ('future-field', 'both', 'trace', 'retry'),
        ('future-field', 'node', 'stdout', 'retry'),
        ('retry', 'node', 'stdout', 'future-field'),
        ('retry', 'node', 'config_change', 'replaced'),
    ):
        altered = deepcopy(rows)
        index = {row['step'][4:]: row for row in altered if row['step'].startswith('dir-')}
        row = index[step]
        for side in ('node', 'rust') if sides == 'both' else (sides,):
            row[side][field] = index[replacement][side][field] if replacement in index else replacement
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield step, altered

    altered = deepcopy(rows)
    future, = [r for r in altered if r['step'] == 'dir-future-field']
    future['rust']['stdout'] = future['node']['stdout']
    future['differences'] = evidence.delta(future['node'], future['rust'])
    yield 'rust-preserved-unknown-field', altered

    # A new digest for both peers does not authorize a numeric flag on the wire.
    altered = deepcopy(rows)
    future, = [r for r in altered if r['step'] == 'dir-future-field']
    _, kind, fields, _ = render_history.fixture('host')
    directory = host_peer.list_directory(fields['directory']['hosts'], 'dir-future-field')
    directory['hosts'][0]['future_extension']['preserved'] = 1
    frame = dict(type=kind, payload=dict(requestId='$request-1', directory=directory))
    for side in ('node', 'rust'):
        future[side]['trace'][-1]['sha256'] = profiles.catalog.digest(frame)
    future['node']['stdout'] = output(directory['hosts'])
    future['differences'] = evidence.delta(future['node'], future['rust'])
    yield 'numeric-future-flag', altered


def check_peer_swaps(test, version, rows):
    """Move both receipts with a changed peer while keeping the original IDs."""
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
    baseline, = [r for r in rows if r['path'] == 'host.ls' and r['step'] == 'json']
    original = host_peer.list_directory
    for a, b in (('same-server', 'same-source'), ('no-owner', 'other-owner'), ('blank-id', 'blank-source')):
        changed = deepcopy(rows)
        directory = [r for r in changed if r['step'].startswith('dir-')]
        by_step = {r['step']: r for r in directory}
        left, right = 'dir-' + a, 'dir-' + b
        first, second = by_step[left], by_step[right]
        for key in ('node', 'rust', 'differences'):
            first[key], second[key] = second[key], first[key]

        def swapped(hosts, step):
            return original(hosts, {left: right, right: left}.get(step, step))

        with test.subTest(version=version, swap=(a, b)), patch.object(host_peer, 'list_directory', swapped):
            for row in (first, second):
                for side in ('node', 'rust'):
                    test.assertEqual(row[side]['trace'], action_peer.contract(version, row, side))
            with test.assertRaisesRegex(ValueError, 'unreviewed host action'):
                host_actions.blocked(version, changed)
            with test.assertRaisesRegex(ValueError, 'wrong host directory receipt'):
                check_directory(tag, directory, baseline)


class HostListDirectory(unittest.TestCase):
    def test_peer_and_both_receipts_cannot_redefine_directory_cases(self):
        from scripts.product_cases.extensions.test_ledger import host_rows
        for version in ('0.21.0', '0.18.2'):
            check_peer_swaps(self, version, host_rows(version))

    def test_directory_sequence_in_both_profiles(self):
        _, _, fields, _ = render_history.fixture('host')
        self.assertEqual(tuple(expected_directories(fields['directory']['hosts'])), STEPS)
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            with self.subTest(version=version):
                cases = [case for case in host_actions.cases(version) if case['step'].startswith('dir-')]
                self.assertEqual(cases, plan(tag))

    def test_unknown_field_is_on_the_wire_and_only_in_node_json(self):
        _, kind, fields, _ = render_history.fixture('host')
        plain = host_peer.directory(fields['directory']['hosts'])
        changed = deepcopy(plain)
        changed['hosts'][0]['future_extension'] = dict(preserved=True)
        reply = dict(type=kind, payload=dict(requestId='$request-1', directory=changed))
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            with self.subTest(version=version):
                future, retry = plan(tag)[-2:]
                self.assertEqual(host_actions.cases(version).count(future), 1)
                for side, visible in (('node', changed), ('rust', plain)):
                    actual = host_actions.expected(version, future, side)
                    normal = host_actions.expected(version, retry, side)
                    trace = [*normal['trace'][:3], dict(type=kind, sha256=profiles.catalog.digest(reply))]
                    self.assertEqual(actual, dict(normal, trace=trace, stdout=output(visible['hosts'])))

    def test_recount_rejects_jointly_swapped_successful_lists(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            cases = [case for case in host_actions.cases(version) if case['path'] == 'host.ls']
            rows = {}
            for case in cases:
                node, rust = (host_actions.expected(version, case, side) for side in ('node', 'rust'))
                rows[case['step']] = dict(case, node=node, rust=rust, differences=evidence.delta(node, rust))
            directory = [rows['dir-' + step] for step in STEPS]
            check_directory(tag, directory, rows['json'])
            first, second = rows['dir-same-server'], rows['dir-same-source']
            for key in ('node', 'rust', 'differences'):
                first[key], second[key] = second[key], first[key]
            with self.subTest(version=version), self.assertRaises(ValueError):
                check_directory(tag, directory, rows['json'])

    def test_owner_and_summary_are_independent_of_the_public_greeting(self):
        _, _, public, _ = render_history.fixture('host')
        original = deepcopy(public)

        def directory(step):
            return host_peer.list_directory(public['directory']['hosts'], 'dir-' + step)

        complete = directory('retry')
        self.assertEqual(directory('public'), original['directory'])
        self.assertEqual(directory('public-owned'), dict(original['directory'], self=complete['self']))
        self.assertEqual(directory('no-owner'), dict(hosts=complete['hosts']))
        self.assertEqual(directory('other-owner'), dict(complete, self=dict(complete['self'], serverId='other-manager')))
        self.assertEqual(directory('owner-retry'), complete)
        owner = dict(self=complete['self'])
        self.assertEqual(directory('no-hosts'), owner)
        self.assertEqual(directory('null-hosts'), dict(owner, hosts=None))
        self.assertEqual(directory('empty'), dict(owner, hosts=[]))
        self.assertEqual(public, original)
        for step in ('missing', 'disabled', 'refused', 'dir-unknown'):
            with self.subTest(step=step), self.assertRaises(ValueError):
                host_peer.list_directory(public['directory']['hosts'], step)
