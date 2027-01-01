"""Same labels, different reply identities in the legacy concurrent SDK replay."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import build, ledger, profiles, review, sdk_events, sdk_repeat
from scripts.product_cases.extensions.profiles import LEGACY_VERSION, VERSION, run

# Regression inputs from the two normalized traces of audit-gk9p7la2.
FORWARD = '5473454335ae2c7c5ef434ed32407c4909912271a7a35861b582f3163dad12ee'
REVERSE = '19aeef46def18bd143cdf85d763b5a9e9d44a349e7c0bffc021ac0a3b22251d0'


def pair(version):
    case, = [c for c in sdk_events.contract(version) if c['scenario'] == 'inflight-pair']
    return case


def replay(*hashes):
    from process import result
    case = pair(LEGACY_VERSION)
    peer = dict(sequence=['in:ping', 'in:ping', 'out:pong', 'out:pong'], requests=2, received=2,
                success=True, correlated=True, outcome='ok', assertion_ok=True, disk_sha256=None)
    return result(case, *(dict(peer, trace_sha256=value) for value in hashes))


def check_ping(version, rows, events):
    tag = {VERSION:'v021', LEGACY_VERSION:'v0182'}[version]
    cid = f'rp13b.transport.sdk.ping.inflight-pair.{tag}.r1'
    pair, = [r for r in rows if r['case_id'] == cid]
    orders = {}
    for side in ('node','rust'):
        peer = pair[side]
        order = {FORWARD:[1,2], REVERSE:[2,1]}.get(peer['trace_sha256'])
        if order is None:
            raise ValueError('unknown concurrent ping trace')
        ledger.verify(dict(sequence=['in:ping','in:ping','out:pong','out:pong'], requests=2, received=2,
                           outcome='ok', success=True, assertion_ok=True, correlated=True, disk_sha256=None,
                           trace_sha256=peer['trace_sha256']), peer)
        orders[side] = order
    ledger.verify({cid:orders}, events['ping_order'])


class PingPair(unittest.TestCase):
    def test_same_labels_cannot_establish_reply_order(self):
        rows = [replay(FORWARD, REVERSE)]
        events = sdk_events.index_events(LEGACY_VERSION, rows)
        check_ping(LEGACY_VERSION, rows, events)
        for altered in ([], rows * 2, [replay(FORWARD, FORWARD)], [replay(FORWARD, '0'*64)]):
            with self.assertRaises(ValueError):
                check_ping(LEGACY_VERSION, altered, events)
        with self.assertRaises(ValueError):
            check_ping(VERSION, rows, events)

    def test_legacy_only_rust_replies_reverse_with_same_labels(self):
        first, second = replay(FORWARD, FORWARD), replay(FORWARD, REVERSE)
        cid = 'rp13b.transport.sdk.ping.inflight-pair.v0182.r1'
        self.assertEqual(first['case_id'], cid)
        summary = sdk_repeat.compare([first], [second])
        self.assertEqual(summary['changes'], {'rust.fields':[cid], 'rust.trace_sha256':[cid]})
        self.assertEqual(summary['different'], {'first':[], 'second':[cid]})
        trace = sdk_events.index_events(LEGACY_VERSION, [second])
        self.assertTrue(trace['blocked'])
        self.assertEqual(trace['changed'], {})
        self.assertEqual(trace['fields'], {cid:['trace_sha256']})
        self.assertEqual(trace['ping_order'], {cid:dict(node=[1,2], rust=[2,1])})
        with self.assertRaises(ValueError):
            ledger.verify(summary['first'], summary['second'])

    def test_shared_change_and_unrecognized_payload_cannot_disappear(self):
        first, second = replay(FORWARD, FORWARD), replay(REVERSE, REVERSE)
        cid = first['case_id']
        summary = sdk_repeat.compare([first], [second])
        self.assertEqual(summary['different'], {'first':[], 'second':[]})
        for side in ('node', 'rust'):
            self.assertEqual(summary['changes'][side + '.trace_sha256'], [cid])
        for patch in (dict(trace_sha256='0'*64), dict(success=1), dict(received=1),
                      dict(correlated=False), dict(sequence=['in:ping','out:pong'])):
            bad = deepcopy(first)
            for side in ('node', 'rust'):
                bad[side].update(patch)
            with self.subTest(keys=list(patch)):
                report = sdk_events.index_events(LEGACY_VERSION, [bad])
                self.assertTrue(report['blocked'])
                self.assertEqual(report['ping_order'][cid], dict(node=None, rust=None))
        with self.assertRaises(ValueError):
            sdk_repeat.compare([first], [])

    @unittest.skipUnless(os.environ.get('RP13L_ORDER_CLI'), 'requires staged CLI')
    def test_current_clients_and_isolated_daemons(self):
        cli = Path(os.environ['RP13L_ORDER_CLI']).resolve(strict=True)
        self.assertEqual(cli.name, build.CLI)
        plans, _ = profiles.profiles()
        for version in review.VERSIONS:
            case = pair(version)
            for n in range(2):
                with self.subTest(version=version, attempt=n):
                    rows = run.run_sdk([case], cli, plans[version]['oracle'])
                    run.dispatch.checked_batch([case], rows)
                    trace = sdk_events.index_events(version, rows)
                    check_ping(version, rows, trace)
                    orders = trace['ping_order'][case['case_id']]
                    for order in orders.values():
                        self.assertIn(order, ([1,2], [2,1]))
                    self.assertEqual(trace['blocked'], orders['node'] != orders['rust'])
                    print('ping', version, n + 1, orders, flush=True)
