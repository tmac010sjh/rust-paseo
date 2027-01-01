"""Exercise SDK event attribution, including already-failing operations."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import ledger, review
from scripts.product_cases.extensions.profiles import LEGACY_VERSION, VERSION, run
from scripts.product_cases.extensions.sdk_events import bind, check, contract, index_events
from scripts.product_cases.extensions.test_recount import event_reasons


def signal(version):
    old = version == LEGACY_VERSION
    cases = run.sdk.compile_sdk(run.sdk.sdk_specs(old), legacy=old)
    return next(case for case in cases if case['scenario'] == 'played-retry')


def operation(version):
    case = signal(version)
    return dict(case_id=case['case_id'], related=case['related'],
                node=dict(sequence=['in:audio_played','in:ping','out:pong']),
                rust=dict(sequence=['in:audio_played','in:ping','out:rpc_error','out:pong']))


class SdkEvents(unittest.TestCase):
    def test_actual_error_is_independent_of_declared_response(self):
        for version in review.VERSIONS:
            row = operation(version)
            cid = row['case_id']
            unexpected = 'out:rpc_error'
            self.assertFalse(any(key.endswith(unexpected) for key in row['related']))
            report = index_events(version, [row])
            self.assertEqual(report['index'][unexpected],
                             dict(planned=[], node={}, rust={cid:[3]}))
            self.assertEqual(report['extra'], {'node':{}, 'rust':{cid:[unexpected]}})
            self.assertEqual(report['changed'], {cid:'events'})
            self.assertEqual(report['index']['out:pong']['rust'], {cid:[4]})

    def test_recount_requires_exact_event_attribution(self):
        for version in review.VERSIONS:
            row = operation(version)
            cid = row['case_id']
            row['node']['sequence'].remove('out:pong')
            trace = index_events(version, [row])
            self.assertEqual(event_reasons([row], trace), {'sdk-undeclared', 'sdk-missing', 'sdk-sequence'})
            for altered in (
                    {**trace, 'unexpected': True},
                    {key: value for key, value in trace.items() if key != 'ping_order'},
            ):
                with self.subTest(version=version, change='event-schema'), self.assertRaises(ValueError):
                    event_reasons([row], altered)
            empty = dict(node={}, rust={})
            for field, dropped, wrong in (
                    ('extra', empty, dict(node={cid:['out:rpc_error']}, rust={})),
                    ('missing', empty, dict(node={}, rust={cid:['out:pong']})),
                    ('changed', {}, {cid:'order'})):
                for change, value in (('drop', dropped), ('misattribute', wrong)):
                    with self.subTest(version=version, field=field, change=change), self.assertRaises(ValueError):
                        event_reasons([row], {**trace, field: value})

    def test_same_sequence_cannot_excuse_an_unexpected_event_or_missing_ping(self):
        row = operation(LEGACY_VERSION)
        row['rust']['sequence'].remove('in:ping')
        row['node'] = deepcopy(row['rust'])
        result = index_events(LEGACY_VERSION, [row])
        self.assertEqual(result['changed'], {})
        for peer in ('node','rust'):
            self.assertEqual(result['missing'][peer], {row['case_id']:['in:ping']})
            self.assertEqual(result['extra'][peer], {row['case_id']:['out:rpc_error']})
        self.assertTrue(result['blocked'])

    def test_duplicate_order_and_direction_are_not_sets(self):
        row = operation(VERSION)
        row['rust'] = deepcopy(row['node'])
        initial = index_events(VERSION,[row])
        self.assertFalse(initial['blocked'])
        for sequence, kind in [(['in:ping','out:pong','out:pong'],'events'),
                               (['out:pong','in:ping'],'order'), (['out:pong','out:pong'],'events')]:
            row['rust']['sequence'][1:] = sequence
            observed = index_events(VERSION, [row])
            self.assertTrue(observed['blocked'])
            self.assertEqual(observed['changed'], {row['case_id']:kind})
            self.assertIn('sdk-sequence', event_reasons([row], observed))
            self.assertEqual(observed['index']['out:pong']['rust'][row['case_id']],
                             [i for i, event in enumerate(sequence, 2) if event == 'out:pong'])
            with self.assertRaises(ValueError):
                ledger.verify(initial, observed)

    def test_identical_new_event_duplicate_case_and_bad_versions_fail(self):
        row = operation(VERSION)
        for invalid in ([], [row,row], [operation(LEGACY_VERSION)],
                        [dict(row, related=operation(LEGACY_VERSION)['related'])]):
            with self.assertRaises(ValueError):
                index_events(VERSION, invalid)
        for label in ('out:unknown','in:unknown','unexpected','out:', 'out:ping', 'out:extra'):
            peer = dict(sequence=[label])
            with self.assertRaises(ValueError):
                index_events(VERSION, [dict(row,node=peer,rust=peer)])

    def test_nested_session_name_keeps_its_prefix(self):
        row = operation(VERSION)
        name = 'in:session.events.set_subscription.request'
        row['related'] = [*row['related'],'ws:session.' + name]
        row['node']['sequence'].append(name)
        result = index_events(VERSION, [row])
        self.assertEqual(result['index'][name]['planned'], [row['case_id']])
        self.assertEqual(result['missing']['rust'], {row['case_id']:[name]})

    def test_actual_unplanned_reply_requires_its_own_static_registration(self):
        for version in review.VERSIONS:
            row = operation(version)
            index = index_events(version, [row])['index']
            prefix = 'legacy:' if version == LEGACY_VERSION else ''
            entries = []
            for event, details in index.items():
                name = 'session.' + event
                entries.append(dict(surface='ws', position=name, anchor=prefix + 'ws:' + name,
                                    linked_cases=details['planned'], case_id=ledger.registration_id(version,'ws',name)))
            result = bind(version, [row], entries, index)
            reply, = [r for r in entries if r['position'] == 'session.out:rpc_error']
            self.assertEqual(result['out:rpc_error'], reply['case_id'])
            self.assertEqual(reply['linked_cases'], [])
            rest = [r for r in entries if r != reply]
            for bad in (rest, [*entries, reply], [*rest, dict(reply, anchor='ws:session.out:pong')],
                        [*rest, dict(reply, linked_cases=[row['case_id']])],
                        [*rest, dict(reply, case_id=rest[0]['case_id'])]):
                with self.subTest(version=version), self.assertRaises(ValueError):
                    bind(version, [row], bad, index)

    def test_unchanged_sequence_cannot_hide_payload_type_or_disk_changes(self):
        row = operation(VERSION)
        row['rust'] = deepcopy(row['node'])
        row['node'].update(trace_sha256='a'*64, disk_sha256='b'*64, watch={'aligned':True})
        row['rust'].update(trace_sha256='c'*64, disk_sha256=None, watch={'aligned':1})
        result = index_events(VERSION, [row])
        self.assertTrue(result['blocked'])
        self.assertEqual(result['changed'], {})
        self.assertEqual(result['fields'], {row['case_id']:['disk_sha256','trace_sha256','watch.aligned']})

    def test_shared_batch_difference_does_not_relabel_a_matching_reply(self):
        row = operation(VERSION)
        row['rust'] = deepcopy(row['node'])
        row['node']['connection'] = dict(batch='first', batch_sha256='a'*64)
        row['rust']['connection'] = dict(batch='first', batch_sha256='b'*64)
        trace = index_events(VERSION, [row])
        self.assertTrue(trace['blocked'])
        self.assertEqual(trace['fields'], {})
        self.assertEqual(trace['batches'], {'first':[row['case_id']]})
        row['node']['connection']['settled'] = True
        trace = index_events(VERSION, [row])
        self.assertEqual(trace['fields'], {row['case_id']:['connection.settled']})

    def test_recount_separates_reply_fields_from_shared_batches(self):
        for version in review.VERSIONS:
            rows = []
            for case in contract(version):
                if not case['scenario'].startswith('connection-first-'):
                    continue
                sequence = [link.split('ws:session.')[1] for link in case['related']]
                node = dict(sequence=sequence, connection=dict(batch='first', batch_sha256='a'*64))
                rust = deepcopy(node)
                rust['connection']['batch_sha256'] = 'b'*64
                rows.append(dict(case_id=case['case_id'], related=case['related'], node=node, rust=rust))
            first, sibling = [row['case_id'] for row in rows]
            rows[0]['node']['listing'] = dict(sdk=True, wire=[])
            rows[0]['rust']['listing'] = dict(sdk=1, wire=None)
            trace = index_events(version, rows)
            paths = ['listing.sdk', 'listing.wire']
            self.assertEqual(trace['fields'], {first: paths})
            self.assertEqual(trace['batches'], {'first': [first, sibling]})
            self.assertEqual(event_reasons(rows, trace), {'sdk-fields', 'sdk-batches'})
            for key, altered in (
                    ('fields', {}), ('fields', {sibling: paths}), ('fields', {first: ['listing']}),
                    ('batches', {}), ('batches', {'first': [first]}), ('batches', {'first': [sibling, first]})):
                with self.subTest(version=version, key=key, altered=altered), self.assertRaises(ValueError):
                    event_reasons(rows, {**trace, key: altered})

    def test_full_set_is_exact_and_versioned(self):
        for version in review.VERSIONS:
            cases = contract(version)
            self.assertEqual(len({case['case_id'] for case in cases}), 137)
            self.assertEqual(sum(c.get('journey') == 'workspace-watch' for c in cases), 12)
            with self.assertRaises(ValueError):
                check(version, dict(upstream_version=version, case_count=0, results=[]), [])
        with self.assertRaises(ValueError):
            check(LEGACY_VERSION, dict(upstream_version=VERSION, case_count=0, results=[]), [])
