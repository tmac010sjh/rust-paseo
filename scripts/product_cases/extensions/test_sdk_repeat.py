"""Validate same-peer drift and exercise both complete SDK contracts twice."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import audit, bindings, build, ledger, profiles, sdk_events
from scripts.product_cases.extensions import sdk_repeat
from scripts.product_cases.extensions.test_ping_pair import FORWARD, REVERSE, pair, replay
from scripts.product_cases.extensions.test_recount import sdk_pass_reasons, sdk_plan, sdk_reasons
from scripts.product_cases.extensions.test_sdk_events import operation, signal as signal_case


def bound_profile(version, first, second):
    def report(rows):
        trace = sdk_events.index_events(version, rows)
        prefix = 'legacy:' if version == profiles.LEGACY_VERSION else ''
        entries = [dict(surface='ws', position='session.' + name, anchor=prefix + 'ws:session.' + name,
                        case_id=ledger.registration_id(version, 'ws', 'session.' + name),
                        linked_cases=details['planned']) for name, details in trace['index'].items()]
        trace['registrations'] = sdk_events.bind(version, rows, entries, trace['index'])
        return trace

    return dict(dual=dict(upstream_version=version, results=first), sdk_events=report(first),
                sdk_repeat=dict(upstream_version=version, results=second, sdk_events=report(second)))


def complete_profile(version, first, second):
    # Deliberately incomplete or relabelled inputs use bound_profile directly.
    profile = bound_profile(version, first, second)
    profile['sdk_repeat']['summary'] = sdk_repeat.compare(first, second)
    return profile


def played_retry(version):
    """Replay the isolated audioPlayed retry with Rust's extra rpc_error."""
    from process import result
    row = operation(version)

    def peer(side, received, correlated, trace):
        return dict(row[side], requests=2, received=received, outcome='ok', success=False,
                    correlated=correlated, assertion_ok=correlated, disk_sha256=None, trace_sha256=trace,
                    signal=dict(result='void', barrier=True, aligned=True, wire_count=received))

    node = peer('node', 1, True, 'ce46a8b6f101a46ef88517939808e7de8302f3993934a01ef003c83cd51e16f1')
    rust = peer('rust', 2, False, '40d0687f6953192d301d4d027cd77a77c412312a95f40f8cedf124079f098deb')
    return result(signal_case(version), node, rust)


class Repeat(unittest.TestCase):
    def test_recount_rejects_rewritten_sdk_receipts(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal_case(version)]
        rows = [replay(FORWARD, FORWARD), played_retry(version)]
        original = complete_profile(version, rows, deepcopy(rows))
        self.assertIn('sdk-repeat-difference', sdk_pass_reasons(version, original, cases))
        for attempt in ('first', 'repeat', 'both'):
            for change, patch in (
                    ('cleared', dict(status='matched', differences=[])),
                    ('skipped', dict(status='skipped')),
                    ('wrong-side', dict(differences=['node.assertion'])),
                    ('input', dict(case_sha256='0' * 64)),
                    ('boot', dict(boot=True)),
                    ('extra', dict(unexpected=True))):
                first, second = deepcopy(rows), deepcopy(rows)
                if attempt != 'repeat':
                    first[1].update(patch)
                if attempt != 'first':
                    second[1].update(patch)
                # Refresh both event indexes and digests, retaining the real peer observations.
                altered = bound_profile(version, first, second)
                with self.subTest(attempt=attempt, change=change), self.assertRaises(ValueError):
                    sdk_pass_reasons(version, altered, cases)

    def test_recount_rejects_the_same_omission_on_both_passes(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal_case(version)]
        ping = replay(FORWARD, FORWARD)
        signal = played_retry(version)
        rows = [ping, signal]
        sample = complete_profile(version, rows, deepcopy(rows))
        sample['dual']['results'] = [dict(driver='cli'), *rows]
        self.assertIn('sdk-undeclared', sdk_pass_reasons(version, sample, cases))
        # A valid focused sample cannot stand in for the entire SDK plan.
        with self.assertRaisesRegex(ValueError, 'SDK execution plan'):
            sdk_reasons(version, sample)
        for change, first, second, attempt in (
                ('both', [ping], [ping], 'first'),
                ('first', [ping], rows, 'first'),
                ('repeat', rows, [ping], 'repeat'),
                ('reordered', rows[::-1], rows[::-1], 'first'),
                ('driver', rows, [ping, dict(signal, driver='cli')], 'repeat')):
            # Rebuild all indexes, links and execution digests after each mutation.
            altered = bound_profile(version, first, second)
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'SDK execution plan: ' + attempt):
                sdk_pass_reasons(version, altered, cases)

    def test_recount_uses_each_versions_api_order(self):
        for version in (profiles.VERSION, profiles.LEGACY_VERSION):
            with self.subTest(version=version):
                self.assertEqual(sdk_plan(version), sdk_events.contract(version))

    def test_recount_checks_declarations_against_the_sdk_plan(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal_case(version)]
        signal = played_retry(version)
        rows = [replay(FORWARD, FORWARD), signal]
        links = signal['related']
        original = complete_profile(version, rows, deepcopy(rows))
        self.assertIn('sdk-undeclared', sdk_pass_reasons(version, original, cases))
        for attempt in ('first', 'repeat'):
            for change, related in (
                    ('claim-error', [*links, 'legacy:ws:session.out:rpc_error']),
                    ('drop-pong', links[:-1]),
                    ('duplicate', [*links, links[0]]),
                    ('wrong-version', operation(profiles.VERSION)['related'])):
                altered = deepcopy(original)
                first, second = altered['dual']['results'], altered['sdk_repeat']['results']
                target = first if attempt == 'first' else second
                target[1]['related'] = related
                if change in ('claim-error', 'drop-pong'):
                    # Rebuild even the planned positions and missing/extra attribution.
                    altered = bound_profile(version, first, second)
                else:
                    trace = (altered if attempt == 'first' else altered['sdk_repeat'])['sdk_events']
                    trace['execution'] = ledger.execution(target)
                with self.subTest(attempt=attempt, change=change), self.assertRaisesRegex(
                        ValueError, 'SDK case declarations'):
                    sdk_pass_reasons(version, altered, cases)

    def test_recount_requires_bound_event_registrations(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal_case(version)]
        signal = played_retry(version)
        rows = [replay(FORWARD, FORWARD), signal]
        profile = complete_profile(version, rows, deepcopy(rows))
        self.assertEqual(sdk_pass_reasons(version, profile, cases), {
            'sdk-undeclared', 'sdk-sequence', 'sdk-fields', 'sdk-repeat-events', 'sdk-repeat-difference'})
        error = 'out:rpc_error'
        for attempt in ('first', 'repeat'):
            for change in ('missing', 'drop-error', 'wrong-event', 'wrong-version', 'extra', 'unknown'):
                altered = deepcopy(profile)
                trace = (altered if attempt == 'first' else altered['sdk_repeat'])['sdk_events']
                ids = trace['registrations']
                if change == 'missing':
                    del trace['registrations']
                elif change == 'drop-error':
                    del ids[error]
                elif change == 'wrong-event':
                    ids[error] = ids['out:pong']
                elif change == 'wrong-version':
                    ids[error] = ledger.registration_id(profiles.VERSION, 'ws', 'session.' + error)
                elif change == 'extra':
                    ids['out:unexpected'] = ids[error]
                else:
                    trace['unexpected'] = True
                with self.subTest(attempt=attempt, change=change), self.assertRaises(ValueError):
                    sdk_pass_reasons(version, altered, cases)

    def test_recount_binds_execution_and_blocked_to_each_pass(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version)]
        first, second = [replay(FORWARD, FORWARD)], [replay(FORWARD, REVERSE)]
        profile = complete_profile(version, first, second)
        expected = {'sdk-repeat-difference', 'sdk-repeat-drift', 'sdk-repeat-events'}
        self.assertEqual(sdk_pass_reasons(version, profile, cases), expected)
        initial, repeated = profile['sdk_events'], profile['sdk_repeat']['sdk_events']
        for attempt, trace, other in (('first', initial, repeated), ('repeat', repeated, initial)):
            execution = trace['execution']
            for change, patch in (
                    ('missing', dict(execution=None)),
                    ('count', dict(execution=dict(execution, count=True))),
                    ('order', dict(execution=dict(execution, order=ledger.digest([])))),
                    ('other-pass', dict(execution=other['execution'])),
                    ('verdict', dict(blocked=other['blocked'])),
                    ('type', dict(blocked=int(trace['blocked'])))):
                altered = deepcopy(profile)
                (altered if attempt == 'first' else altered['sdk_repeat'])['sdk_events'].update(patch)
                with self.subTest(attempt=attempt, change=change), self.assertRaises(ValueError):
                    sdk_pass_reasons(version, altered, cases)

    def test_recount_requires_each_event_position_on_both_passes(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal_case(version)]
        signal = played_retry(version)
        ping = replay(FORWARD, FORWARD)
        rows = [ping, signal]
        profile = complete_profile(version, rows, deepcopy(rows))
        self.assertIn('sdk-undeclared', sdk_pass_reasons(version, profile, cases))
        for attempt in ('first', 'repeat'):
            for change in ('drop-error', 'move-error', 'duplicate', 'boolean', 'planned'):
                altered = deepcopy(profile)
                index = (altered if attempt == 'first' else altered['sdk_repeat'])['sdk_events']['index']
                if change == 'drop-error':
                    del index['out:rpc_error']['rust'][signal['case_id']]
                elif change == 'move-error':
                    index['out:rpc_error']['rust'][signal['case_id']] = [4]
                elif change == 'duplicate':
                    index['out:pong']['node'][ping['case_id']] = [3, 3]
                elif change == 'boolean':
                    index['in:ping']['rust'][ping['case_id']][0] = True
                else:
                    index['in:ping']['planned'].reverse()
                with self.subTest(attempt=attempt, change=change), self.assertRaises(ValueError):
                    sdk_pass_reasons(version, altered, cases)

    def test_identical_peer_changes_are_not_a_match(self):
        peer = dict(sequence=['in:ping', 'out:pong'], correlated=True)
        row = dict(case_id='ping', node=peer, rust=peer, status='matched')
        later = deepcopy(row)
        later['node']['sequence'].reverse()
        self.assertEqual(sdk_repeat.drift([row], [later]),
                         {'node.order':['ping'], 'rust.order':['ping']})
        later['rust']['correlated'] = 1
        changes = sdk_repeat.drift([row], [later])
        for side in ('node','rust'):
            self.assertEqual(changes[side + '.correlated'], ['ping'])

    def test_failed_twice_stays_blocking(self):
        row = dict(case_id='ping', status='different', node={}, rust={})
        summary = sdk_repeat.compare([row], [deepcopy(row)])
        self.assertFalse(summary['changes'])
        self.assertEqual(summary['different'], {'first':['ping'], 'second':['ping']})

    @unittest.skipUnless(os.environ.get('RP13L_CONTROL_DIR'), 'requires private helper and CLI')
    def test_real_two_pass_evidence(self):
        stage = Path(os.environ['RP13L_CONTROL_DIR']).resolve(strict=True)
        cli, helper = (stage / name for name in (build.CLI, build.HELPER))
        original = [profiles.file_hash(p) for p in (cli, helper)]
        plans, _ = profiles.profiles()
        _, rust = audit.discover(helper)
        for version, _, static in audit.check_registrations(plans, rust, lambda *_: None):
            with self.subTest(version=version):
                profile = plans[version]
                cases = sdk_events.contract(version)
                rows = profiles.run.run_sdk(cases, cli, profile['oracle'])
                dual = dict(upstream_version=version, results=rows, case_count=len(rows))
                trace = sdk_events.check(version, dual, static['entries'])
                repeat = sdk_repeat.execute(version, profile, cli, dual, static['entries'])
                report = dict(dual=dual, static=static, sdk_events=trace, sdk_repeat=repeat)
                flags = bindings.event_checks(version, report)
                self.assertEqual(sdk_reasons(version, report), {k for k,v in flags.items() if v})
                summary = repeat['summary']
                self.assertEqual(len(repeat['results']), len(cases))
                differences = any(r['status'] != 'matched' for r in rows + repeat['results'])
                self.assertEqual(flags['sdk-repeat-difference'], differences)
                self.assertEqual(flags['sdk-repeat-events'], repeat['sdk_events']['blocked'])
                self.assertEqual(flags['sdk-repeat-drift'], bool(summary['changes']))
                self.assertEqual(summary['first'], trace['execution'])
                self.assertEqual(summary['second'], repeat['sdk_events']['execution'])
                print('SDK repeat', version, len(cases), summary['timestamps'],
                      {k:len(v) for k,v in summary['changes'].items()}, flush=True)
                for change in ('missing', 'empty', 'reorder', 'wrong-input', 'version', 'status',
                               'timestamp', 'disk', 'index', 'order', 'execution', 'first', 'summary'):
                    altered = deepcopy(repeat)
                    second = altered['results']
                    entry = next(r for r in second if r.get('journey') == 'workspace-title')
                    if change == 'missing':
                        second.pop()
                    elif change == 'empty':
                        second.clear()
                    elif change == 'reorder':
                        second.reverse()
                    elif change == 'wrong-input':
                        entry['case_sha256'] = 'b'*64
                    elif change == 'version':
                        altered['upstream_version'] = 'unknown'
                    elif change == 'status':
                        entry['status'] = 'skipped'
                    elif change == 'timestamp':
                        workspace = entry['rust']['workspace']
                        workspace['timestamp_format'] = ('millis' if workspace['timestamp_format'] == 'other'
                                                         else 'other')
                    elif change == 'disk':
                        entry['rust']['disk_sha256'] = '0'*64
                    elif change == 'index':
                        altered['sdk_events']['index'].clear()
                    elif change == 'order':
                        next(r for r in second if r['scenario'] == 'played-retry')['rust']['sequence'].reverse()
                    elif change == 'execution':
                        altered['summary']['second']['order'] = 'a'*64
                    elif change == 'first':
                        altered['summary']['first']['evidence'] = 'a'*64
                    else:
                        altered['summary'] = {}
                    with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                        sdk_repeat.verify(version, dual, static['entries'], altered)
                with self.assertRaises(ValueError):
                    bindings.event_checks(version, dict(report, sdk_repeat=None))
        self.assertEqual(original, [profiles.file_hash(p) for p in (cli, helper)])
