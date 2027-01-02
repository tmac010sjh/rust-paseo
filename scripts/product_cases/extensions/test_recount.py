"""Cross-check draft verdicts without consulting the collector's blocker list."""
from collections import Counter, defaultdict
from copy import deepcopy
from hashlib import sha256
import json
import re
import unittest

from scripts.product_cases.extensions import audit, bindings, evidence, journey, ledger, profiles, review, sdk_events
from scripts.product_cases.extensions.placements import EMPTY
from scripts.product_cases.extensions.profiles import CATALOG, read, run
from scripts.product_cases.extensions.test_alias_actions import check_actions
from scripts.product_cases.extensions.test_host_actions import check_hosts
from scripts.product_cases.extensions.test_host_directory import check_directory
from scripts.product_cases.extensions.test_host_history import check_cli_history
from scripts.product_cases.extensions.test_host_list_public import check_list_renderings
from scripts.product_cases.extensions.test_incidents import REPLAYS, WAIT, substitutions
from scripts.product_cases.extensions.test_inspect_history import check_inspect_history
from scripts.product_cases.extensions.test_message_recount import check_message_peer
from scripts.product_cases.extensions.test_pending import check_pending
from scripts.product_cases.extensions.test_placements import placement_reasons
from scripts.product_cases.extensions.test_ping_pair import FORWARD, REVERSE, check_ping, replay
from scripts.product_cases.extensions.test_scope_outcomes import check_scope_outcomes
from scripts.product_cases.extensions.test_send_contract import check_sends
from scripts.product_cases.extensions.test_send_history import check_history


# This is deliberately a recount-local protocol table.  It must not call the
# collector's claims or registered-route reviewer, since doing that would let
# one changed implementation decide whether its own evidence is complete.
_ROUTE_STEPS = ('online', 'first', 'sibling', 'survivor', 'retry', 'release',
                'restored', 'reopen', 'close', 'disabled', 'removed')
_ROUTE_OPENS = ('first', 'sibling', 'retry', 'reopen')
_ROUTE_FEATURES = {
    '0.21.0': 'ff199e8201c12c1293f731819734e0b24b32894f9ca2eb130db65e2c3acada89',
    '0.18.2': 'a0aaed25fcb55bf62a015d101051cb9eaf6e35c5bba6bf728ffa238011ddd5a4',
    'rust': 'aa253304255d28cc9cd3ba89db7a0f4b15827a61d38bd30032de85c34e5565fd',
}
_ROUTE_GRANTS = ['daemon.read', 'daemon.manage', 'tunnel.manage', 'access.manage',
                 'workspace.read', 'workspace.write', 'workspace.manage',
                 'automation.manage', 'hub.execute']
_ROUTE_SAVED = ['registrationId', 'serverId', 'label', 'source', 'metadata', 'enabled',
                'status', 'targetDescription', 'lastOnlineAt', 'nextRetryAt', 'error']
_ROUTE_FIELDS = {
    '0.21.0': ['capabilities', 'desktopManaged', 'features', 'hostname', 'machineKind',
               'permissions', 'protocolVersion', 'serverId', 'sourceId', 'status', 'version',
               'localCredentialAuth', 'passwordConfigured', 'passwordManagedByEnv'],
    '0.18.2': ['capabilities', 'desktopManaged', 'features', 'hostname', 'machineKind',
               'permissions', 'protocolVersion', 'serverId', 'sourceId', 'status', 'version'],
}


def _route_exchange(request, response):
    return ['in:' + request, 'raw:' + response, 'sdk:' + response]


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _same(actual, expected):
    # Ordinary dict equality treats a JSON boolean as the number 0 or 1.
    return ledger.digest(actual) == ledger.digest(expected)


def _recount_physical_link(version, local):
    """Recompute the three physical-link receipts from their raw projections."""
    rows = local.get('host_multiplexing')
    _require(isinstance(rows, list) and len(rows) == 3, 'missing physical link receipts')
    different = []
    for boot, row in enumerate(rows, 1):
        expected_id = evidence.case_id(version, f'sdk.hosts.route.{boot}')
        _require(set(row) == {'case_id', 'boot', 'initial_sha256', 'node', 'rust'},
                 'malformed physical link receipt')
        _require(row['case_id'] == expected_id and _same(row['boot'], boot),
                 'misattributed physical link receipt')
        node, rust = row['node'], row['rust']
        _require(row['initial_sha256'] == journey.initial_hash(boot),
                 'wrong physical link initial state')
        for peer, is_node in ((node, True), (rust, False)):
            _require(set(peer) == {'case_id', 'capability', 'open', 'hello', 'refusal', 'close'},
                     'incomplete physical link projection')
            _require(peer['case_id'] == expected_id, 'cross-version physical link projection')
            _require(_same(peer['capability'], {'wire': True, 'sdk': True}),
                     'wrong physical link capability')
            _require(_same(peer['open'], {'sequence': _route_exchange(
                'hosts.link.open.request', 'hosts.link.open.response')}),
                     'wrong physical link open sequence')
            feature_names = {'connectedHosts', 'hostMultiplexing'} if is_node else {'connectedHosts'}
            expected_features = {name: True for name in feature_names}
            _require(_same(peer['hello'], {
                'sequence': _route_exchange('hosts.route.frame.request', 'hosts.route.frame'),
                'frame': 'server_info', 'features': expected_features,
                'features_sha256': _ROUTE_FEATURES[version if is_node else 'rust'],
            }), 'wrong physical link hello projection')
            expected_error = ('Unknown host rp13l-missing-host' if is_node
                              else 'Unknown host identity')
            _require(_same(peer['refusal'], {
                'sequence': _route_exchange('hosts.route.open.request', 'rpc_error'),
                'code': 'host_unknown', 'request_type': 'hosts.route.open.request',
                'error_sha256': ledger.digest(expected_error),
            }), 'wrong physical link refusal')
            close = ['in:hosts.route.close.request', 'in:hosts.list.request']
            if is_node:
                close += ['raw:hosts.route.closed', 'sdk:hosts.route.closed']
            close += ['raw:hosts.list.response', 'sdk:hosts.list.response']
            _require(_same(peer['close'], {'sequence': close, 'events': 2 if is_node else 0}),
                     'wrong physical link close order')
        _require(delta(node, rust), 'physical link difference was erased')
        different.append(expected_id)
    return dict(case_ids=[row['case_id'] for row in rows], positive=[], different=different,
                boundary=True, witness=False)


def _recount_registered_routes(version, local):
    """Recompute registered-route behavior without consulting ``host_routes``."""
    rows = local.get('host_routes')
    _require(isinstance(rows, list) and len(rows) == len(_ROUTE_STEPS),
             'missing registered host route receipts')
    expected_ids = [evidence.case_id(version, f'sdk.hosts.registered.{step}')
                    for step in _ROUTE_STEPS]
    opens = []
    for index, (row, step, expected_id) in enumerate(zip(rows, _ROUTE_STEPS, expected_ids, strict=True)):
        expected_boot = 1 if index < _ROUTE_STEPS.index('restored') else 2
        _require(set(row) == {'case_id', 'step', 'boot', 'node', 'rust', 'differences'},
                 'malformed registered host route receipt')
        _require(row['case_id'] == expected_id and row['step'] == step and _same(row['boot'], expected_boot),
                 'misattributed registered host route receipt')
        node, rust = row['node'], row['rust']
        for peer in (node, rust):
            _require(peer.get('step') == step and _same(peer.get('boot'), expected_boot)
                     and peer.get('case_id') == expected_id,
                     'misattributed registered route projection')
        node = {key: value for key, value in node.items()
                if key not in {'step', 'boot', 'case_id'}}
        rust = {key: value for key, value in rust.items()
                if key not in {'step', 'boot', 'case_id'}}
        actual_difference = delta(node, rust)
        _require(row['differences'] == actual_difference, 'stale registered route differences')
        rust_keys = [*_ROUTE_SAVED[:2], 'connection', *_ROUTE_SAVED[2:]]
        if step in ('online', 'restored'):
            first = step == 'online'
            node_keys = ([_ROUTE_SAVED[0], _ROUTE_SAVED[1], 'connection', _ROUTE_SAVED[2],
                          _ROUTE_SAVED[4], _ROUTE_SAVED[3], *_ROUTE_SAVED[5:]]
                         if first else [*_ROUTE_SAVED, 'connection'])
            for peer, is_node in ((node, True), (rust, False)):
                expected = dict(status='online', saved='online', source='owner', count=1,
                                hostMultiplexing=True, keys=node_keys if is_node else rust_keys)
                if is_node and version == '0.18.2':
                    expected['fields'] = sorted(_ROUTE_SAVED)
                else:
                    expected['fields'] = sorted([*_ROUTE_SAVED, 'connectedAt', 'permissions', 'version'])
                    expected['permissions'] = _ROUTE_GRANTS
                _require(_same(peer, expected), 'wrong registered route online summary')
        elif step in _ROUTE_OPENS:
            opens.append(expected_id)
            sequence = (_route_exchange('hosts.route.open.request', 'hosts.route.open.response')
                        + _route_exchange('hosts.route.frame.request', 'hosts.route.frame') * 2)
            for peer, is_node in ((node, True), (rust, False)):
                expected = {
                    'sequence': sequence, 'count': 0, 'fields': sorted(_ROUTE_FIELDS[version]),
                    'features': _ROUTE_FEATURES[version if is_node else 'rust'],
                    'scope': 'rp13l-B' if step == 'sibling' else 'rp13l-A',
                    'permissions': _ROUTE_GRANTS if is_node else ['daemon.read', 'workspace.read',
                                                                   'workspace.write'],
                }
                if is_node:
                    expected['hostMultiplexing'] = True
                _require(_same(peer, expected), 'wrong registered route open projection')
        elif step == 'survivor':
            expected = {'sequence': ['in:hosts.route.close.request', 'in:hosts.route.frame.request',
                                     'in:hosts.route.frame.request', 'raw:hosts.route.frame',
                                     'sdk:hosts.route.frame'], 'count': 0}
            _require(_same(node, expected) and _same(rust, expected), 'wrong surviving route order')
        elif step == 'release':
            expected = {'sequence': ['in:hosts.route.close.request', 'in:hosts.route.close.request',
                                     'in:hosts.list.request', 'raw:hosts.list.response',
                                     'sdk:hosts.list.response'], 'count': 1}
            _require(_same(node, expected) and _same(rust, expected), 'wrong route release order')
        elif step == 'close':
            expected = {'sequence': ['in:hosts.route.close.request', 'in:hosts.list.request',
                                     'raw:hosts.list.response', 'sdk:hosts.list.response'], 'count': 1}
            _require(_same(node, expected) and _same(rust, expected), 'wrong route close order')
        elif step == 'disabled':
            expected_sequence = (_route_exchange('hosts.update.request', 'hosts.update.response')
                                 + _route_exchange('hosts.route.open.request', 'rpc_error'))
            refusal = dict(sequence=expected_sequence, code='host_disabled')
            _require(_same(node, dict(refusal, keys=[*_ROUTE_SAVED, 'connection'],
                                      error=ledger.digest('Enable host $destination before using it'))),
                     'wrong Node disabled route refusal')
            _require(_same(rust, dict(refusal, keys=rust_keys,
                                      error=ledger.digest('Enable this host before using it'))),
                     'wrong Rust disabled route refusal')
        elif step == 'removed':
            expected = {'sequence': _route_exchange('hosts.remove.request', 'hosts.remove.response'),
                        'count': 0}
            _require(_same(node, expected) and _same(rust, expected), 'wrong removed route result')
    expected_difference_indices = {0, 1, 2, 4, 6, 7, 9}
    actual_indices = {index for index, row in enumerate(rows) if row['differences']}
    _require(actual_indices == expected_difference_indices, 'registered route difference set drift')
    expected_open_ids = [expected_ids[index] for index in (1, 2, 4, 7)]
    _require(opens == expected_open_ids, 'registered route opening set drift')
    return dict(case_ids=expected_ids, opened=opens,
                different=[expected_ids[index] for index in sorted(expected_difference_indices)])


def recount_multiplexing_boundary(version, local):
    physical = _recount_physical_link(version, local)
    registered = _recount_registered_routes(version, local)
    return dict(physical, registered=registered)


def changed_route_receipts(local):
    """Keep the differing steps intact, even when both peers change together."""
    for path, value in (
            ('boot', True),
            ('node.capability.wire', 1),
            ('rust.capability.sdk', 1),
            ('node.hello.features.hostMultiplexing', 1),
            ('rust.close.events', False)):
        altered = deepcopy(local)
        target = altered['host_multiplexing'][0]
        *parents, field = path.split('.')
        for key in parents:
            target = target[key]
        target[field] = value
        yield 'link.' + path, altered

    for step, side, field, value in (
            ('online', 'node', 'count', True),
            ('online', 'rust', 'extra', None),
            ('first', 'node', 'boot', True),
            ('sibling', 'node', 'hostMultiplexing', 1),
            ('retry', 'rust', 'count', False),
            ('restored', 'node', 'extra', True),
            ('disabled', 'rust', 'extra', True),
            ('disabled', 'node', 'error', ledger.digest('changed Node refusal')),
            ('disabled', 'rust', 'error', ledger.digest('changed Rust refusal')),
            ('removed', 'both', 'count', False)):
        altered = deepcopy(local)
        row = altered['host_routes'][_ROUTE_STEPS.index(step)]
        for peer in ('node', 'rust') if side == 'both' else (side,):
            row[peer][field] = value
        row['differences'] = delta(row['node'], row['rust'])
        yield f'{step}.{side}.{field}', altered


def changed_message_receipts(original):
    """Preserve the overall mismatch while changing the evidence on both peers."""
    yield 'first-eight', original[:8]
    yield 'duplicate-step', [*original[:-1], original[-2]]
    yield 'boot-type', [dict(original[0], boot=True), *original[1:]]
    yield 'stale-delta', [dict(r, differences=[]) if r['step'] == 'reopen' else r for r in original]
    for step, change, mutate in (
            ('reconnect', 'claim-type', lambda r: r['sdk'].update(agentMessageBatching=1)),
            ('resume', 'extra-event', lambda r: r['sequence'].append('sdk:send_agent_message_response')),
            ('retry', 'retry-key', lambda r: r['request'].update(messageId='rp13l-retry')),
            ('conflict', 'conflict-error', lambda r: r['output'].update(error='0' * 64)),
            ('default', 'explicit-default', lambda r: r['request'].update(activeTurnBehavior='queue')),
            ('reopen', 'replayed-command', lambda r: r['commands'].append(dict(command='prompt', message='hold'))),
            ('reopen', 'cursor-type', lambda r: r['meta']['startCursor'].update(seq=True)),
            ('reopen', 'timestamp', lambda r: r['entries'][0].update(timestamp='$other')),
            ('reopen', 'turn', lambda r: r['entries'][1].update(turnId='$turn3')),
            ('reopen', 'restored-status', lambda r: r.update(restoredStatus='running')),
            ('reopen', 'agent-fields', lambda r: r['agentFields'].append('unexpected'))):
        rows = deepcopy(original)
        row = next(r for r in rows if r['step'] == step)
        for side in ('node', 'rust'):
            mutate(row[side])
        row['differences'] = delta(row['node'], row['rust'])
        yield change, rows


class Recount(unittest.TestCase):
    def test_replay_drift_is_rejected_before_counting_other_receipts(self):
        sources = profiles.regressions.sources()
        # Validate the report header without passing off any actions as executed.
        header = dict(tui=dict(case_id='rp13l.extensions.tui.replay.r1', replay=True,
                               cli_exposed=False, clean=True), profiles=dict.fromkeys(review.VERSIONS),
                      extensions=dict(results=[]))
        changed_hash = {name: sources[name] for name in REPLAYS}
        changed_hash[WAIT] = '0' * 64
        for label, pending in [*substitutions(sources), ('cleared', {}), ('changed', changed_hash)]:
            report = dict(header, unbound_incidents=pending)
            with self.subTest(source=label, gate='collector'), self.assertRaisesRegex(ValueError, 'incident'):
                bindings.unresolved(report)
            with self.subTest(source=label, gate='recount'), self.assertRaisesRegex(ValueError, 'incident'):
                check_report(report, {})

    def test_unverified_ping_order_cannot_clear_blockers(self):
        unknown = '0' * 64
        for node, rust in ((unknown, unknown), (unknown, FORWARD), (REVERSE, unknown)):
            row = replay(node, rust)
            trace = sdk_events.index_events(review.LEGACY_VERSION, [row])
            expected = {'sdk-ping-unverified'}
            if node != rust:
                expected.add('sdk-fields')
            with self.subTest(orders=trace['ping_order']):
                with self.assertRaisesRegex(ValueError, 'incorrect SDK blocked flag'):
                    event_reasons([row], dict(trace, blocked=False))
                self.assertEqual(event_reasons([row], trace), expected)

    def test_event_recount_rejects_tampered_ping_order(self):
        row = replay(FORWARD, REVERSE)
        trace = sdk_events.index_events(review.LEGACY_VERSION, [row])
        altered = deepcopy(trace)
        altered['ping_order'][row['case_id']]['rust'] = [1, 2]
        # The raw event contract is enough to expose this drift. Registration
        # binding is covered by the versioned SDK repeat checks separately.
        self.assertEqual(event_reasons([row], trace), {'sdk-fields'})
        with self.assertRaises(ValueError):
            event_reasons([row], altered)

    def test_message_recount_requires_both_boots_and_original_receipts(self):
        from scripts.product_cases.extensions import messages

        for version in review.VERSIONS:
            # Match a draft on disk, where repeated fields never share mutable objects.
            rows = json.loads(json.dumps(messages.expected_rows(version)))
            self.assertEqual(len(recount_messages(version, rows)), 17 if version == '0.18.2' else 15)
            for change, altered in changed_message_receipts(rows):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    recount_messages(version, altered)

    def test_host_multiplexing_recount_covers_both_receipt_sets_and_tampering(self):
        # Use frozen-shaped receipts as a fast independent red/green check. The
        # live draft path below invokes the same recount from check_report.
        from scripts.product_cases.extensions import claims, host_routes

        for version in review.VERSIONS:
            local = dict(host_multiplexing=claims.expected_multiplexing(version),
                         host_routes=host_routes.expected_rows(version))
            action = recount_multiplexing_boundary(version, local)
            self.assertEqual(len(action['case_ids']), 3)
            self.assertEqual(len(action['registered']['case_ids']), 11)
            self.assertEqual(len(action['registered']['opened']), 4)
            self.assertEqual(len(action['registered']['different']), 7)
            for change, altered in changed_route_receipts(local):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    recount_multiplexing_boundary(version, altered)
            for change in ('physical-open-order', 'physical-close-event', 'route-missing',
                           'route-permissions', 'route-refusal'):
                altered = deepcopy(local)
                if change == 'physical-open-order':
                    altered['host_multiplexing'][0]['node']['open']['sequence'].reverse()
                elif change == 'physical-close-event':
                    altered['host_multiplexing'][1]['rust']['close']['events'] = 1
                elif change == 'route-missing':
                    altered.pop('host_routes')
                elif change == 'route-permissions':
                    altered['host_routes'][2]['rust']['permissions'].append('daemon.manage')
                else:
                    altered['host_routes'][9]['node']['code'] = 'host_unknown'
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    recount_multiplexing_boundary(version, altered)

    def test_parser_or_one_sided_success_does_not_cover_a_domain(self):
        plan = [dict(domain='agents', unimplemented=['retry'])]
        row = dict(domain='agents', driver='cli', kind='positive', node=dict(success=True),
                   rust=dict(success=True), differences=['stderr'])
        dual = dict(results=[row], no_dual_success=['agents'])
        expected = {'dual-mismatch', 'unimplemented', 'no-dual-success'}
        self.assertEqual(coverage_reasons(plan, dual), expected)
        row.update(driver='cli-send', rust=dict(success=False))
        self.assertEqual(coverage_reasons(plan, dual), expected)
        dual['no_dual_success'] = []
        with self.assertRaises(ValueError):
            coverage_reasons(plan, dual)
        row['rust']['success'] = True
        self.assertEqual(coverage_reasons(plan, dual), expected - {'no-dual-success'})

    def test_a_failed_control_cannot_drop_out_of_compatibility(self):
        rows = [dict(case_id='config', differences=[]), dict(case_id='switch', differences=['http'])]
        candidate = dict(compatibility_cases=['config'], control_cases=['switch'], incompatible=['switch'])
        self.assertTrue(check_compatibility([candidate], [rows]))
        for patch in (dict(incompatible=[]), dict(incompatible=['config']),
                      dict(control_cases=['other']), dict(compatibility_cases=['switch'])):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                check_compatibility([dict(candidate, **patch)], [rows])

    def test_blockers_require_each_version_without_duplicates(self):
        reasons = ['rust-regressions', '0.21.0:dual-mismatch', '0.18.2:dual-mismatch']
        expected = set(reasons)
        check_reasons(reasons, expected)
        for altered in (reasons[:-1], [*reasons, reasons[0]], [*reasons, 'unknown'], []):
            with self.assertRaises(ValueError):
                check_reasons(altered, expected)

    def test_pending_recount_preserves_original_case_links(self):
        history = [dict(decision='pending', case_ids=['dual'], node_only_cases=['ref'])]
        policy = dict(allow=[], cuts={'browser-tools': dict(decision='pending')},
                      candidates={'doctor': dict(decision='pending', regression='offline')})
        frozen = dict(history=ledger.digest(history), review=ledger.digest(policy))
        # The browser cut gets these links at execution. History already owns both at registration.
        history[0].update(outcome={}, additional=[])
        policy['cuts']['browser-tools'].update(case_ids=['dual'], node_only_cases=['ref'], outcome={})
        policy['candidates']['doctor'].update(independent=['offline'], incompatible=['root'])
        static = dict(history=history, review=policy)
        self.assertEqual(pending_reasons(static, frozen), {'pending-exclusion', 'pending-review'})
        for key in ('case_ids', 'node_only_cases'):
            altered = deepcopy(static)
            altered['history'][0][key].clear()
            with self.subTest(key=key), self.assertRaises(ValueError):
                pending_reasons(altered, frozen)


def delta(left, right):
    return sorted(key for key in left.keys() | right.keys()
                  if key not in left or key not in right or ledger.digest(left[key]) != ledger.digest(right[key]))


def check_reasons(reasons, expected):
    if len(reasons) != len(expected) or set(reasons) != expected:
        raise ValueError('missing, duplicate or unexpected blocker')


def _sdk_field_paths(left, right, prefix=()):
    for key in delta(left, right):
        path = (*prefix, key)
        if isinstance(left.get(key), dict) and isinstance(right.get(key), dict):
            yield from _sdk_field_paths(left[key], right[key], path)
        else:
            yield path


_SDK_EVENT_KEYS = frozenset({
    'index', 'execution', 'changed', 'fields', 'batches',
    'missing', 'extra', 'ping_order', 'blocked',
})


def event_reasons(rows, events, *, version=None):
    # The raw index has no links. Both collected passes must carry them.
    keys = _SDK_EVENT_KEYS if version is None else _SDK_EVENT_KEYS | {'registrations'}
    _require(isinstance(events, dict) and set(events) == keys,
             'unexpected SDK event evidence')
    ids = [row['case_id'] for row in rows]
    execution = dict(count=len(ids), order=ledger.digest(ids), evidence=ledger.digest(rows))
    _require(ids and len(set(ids)) == len(ids) and _same(execution, events.get('execution')),
             'detached SDK execution')
    reasons = set()
    expected_ping_order = {
        row['case_id']: {
            side: sdk_events.ping_order(row[side]) for side in ('node', 'rust')
        }
        for row in rows if '.ping.inflight-pair.' in row['case_id']
    }
    _require(_same(expected_ping_order, events.get('ping_order')),
             'detached SDK ping order')
    if any(None in orders.values() for orders in expected_ping_order.values()):
        reasons.add('sdk-ping-unverified')
    index = defaultdict(lambda: dict(planned=[], node={}, rust={}))
    extra = dict(node={}, rust={})
    missing = dict(node={}, rust={})
    changed = {}
    fields, batches = defaultdict(list), defaultdict(list)
    for row in rows:
        cid = row['case_id']
        declared = {name.split('ws:session.', 1)[1] for name in row['related']
                    if name.removeprefix('legacy:').startswith('ws:session.')}
        left, right = row['node'], row['rust']
        for name in declared:
            index[name]['planned'].append(cid)
        for side in ('node', 'rust'):
            sequence = row[side]['sequence']
            # Include replies absent from the plan, even on an already failing case.
            for position, name in enumerate(sequence, 1):
                index[name][side].setdefault(cid, []).append(position)
            seen = set(sequence)
            if seen - declared:
                extra[side][cid] = sorted(seen - declared)
            if declared - seen:
                missing[side][cid] = sorted(declared - seen)
        if left['sequence'] != right['sequence']:
            same_counts = Counter(left['sequence']) == Counter(right['sequence'])
            changed[cid] = 'order' if same_counts else 'events'
        for path in _sdk_field_paths(left, right):
            if path == ('connection', 'batch_sha256'):
                # A sibling's reply can change the shared digest even when this reply matches.
                batch = left['connection'].get('batch')
                _require(isinstance(batch, str) and batch and batch == right['connection'].get('batch'),
                         'inconsistent SDK batch identity')
                batches[batch].append(cid)
            elif path != ('sequence',):
                fields[cid].append('.'.join(path))
    _require(_same(index, events.get('index')), 'detached SDK event positions')
    if version is not None:
        ws = ledger.positions(audit.registrations()[version]['groups'], 'ws', 'node')
        expected = {}
        for name in index:
            position = 'session.' + name
            _require(position in ws, 'unregistered SDK session event')
            expected[name] = ledger.registration_id(version, 'ws', position)
        _require(_same(expected, events['registrations']), 'detached SDK event registrations')
    for key, observed in (('extra', extra), ('missing', missing), ('changed', changed),
                          ('fields', fields), ('batches', batches)):
        _require(_same(observed, events.get(key)), f'detached SDK event attribution: {key}')
    if fields:
        reasons.add('sdk-fields')
    if batches:
        reasons.add('sdk-batches')
    if any(extra.values()):
        reasons.add('sdk-undeclared')
    if any(missing.values()):
        reasons.add('sdk-missing')
    if changed:
        reasons.add('sdk-sequence')
    _require(events.get('blocked') is bool(reasons), 'incorrect SDK blocked flag')
    return reasons


def sdk_plan(version):
    """Recover report order from the versioned public API, independently of the collector."""
    _require(version in review.VERSIONS, 'unknown SDK version')
    legacy = version == review.LEGACY_VERSION
    tree = read(CATALOG / ('legacy/api-tree.json' if legacy else 'api-tree.json'))
    prefix = 'legacy:api:' if legacy else 'api:'
    rank = {prefix + item['id']: n for n, item in enumerate(tree)}
    cases = list(run.sdk.compile_sdk(run.sdk.sdk_specs(legacy), legacy=legacy))
    _require(len(rank) == len(tree) and all(c['behavior_id'] in rank for c in cases),
             'invalid SDK API owners')
    # Stable sorting preserves the declared order within each method.
    return sorted(cases, key=lambda c: rank[c['behavior_id']])


def sdk_reasons(version, profile):
    return sdk_pass_reasons(version, profile, sdk_plan(version))


def _repeat_summary(first, second):
    """Recount changes within each peer, independently of the collector's comparison."""
    changes = defaultdict(list)
    for before, after in zip(first, second, strict=True):
        for side in ('node', 'rust'):
            left, right = before[side], after[side]
            paths = list(_sdk_field_paths(left, right))
            if not paths:
                continue
            kind = 'fields'
            if ('sequence',) in paths:
                kind = 'order' if Counter(left['sequence']) == Counter(right['sequence']) else 'events'
                paths.remove(('sequence',))
            for key in [kind, *('.'.join(path) for path in paths)]:
                changes[side + '.' + key].append(before['case_id'])

    summary = dict(changes=changes, different={}, timestamps={})
    for attempt, rows in (('first', first), ('second', second)):
        summary[attempt] = ledger.execution(rows)
        summary['different'][attempt] = [r['case_id'] for r in rows if r['differences']]
        clocks = dict(node=Counter(), rust=Counter())
        summary['timestamps'][attempt] = clocks
        for row in rows:
            if row.get('journey') in ('workspace-title', 'workspace-watch'):
                for side in clocks:
                    workspace = row[side]['workspace']
                    clocks[side][f"{workspace['timestamp_format']}/{workspace['timestamp_ok']}"] += 1
    return summary


def sdk_pass_reasons(version, profile, cases):
    first = [row for row in profile['dual']['results'] if row['driver'] == 'sdk']
    repeat = profile.get('sdk_repeat')
    _require(isinstance(repeat, dict) and isinstance(repeat.get('results'), list) and 'sdk_events' in repeat
             and profile['dual'].get('upstream_version') == repeat.get('upstream_version') == version,
             'wrong SDK repeat profile')
    second = repeat['results']
    expected = [case['case_id'] for case in cases]
    for attempt, rows in (('first', first), ('repeat', second)):
        _require([row.get('case_id') for row in rows] == expected
                 and all(row.get('driver') == 'sdk' for row in rows),
                 f'wrong SDK execution plan: {attempt}')
        # A registered reply can still be undeclared for this particular operation.
        for case, row in zip(cases, rows, strict=True):
            _require(row.get('related') == case['related'], 'incorrect SDK case declarations')
        # An updated execution digest can still cover a different input or a forged verdict.
        run.dispatch.checked_batch(cases, rows)
        for case, row in zip(cases, rows, strict=True):
            differences = run.differences(row['node'], row['rust'], case)
            _require(row['differences'] == differences
                     and row['status'] == ('different' if differences else 'matched'),
                     f'incorrect SDK case verdict: {attempt}')
    reasons = event_reasons(first, profile['sdk_events'], version=version)
    if event_reasons(second, repeat['sdk_events'], version=version):
        reasons.add('sdk-repeat-events')
    check_ping(version, first, profile['sdk_events'])
    check_ping(version, second, repeat['sdk_events'])
    summary = _repeat_summary(first, second)
    _require(set(repeat) == {'upstream_version', 'results', 'sdk_events', 'summary'}
             and _same(summary, repeat.get('summary')), 'detached SDK repeat summary')
    if any(summary['different'].values()):
        reasons.add('sdk-repeat-difference')
    if summary['changes']:
        reasons.add('sdk-repeat-drift')
    return reasons


def coverage_reasons(plan, dual):
    domains = {item['domain'] for item in plan}
    witnesses = {r['domain'] for r in dual['results']
                 if r['driver'] in ('sdk','cli-list','cli-send','cli-config','cli-inspect','cli-plugin')
                 and r['kind'] == 'positive' and r['node']['success'] is True and r['rust']['success'] is True}
    missing = sorted(domains - witnesses)
    if missing != dual['no_dual_success']:
        raise ValueError('incomplete dual success check')
    reasons = set()
    if missing:
        reasons.add('no-dual-success')
    if any(item['unimplemented'] for item in plan):
        reasons.add('unimplemented')
    if any(row['differences'] for row in dual['results']):
        reasons.add('dual-mismatch')
    return reasons


def dual_reasons(plan, dual):
    check_pending(plan, dual)
    reasons = coverage_reasons(plan, dual)
    check_inspect_history([c for item in plan for c in item['cases'] if c.get('driver') == 'cli-inspect'], dual)
    cases = [c for item in plan for c in item['cases'] if c.get('driver') == 'cli-send']
    if check_history(cases, dual):
        reasons.add('prompt-file-difference')
    return reasons


def check_compatibility(candidates, groups):
    differences = {}
    for rows in groups:
        for row in rows:
            cid = row['case_id']
            if cid in differences:
                raise ValueError('duplicate compatibility evidence')
            differences[cid] = bool(row['differences'])
    failed = False
    for item in candidates:
        ids = [*item['compatibility_cases'], *item.get('control_cases', [])]
        if not ids or len(set(ids)) != len(ids) or not set(ids) <= differences.keys():
            raise ValueError('missing or duplicate compatibility case')
        mismatches = [cid for cid in ids if differences[cid]]
        if mismatches != item['incompatible']:
            raise ValueError('detached compatibility differences')
        failed |= bool(mismatches)
    return failed


def check_format_links(version, hosts, candidates):
    """Rebuild the versioned table comparisons without using the binding code."""
    check_hosts(version, hosts)
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
    ids = [f'rp13l.extensions.host.ls.{step}.{tag}.r1' for step in ('default', 'format-cli', 'format-table')]
    tables = [r for r in hosts if r['case_id'] in ids]
    default, alias, explicit = tables
    for row in tables:
        for side in ('node', 'rust'):
            receipt = row[side]
            _require(receipt['exit'] == 0 and receipt['trace'][-1]['type'] == 'hosts.list.response',
                     'host format action did not reach the directory')
    failed = [r['case_id'] for r in tables if delta(r['node'], r['rust'])]
    controls = [dict(alias=ids[1], control=other['case_id'],
                     **{side: delta(alias[side], other[side]) for side in ('node', 'rust')})
                for other in (default, explicit)]
    owner = candidates.get('format-cli', {})
    expected = dict(action_cases=ids, action_differences=failed, action_success=ids, action_controls=controls,
                    independent=['rp13b.extensions.cli.root.format-alias-cli.r1'])
    if tag == 'v0182':
        expected['regression_gap'] = 'legacy-action:format-cli'
    else:
        _require('regression_gap' not in owner, 'unexpected host format regression gap')
    _require(_same({k: owner.get(k) for k in expected}, expected), 'wrong host format controls')
    for field, required in (('compatibility_cases', ids), ('incompatible', failed)):
        links = [(name, cid) for name, item in candidates.items() for cid in item[field]
                 if cid.startswith('rp13l.extensions.host.')]
        _require(links == [('format-cli', cid) for cid in required], 'wrong host format owner')
    return tables


def recount_messages(version, rows):
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}.get(version)
    _require(tag and isinstance(rows, list) and len(rows) == 20, 'incomplete message observations')
    different = []
    for index, row in enumerate(rows):
        _require(isinstance(row, dict) and set(row) == {'case_id', 'step', 'boot', 'node', 'rust', 'differences'}
                 and isinstance(row['node'], dict) and isinstance(row['rust'], dict), 'malformed message receipt')
        _require(_same(row['boot'], 1 if index < 12 else 2)
                 and row['case_id'] == f"rp13l.extensions.sdk.messages.{row['step']}.{tag}.r1",
                 'misattributed message receipt')
        fields = delta(row['node'], row['rust'])
        _require(row['differences'] == fields, 'stale message differences')
        if fields:
            different.append(row['case_id'])
    for side in ('node', 'rust'):
        check_message_peer(version, side, rows)
    return different


def pending_reasons(static, frozen):
    """Recover both registration digests before summarizing pending decisions."""
    # test_draft.check_links separately rebuilds these execution annotations.
    # Keep unknown fields and the original case links on historical exclusions.
    def original(row, annotations):
        return {key: value for key, value in row.items() if key not in annotations}

    placements = {'placement_cases', 'placement_differences', 'placement_unproven'}
    history_fields = placements | {'outcome', 'additional', 'local_differences', 'local_success'}
    cut_fields = {'case_ids', 'node_only_cases', 'availability', 'outcome'}
    candidate_fields = placements | {
        'compatibility_cases', 'incompatible', 'independent', 'regression_gap', 'control_cases',
        'parser_cases', 'rust_only_assertion', 'action_cases', 'action_differences', 'action_success',
        'action_controls', 'action_registrations',
    }
    history = [original(row, history_fields) for row in static['history']]
    policy = dict(static['review'])
    for group, fields in (('cuts', cut_fields), ('candidates', candidate_fields)):
        policy[group] = {name: original(row, fields) for name, row in policy[group].items()}
    _require(ledger.digest(history) == frozen['history'], 'changed historical exclusions')
    _require(ledger.digest(policy) == frozen['review'], 'changed extension or cut decisions')

    reasons = set()
    if any(r['decision'] == 'pending' for r in history):
        reasons.add('pending-exclusion')
    if any(r['decision'] == 'pending' for group in ('cuts', 'candidates') for r in policy[group].values()):
        reasons.add('pending-review')
    return reasons


def profile_reasons(version, profile, plan):
    static, live, dual = profile['static'], profile['live'], profile['dual']
    reasons = pending_reasons(static, audit.registrations()[version])
    check_scope_outcomes(version, profile)
    candidates = static['review']['candidates']
    check_actions(version, profile['alias_actions'], candidates)
    tables = check_format_links(version, profile['host_actions'], candidates)
    check_directory(version, live, static['capabilities'])
    check_sends(version, profile['send_render'])
    reasons |= sdk_reasons(version, profile) | dual_reasons(plan, dual)
    if check_cli_history(version, dual, static['capabilities']['host_source_differences']):
        reasons.add('host-history-difference')
    positions = profile['placements']['results']
    reasons |= placement_reasons(version, profile)
    groups = (live['results'], live['mcp'], dual['results'], positions, profile['alias_actions'], tables)
    mcp = live['mcp'][1]['rust']['tcp']
    tools = {name for frame in mcp for name, _ in frame.get('tools', [])}
    successful = {frame['call'] for frame in mcp if frame.get('call') and frame['ok'] is True
                  and frame.get('hasSeed', True) is True and frame['id'] != 5}
    capabilities = static['capabilities']
    flags = {
        'registered-difference': any(r['node_sha256'] != r['rust_sha256'] for r in static['entries']),
        'incompatible': check_compatibility(candidates.values(), groups),
        'missing-regression': any(r.get('regression_gap') for r in candidates.values()),
        'unsupported-claim': any(capabilities['without_action'].values()),
        'message-delivery-difference': bool(recount_messages(version, profile.get('messages'))),
        'registered-host-difference': any(delta(r['node'], r['rust']) for r in live['host_routes']),
        'host-multiplexing-difference': bool(capabilities['actions']['hostMultiplexing']['different']),
        'capability-drift': any(len({ledger.digest(r[peer]['features'][layer]) for peer in ('node','rust')
                                     for layer in ('wire','sdk')}) > 1
                                for r in live['results'] if 'features' in r['node']),
        'unproven-tool': tools - successful,
        'no-local-success': any(r['success_witness'] is not True for r in live['results']),
    }
    for name, rows in [('host-action-difference', profile['host_actions']),
                       ('send-render-difference', profile['send_render']),
                       ('local-mismatch', live['results']), ('mcp-difference', live['mcp']),
                       ('rust-sdk-status', profile['rust_status'])]:
        if any(delta(r['node'], r['rust']) for r in rows):
            reasons.add(name)
    if any(not p['config_same'] or not p.get('shutdown_config_same', True)
           for r in profile['rust_status'] for p in (r['node'],r['rust'])):
        reasons.add('rust-sdk-status')
    return reasons | {name for name, failed in flags.items() if failed}


def check_public_status(host, send, host_stderr):
    """Rebuild both CLI errors without consulting the collector or its output formatter."""
    def refusal(action, message, trace):
        error = dict(error=dict(code='unsupported_capability', message=message))
        raw = (json.dumps(error, indent=2) + '\n').encode()
        return dict(source=f'rp13b.extensions.cli.{action}.action-json.r1',
                    case_id=f'rp13l.extensions.{action}.public-status.r1', exit_code=1,
                    stdout_sha256=EMPTY, stderr_sha256=sha256(raw).hexdigest(), trace=trace, unchanged=True)

    expected_host = refusal('host.add', 'CLI stopped before the host request. '
                            'Update the managing daemon to use connected hosts (connectedHosts).', [])
    expected_send = refusal('agent.send', 'CLI stopped before sending. '
                            'Update the destination daemon to queue user messages (nonAgentMessageQueue).',
                            ['fetch_agent_request', 'fetch_agent_response'])
    _require(_same(host, expected_host) and host_stderr == expected_host['stderr_sha256'],
             'missing host capability rejection')
    _require(_same(send, expected_send), 'missing queue capability rejection')


def check_public_doctor(public, results):
    """Rebuild the protocol refusal without the public peer or the collector."""
    cid = 'rp13b.extensions.cli.doctor.peer-protocol.r1'
    repeats = [r for r in results if r.get('case_id') == cid]
    _require(len(repeats) == 1, 'missing or repeated doctor case')
    args = ['doctor', '--json']
    trace = ['hello', 'status']
    checks = [
        dict(name='daemon', status='error',
             message='Daemon protocol version is incompatible (reported Some(2), expected 1).'),
        dict(name='relay', status='skipped',
             message='Relay state was skipped because the daemon protocol is incompatible.'),
    ]
    # The empty PATH must report pi, claude, codex and opencode as missing.
    # Only home and disk quantities are normalized in the reviewed JSON.
    templates = {
        'json-ok': '439c6740e61cefeb4da252a2c20df5dbb62244027401c7e55041e7311c4e9a2b',
        'json-low': 'd0c8f801c816eaa04a6da51b2758f8b8b723f9db92871656ed474eb36dc9703a',
    }
    for row in (public, repeats[0]):
        _require(isinstance(row, dict) and row.get('observation') in tuple(templates),
                 'missing doctor output template')
        label, raw = row['observation'], row.get('stdout_sha256')
        _require(isinstance(raw, str) and re.fullmatch('[0-9a-f]{64}', raw)
                 and raw != EMPTY and raw not in templates.values(), 'missing original doctor stdout')
        expected = dict(case_id=cid, domain='extensions', behavior_id='rust:cli:doctor',
                        journey='doctor-peer', step=1, scenario='protocol', args=args, kind='rejection',
                        case_sha256=ledger.digest(['protocol', args, trace, checks]), exit_code=1,
                        trace=trace, unchanged=True, deadline_ok=True, assertion_ok=True,
                        stdout_sha256=raw, stderr_sha256=EMPTY, observation=label,
                        normalized_sha256=templates[label])
        _require(_same(row, dict(expected, evidence_sha256=ledger.digest(expected))),
                 'changed doctor protocol receipt')
    _require(public['stdout_sha256'] != repeats[0]['stdout_sha256']
             and public['observation'] == repeats[0]['observation'], 'unverified doctor repeat')


def check_rust_regressions(version, candidates, rows):
    """Match the reviewed Rust-only checks to this run, independently of bindings.attach."""
    _require(version in review.VERSIONS and candidates.keys() == review.CONTRACT.keys(),
             'unexpected candidate set for Rust regressions')
    receipts = {row['case_id']: row.get('assertion_ok') for row in rows}
    _require(len(receipts) == len(rows), 'duplicate Rust regression receipt')
    for name, (_, _, cid) in review.CONTRACT.items():
        item = candidates[name]
        independent = item.get('independent', [])
        _require(item.get('regression') == cid and isinstance(independent, list),
                 'unreviewed regression assignment: ' + name)
        if not cid.startswith('rp13b.'):
            _require('rust_only_assertion' not in item
                     and all(isinstance(k, str) and not k.startswith('rp13b.') for k in independent),
                     'misassigned Rust regression: ' + name)
            continue
        passed = receipts.get(cid)
        _require(independent == [cid] and type(passed) is bool and item.get('rust_only_assertion') is passed,
                 'detached Rust regression: ' + name)
        if version == review.LEGACY_VERSION:
            _require(item.get('regression_gap') == 'legacy-action:' + name, 'missing legacy gap: ' + name)
        else:
            _require('regression_gap' not in item, 'unexpected legacy gap: ' + name)


def check_report(report, plans):
    sources = read(CATALOG / 'history.json')['sources_sha256']
    incidents = {name: sources[name] for name in REPLAYS}
    _require(report.get('unbound_incidents') == incidents, 'wrong pending incidents')
    ext = report['extensions']
    check_public_doctor(report.get('public_doctor_rejection'), ext['results'])
    check_public_status(report.get('public_host_rejection'), report.get('public_send_rejection'),
                        report['profiles'][review.VERSION]['host_actions'][0]['rust']['stderr'])
    check_list_renderings(report.get('public_host_list'), ext['results'],
                          report['profiles'][review.VERSION]['host_actions'])
    reasons = {'public-host-status', 'public-host-list-status', 'public-send-status'}
    if incidents:
        reasons.add('unbound-incidents')
    if ext['unimplemented'] or any(row['assertion_ok'] is not True for row in ext['results']):
        reasons.add('rust-regressions')
    for version in review.VERSIONS:
        profile = report['profiles'][version]
        check_rust_regressions(version, profile['static']['review']['candidates'], ext['results'])
        route = recount_multiplexing_boundary(version, profile['live'])
        if not _same(route, profile['static']['capabilities']['actions']['hostMultiplexing']):
            raise ValueError('detached host multiplexing capability evidence')
        flags = profile_reasons(version, report['profiles'][version], plans[version]['plan'])
        reasons.update(version + ':' + name for name in flags)
    check_reasons(report['blockers'], reasons)
