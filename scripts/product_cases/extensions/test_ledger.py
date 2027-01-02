from copy import deepcopy
import unittest

from scripts.product_cases.extensions import (audit, claims, evidence, host_actions, host_history, host_routes,
                                              inventory, ledger, messages, placements, profiles, review,
                                              send_contract, send_history)
from scripts.product_cases.extensions.test_alias_actions import fixture as alias_rows
from scripts.product_cases.extensions.test_frozen import check_mutations
from scripts.product_cases.extensions.test_sdk_status import status_rows


def host_rows(version):
    rows = []
    for case in host_actions.cases(version):
        node, rust = (host_actions.expected(version, case, side) for side in ('node', 'rust'))
        rows.append(dict(case, node=node, rust=rust, differences=evidence.delta(node, rust)))
    return rows


def placement_record(version):
    ids = [cid for cid, _ in placements.plan(version)]
    return dict(count=len(ids), order=ledger.digest(ids), evidence=placements.REVIEWED[version])


class Drift(unittest.TestCase):
    def setUp(self):
        self.surface = {('cli','root'): False, ('sequence','subscribe'): ['open','ready'],
                        ('config-value','default'): False, ('capability','advertised'): False}
        self.groups = inventory.freeze(self.surface, self.surface)
        self.frozen = dict(schema=1, inputs={'files':'original'}, profiles={
            v:dict(static={'groups':self.groups}, live=dict(groups=self.groups, cases=ledger.digest('cases'),
                mcp=ledger.digest('mcp'), pending=ledger.PUBLIC_PENDING[v], links=ledger.digest('links'),
                sdk_repeat=ledger.digest([v, 'repeat']), sdk_events=ledger.digest([v, 'events']),
                alias_actions=ledger.execution(alias_rows(v)),
                send_render=ledger.execution(send_contract.expected_rows(v)),
                send_history=ledger.execution(send_history.expected_rows(v)),
                host_actions=ledger.execution(host_rows(v)),
                host_directory=ledger.execution(claims.expected_directory(v)),
                host_multiplexing=ledger.execution(claims.expected_multiplexing(v)),
                host_routes=ledger.execution(host_routes.expected_rows(v)),
                messages=ledger.execution(messages.expected_rows(v)),
                host_history=ledger.execution(host_history.expected_rows(v)),
                placements=placement_record(v), rust_status=ledger.execution(status_rows(v)),
                **{key: dict(count=n, order=order, evidence=ledger.digest([v, key]))
                   for key, (n, order) in ledger.PUBLIC_ORDERS[v].items()}))
            for v in review.VERSIONS})
        observed = audit.observations()[review.VERSION]
        self.frozen['profiles'][review.VERSION]['live'].update(extensions=observed['extensions'], tui=observed['tui'])
        ledger.guard(self.frozen, deepcopy(self.frozen))

    def test_matching_ledgers_cannot_hide_alias_placement_drift(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            record = placement_record(version)
            ids = [cid for cid, _ in placements.plan(version)]
            changes = {
                'count': dict(record, count=len(ids) - 1),
                'missing-plugin-control': dict(record, count=len(ids) - 1, order=ledger.digest(ids[:-1])),
                'swapped-pair': dict(record, order=ledger.digest([ids[1], ids[0], *ids[2:]])),
                'unexpected-alias': dict(record, order=ledger.digest([*ids[:-1], 'unexpected'])),
                'other-version': placement_record(other),
                'changed-output': dict(record, evidence=ledger.digest('changed output')),
            }
            for label, changed in changes.items():
                data = deepcopy(self.frozen)
                data['profiles'][version]['live']['placements'] = changed
                with self.subTest(version=version, change=label), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_matching_ledgers_must_keep_dual_and_reference_plans_separate(self):
        plans, _ = profiles.profiles()
        # Exercise the order of the verified declarations without claiming any outcomes.
        rows = {}
        for version, profile in plans.items():
            for key, source in (('dual', 'cases'), ('reference', 'reference_cases')):
                rows[version, key] = [dict(case_id=c['case_id']) for item in profile['plan']
                                      for c in item.get(source, ())]
                self.frozen['profiles'][version]['live'][key] = ledger.execution(rows[version, key])
        ledger.guard(self.frozen, deepcopy(self.frozen))
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            live = self.frozen['profiles'][version]['live']
            for key, opposite in (('dual', 'reference'), ('reference', 'dual')):
                record = live[key]
                cases = rows[version, key]
                changes = {
                    'count': dict(record, count=record['count'] + 1),
                    'missing': ledger.execution(cases[:-1]),
                    'swapped': ledger.execution([cases[1], cases[0], *cases[2:]]),
                    'added': ledger.execution([*cases, dict(case_id='unexpected')]),
                    'replaced': ledger.execution([*cases[:-1], dict(case_id='unexpected')]),
                    'extra-field': dict(record, skipped=[]),
                    'wrong-version': self.frozen['profiles'][other]['live'][key],
                    'wrong-source': live[opposite],
                }
                for label, changed in changes.items():
                    data = deepcopy(self.frozen)
                    data['profiles'][version]['live'][key] = changed
                    with self.subTest(version=version, key=key, change=label), self.assertRaisesRegex(
                            ValueError, f'{version} {key} execution plan drift'):
                        ledger.guard(data, deepcopy(data))

    def test_matching_ledgers_must_preserve_pending_obligations(self):
        plans, _ = profiles.profiles()
        pending = {}
        for version, profile in plans.items():
            plan = profile['plan']
            # Only declarations contribute links. No execution outcomes are required here.
            links = [dict(case_id=c['case_id'], behavior_id=c['behavior_id'], related=c.get('related', []))
                     for item in plan for c in item['cases']]
            pending[version] = profiles.obligations.report(plan, links)
            self.frozen['profiles'][version]['live']['pending'] = ledger.digest(pending[version])
        ledger.guard(self.frozen, deepcopy(self.frozen))
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            rows = pending[version]
            history, = [r for r in rows if r.get('source') == 'bug-20261221-686a41.md']
            browser, = [r for r in rows if 'reference_case_ids' in r]
            linked = history['linked_case_ids']
            retry, = [cid for cid in linked if '.prompt-file-retry.' in cid]
            without_retry = dict(history, linked_case_ids=[cid for cid in linked if cid != retry])
            with_references = dict(browser, linked_case_ids=list(browser['reference_case_ids'].values()))
            changes = {
                'empty': [],
                'missing-history': [r for r in rows if r is not history],
                'wrong-version': pending[other],
                'swapped': [rows[1], rows[0], *rows[2:]],
                'lost-reservation': [dict(r, pending_case_ids={}) if r is history else r for r in rows],
                'lost-retry': [without_retry if r is history else r for r in rows],
                'reference-as-dual': [with_references if r is browser else r for r in rows],
            }
            for label, changed in changes.items():
                data = deepcopy(self.frozen)
                data['profiles'][version]['live']['pending'] = ledger.digest(changed)
                with self.subTest(version=version, change=label), self.assertRaisesRegex(
                        ValueError, f'{version} pending obligation drift'):
                    ledger.guard(data, deepcopy(data))

    def test_current_ledgers_reject_copied_historical_pending(self):
        historical = audit.baseline()
        for version in review.VERSIONS:
            current = deepcopy(self.frozen)
            current['profiles'][version]['live']['pending'] = historical['profiles'][version]['live']['pending']
            # A matching draft and a publication against the pinned archive must
            # both identify the one profile carrying the old checklist.
            for publish, reference in ((False, deepcopy(current)), (True, historical)):
                with self.subTest(version=version, publish=publish):
                    with self.assertRaises(ValueError) as error:
                        ledger.guard(reference, current, require_current=publish)
                    self.assertEqual(str(error.exception), f'{version} pending obligation drift')

    def test_extension_plan_rejects_matching_count_or_order_drift(self):
        observed = audit.observations()
        original = observed[review.VERSION]['extensions']
        for change in (dict(count=original['count'] - 1), dict(count=original['count'] + 1),
                       dict(order=ledger.digest(['unexpected'])),
                       ledger.execution([dict(case_id='rp13b.extensions.cli.doctor.offline.r1')])):
            record = dict(original, **change)
            observed[review.VERSION]['extensions'] = record
            self.frozen['profiles'][review.VERSION]['live']['extensions'] = record
            with self.subTest(change=change, gate='observations'), self.assertRaises(ValueError):
                ledger.check_observations(observed)
            with self.subTest(change=change, gate='freeze'), self.assertRaises(ValueError):
                ledger.guard(self.frozen, deepcopy(self.frozen))

    def test_same_counts_never_excuse_new_behavior_or_swapped_events(self):
        # Exercise the real pinned tables in an independently valid test envelope.
        # A stale execution record must not count as detection of a table mutation.
        frozen = deepcopy(self.frozen)
        registrations, observations = audit.registrations(), audit.observations()
        for v, parts in frozen['profiles'].items():
            parts['static'] = registrations[v]
            parts['live'].update(observations[v])
        check_mutations(self, frozen)

    def test_status_freeze_rejects_incomplete_reordered_or_cross_version_runs(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            rows = status_rows(version)
            for invalid in (rows[:2], rows[::-1], status_rows(other)):
                data = deepcopy(self.frozen)
                data['profiles'][version]['live']['rust_status'] = ledger.execution(invalid)
                with self.subTest(version=version, rows=invalid), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_matching_ledgers_require_complete_status_receipts(self):
        for version in review.VERSIONS:
            original = self.frozen['profiles'][version]['live']['rust_status']
            for change in ('ids-only', 'running-type', 'stdout', 'same-version', 'extra-field',
                           'config', 'shutdown', 'missing-shutdown', 'differences'):
                rows = status_rows(version)
                first, retry, reopen = rows
                if change == 'running-type':
                    first['rust']['running'] = 1
                elif change == 'stdout':
                    retry['node']['stdout_sha256'] = '0' * 64
                elif change == 'same-version':
                    reopen['rust'] = deepcopy(reopen['node'])
                elif change == 'extra-field':
                    first['node']['unexpected'] = first['rust']['unexpected'] = False
                elif change == 'config':
                    retry['node']['config_same'] = retry['rust']['config_same'] = False
                elif change == 'shutdown':
                    reopen['rust']['shutdown_config_same'] = False
                elif change == 'missing-shutdown':
                    del retry['node']['shutdown_config_same']
                for row in rows:
                    row['differences'] = evidence.delta(row['node'], row['rust'])
                if change == 'differences':
                    retry['differences'] = []
                if change == 'ids-only':
                    rows = [dict(case_id=r['case_id']) for r in rows]
                record = ledger.execution(rows)
                self.assertEqual((record['count'], record['order']), (original['count'], original['order']))
                self.assertNotEqual(record['evidence'], original['evidence'])
                data = deepcopy(self.frozen)
                data['profiles'][version]['live']['rust_status'] = record
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_directory_ledger_requires_each_version_and_exact_receipts(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for mutation in ('missing', 'version', 'evidence'):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if mutation == 'missing':
                    live.pop('host_directory', None)
                elif mutation == 'version':
                    live['host_directory'] = data['profiles'][other]['live'].get('host_directory')
                else:
                    record = live.setdefault('host_directory', {})
                    record['evidence'] = ledger.digest('extra event')
                with self.subTest(version=version, mutation=mutation), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_multiplexing_requires_exact_receipts_even_in_matching_ledgers(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for mutation in ('missing', 'version', 'empty-directory', 'close-event'):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if mutation == 'missing':
                    del live['host_multiplexing']
                elif mutation == 'version':
                    live['host_multiplexing'] = data['profiles'][other]['live']['host_multiplexing']
                elif mutation == 'empty-directory':
                    live['host_multiplexing'] = live['host_directory']
                else:
                    live['host_multiplexing']['evidence'] = ledger.digest('missing close event')
                with self.subTest(version=version, mutation=mutation), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_registered_routes_cannot_be_omitted_or_replaced_by_a_physical_link(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for mutation in ('missing', 'link', 'version', 'receipt'):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if mutation == 'missing':
                    live.pop('host_routes', None)
                elif mutation == 'link':
                    live['host_routes'] = live['host_multiplexing']
                elif mutation == 'version':
                    live['host_routes'] = data['profiles'][other]['live'].get('host_routes')
                else:
                    live.setdefault('host_routes', {})['evidence'] = ledger.digest('no destination reply')
                with self.subTest(version=version, mutation=mutation), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_message_delivery_records_required_even_for_matching_declarations(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for mutation in ('missing', 'other-version', 'receipts-only', 'content', 'order', 'first-eight',
                             'agentCapabilities', 'agentModes', 'agentDefaults', 'three-flags-only'):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if mutation == 'missing':
                    live.pop('messages', None)
                elif mutation == 'other-version':
                    live['messages'] = data['profiles'][other]['live'].get('messages')
                elif mutation == 'receipts-only':
                    live['messages'] = live['send_render']
                elif mutation == 'first-eight':
                    live['messages'] = ledger.execution(messages.expected_rows(version)[:8])
                elif mutation == 'three-flags-only':
                    rows = messages.expected_rows(version)
                    for row in rows:
                        if row['step'] in ('connect', 'reconnect'):
                            for side in ('node', 'rust'):
                                for flags in row[side].values():
                                    flags.pop('nonAgentMessageQueue', None)
                                    flags.pop('agentMessageQueue', None)
                            row['differences'] = evidence.delta(row['node'], row['rust'])
                    live['messages'] = ledger.execution(rows)
                elif mutation in ('agentCapabilities', 'agentModes', 'agentDefaults'):
                    rows = messages.expected_rows(version)
                    for row in rows:
                        if row['step'] in ('history', 'reopen'):
                            for side in ('node', 'rust'):
                                row[side].pop(mutation, None)
                            row['differences'] = evidence.delta(row['node'], row['rust'])
                    live['messages'] = ledger.execution(rows)
                else:
                    field = 'evidence' if mutation == 'content' else 'order'
                    live.setdefault('messages', {})[field] = ledger.digest('wrong batch')
                with self.subTest(version=version, mutation=mutation), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_host_history_cannot_be_omitted_relabelled_or_replaced_by_empty_sdk_receipts(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for mutation in ('missing', 'other-version', 'empty-sdk', 'evidence'):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if mutation == 'missing':
                    live.pop('host_history', None)
                elif mutation == 'other-version':
                    live['host_history'] = data['profiles'][other]['live'].get('host_history')
                elif mutation == 'empty-sdk':
                    live['host_history'] = live['host_directory']
                else:
                    live.setdefault('host_history', {})['evidence'] = ledger.digest('changed retry')
                with self.subTest(version=version, mutation=mutation), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_prompt_file_cannot_be_omitted_or_replaced_with_rendering(self):
        for version in review.VERSIONS:
            for substitute in (False, True):
                data = deepcopy(self.frozen)
                live = data['profiles'][version]['live']
                if substitute:
                    live['send_history'] = live['send_render']
                else:
                    live.pop('send_history', None)
                with self.subTest(version=version, substitute=substitute), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))

    def test_send_render_cannot_hide_another_wrong_output(self):
        for version in review.VERSIONS:
            data = deepcopy(self.frozen)
            live = data['profiles'][version]['live']
            ids = ['rp13b.extensions.cli.agent.send.action-' + label + '.r1' for label in (
                'default', 'table', 'alias', 'json', 'yaml', 'override', 'quiet', 'short-quiet',
                'no-headers', 'no-color', 'refused', 'recovered')]
            live['send_render'] = ledger.execution([dict(case_id=cid, differences=['stdout'],
                node=dict(stdout=ledger.digest('wrong target'), output_matches_public=False)) for cid in ids])
            with self.subTest(version=version), self.assertRaises(ValueError):
                ledger.guard(data, deepcopy(data))

    def test_missing_action_plan_cannot_match_an_incomplete_freeze(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            for key, fixture in (('alias_actions', alias_rows), ('host_actions', host_rows)):
                rows = fixture(version)
                for invalid in (None, rows[:-1], rows[::-1], fixture(other)):
                    data = deepcopy(self.frozen)
                    live = data['profiles'][version]['live']
                    if invalid is None:
                        del live[key]
                    else:
                        live[key] = ledger.execution(invalid)
                    with self.subTest(version=version, key=key), self.assertRaises(ValueError):
                        ledger.guard(data, deepcopy(data))

    def test_matching_ledgers_require_complete_action_receipts(self):
        for version in review.VERSIONS:
            for key, rows in (('alias_actions', alias_rows(version)), ('host_actions', host_rows(version))):
                original = self.frozen['profiles'][version]['live'][key]
                for change in ('ids-only', 'event', 'response-field', 'exit-type', 'side-effect', 'differences'):
                    altered = deepcopy(rows)
                    row = next(r for r in altered if r['step'] == 'first')
                    if change == 'event':
                        row['rust']['trace'].append(dict(type='unexpected', sha256='0'*64))
                    elif change == 'response-field':
                        row['node']['unexpected'] = False
                    elif change == 'exit-type':
                        row['rust']['exit'] = False
                    elif change == 'side-effect':
                        row['node']['config_change'] = 'replaced'
                    row['differences'] = [] if change == 'differences' else evidence.delta(row['node'], row['rust'])
                    if change == 'ids-only':
                        altered = [dict(case_id=r['case_id']) for r in rows]
                    record = ledger.execution(altered)
                    self.assertEqual((record['count'], record['order']), (original['count'], original['order']))
                    self.assertNotEqual(record['evidence'], original['evidence'])
                    data = deepcopy(self.frozen)
                    data['profiles'][version]['live'][key] = record
                    with self.subTest(version=version, key=key, change=change), self.assertRaises(ValueError):
                        ledger.guard(data, deepcopy(data))

    def test_changed_event_default_or_command_on_both_peers(self):
        for key, value in [(('cli','extra'),True), (('sequence','subscribe'),['open','extra','ready']),
                           (('config-value','default'),0), (('capability','advertised'),True)]:
            data = deepcopy(self.frozen)
            updated = {**self.surface, key:value}
            data['profiles']['0.18.2']['live']['groups'] = inventory.freeze(updated, updated)
            with self.subTest(key=key), self.assertRaises(ValueError):
                ledger.guard(self.frozen, data)

    def test_missing_version_stage_and_old_source(self):
        for path in [('profiles','0.18.2'), ('profiles','0.21.0','live'), ('inputs','files')]:
            data = deepcopy(self.frozen)
            part = data
            for k in path[:-1]:
                part = part[k]
            del part[path[-1]]
            with self.subTest(path=path), self.assertRaises(ValueError):
                ledger.guard(self.frozen, data)

    def test_case_replacement_even_when_counts_and_status_match(self):
        one = dict(case_id='same', differences=['fields'], status='different',
                   node=dict(sequence=['a']), rust=dict(sequence=['b']))
        two = dict(one, case_id='other')
        expected = ledger.execution([one, two])
        for changed in ([two, one], [one], [one, dict(two, rust=dict(sequence=['b', 'extra']))]):
            with self.assertRaises(ValueError):
                ledger.verify(expected, ledger.execution(changed))
        for invalid in ([], [one, one], [dict(one, case_id=True)]):
            with self.assertRaises(ValueError):
                ledger.execution(invalid)

    def test_unknown_schema_or_missing_provenance(self):
        for change in ({'schema':True}, {'schema':2}, {'inputs':{}}):
            incomplete = dict(self.frozen, **change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                ledger.guard(incomplete, deepcopy(incomplete))

    def test_payload_branch_loss_names_the_missing_member(self):
        key = ('payload', 'read_project_config_response')
        node = {key: [['config','ok'], ['error','ok']]}
        rust = {key: [['config','ok']]}
        row, = ledger.details({'plan': []}, '0.21.0', node, rust, inventory.freeze(node,rust))
        self.assertEqual(row['node_variants'], node[key])
        self.assertEqual(row['rust_variants'], rust[key])
        self.assertEqual(row['direction'], 'changed')

    def test_registration_freeze_is_independent_of_behavior_approval(self):
        frozen = audit.registrations()
        self.assertEqual(set(frozen),set(review.VERSIONS))
        for version, baseline in frozen.items():
            for surface, direction, name in [('cli','rust_only','unexpected'), ('emit','shared','new.event'),
                                              ('default','sha256','0'*64)]:
                changed = deepcopy(baseline)
                if direction == 'sha256':
                    changed['groups'][surface][direction] = name
                else:
                    changed['groups'][surface][direction].append(name)
                with self.subTest(version=version,surface=surface), self.assertRaises(ValueError):
                    ledger.verify(baseline, changed)
        with self.assertRaises(ValueError):
            ledger.guard(frozen, frozen)

    def test_groups_without_execution_are_not_a_behavior_freeze(self):
        for key in ('rust_status','dual','reference','placements','mcp','cases','tui','extensions','pending','links','sdk_events','sdk_repeat'):
            data = deepcopy(self.frozen)
            del data['profiles'][review.VERSION]['live'][key]
            with self.subTest(missing=key), self.assertRaises(ValueError):
                ledger.guard(data, deepcopy(data))

    def test_reject_unbound_event_index_for_either_version(self):
        for version in review.VERSIONS:
            for value in (True, 'present', 'a'*63):
                data = deepcopy(self.frozen)
                data['profiles'][version]['live']['sdk_events'] = value
                with self.subTest(version=version, value=value), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))
            data = deepcopy(self.frozen)
            data['profiles'][version]['live']['sdk_events'] = 'a'*64
            with self.assertRaises(ValueError):
                ledger.guard(self.frozen, data)

    def test_self_consistent_placeholders_do_not_prove_execution(self):
        for item in ('rust_status', 'dual', 'reference', 'placements', 'extensions'):
            for field, value in (('order', True), ('evidence', 'a'*63)):
                data = deepcopy(self.frozen)
                live = data['profiles'][review.VERSION]['live']
                live[item] = dict(live[item], **{field: value})
                with self.subTest(item=item, field=field), self.assertRaises(ValueError):
                    ledger.guard(data, deepcopy(data))
        for field in ('cases', 'mcp', 'pending', 'links', 'tui', 'sdk_repeat'):
            data = deepcopy(self.frozen)
            data['profiles'][review.VERSION]['live'][field] = 'present'
            with self.subTest(field=field), self.assertRaises(ValueError):
                ledger.guard(data, deepcopy(data))
        for version in review.VERSIONS:
            data = deepcopy(self.frozen)
            del data['profiles'][version]['live']['sdk_repeat']
            with self.subTest(version=version), self.assertRaises(ValueError):
                ledger.guard(data, deepcopy(data))

    def test_repeat_digest_cannot_be_replaced_by_first_run(self):
        for version in review.VERSIONS:
            data = deepcopy(self.frozen)
            live = data['profiles'][version]['live']
            live['sdk_repeat'] = live['sdk_events']
            with self.subTest(version=version), self.assertRaises(ValueError):
                ledger.guard(self.frozen, data)
            with self.subTest(version=version, matching=True), self.assertRaises(ValueError):
                ledger.guard(data, deepcopy(data))

    def test_tui_digest_cannot_be_replaced_by_another_valid_hash(self):
        receipt = dict(case_id='rp13l.extensions.tui.replay.r1', replay=True, cli_exposed=False, clean=True)
        self.assertEqual(ledger.digest(receipt), self.frozen['profiles'][review.VERSION]['live']['tui'])
        for change in (dict(case_id='unknown'), dict(replay=1), dict(cli_exposed=True), dict(clean=False)):
            data = deepcopy(self.frozen)
            data['profiles'][review.VERSION]['live']['tui'] = ledger.digest(dict(receipt, **change))
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, '^missing or changed TUI evidence$'):
                ledger.guard(data, deepcopy(data))

    def test_independent_observations_never_certify_full_plan(self):
        frozen = audit.observations()
        for version in review.VERSIONS:
            for surface, direction in [('member','shared'), ('sequence','changed'),
                                       ('capability','shared'), ('mcp-live','changed')]:
                changed = deepcopy(frozen)
                names = changed[version]['groups'][surface][direction]
                names[-1] = 'new-entry'
                with self.subTest(version=version,surface=surface), self.assertRaises(ValueError):
                    ledger.verify(frozen, changed)
        with self.assertRaises(ValueError):
            ledger.guard(frozen, deepcopy(frozen))
