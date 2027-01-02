"""Check open work against real restart, prompt-file and Node-only browser journeys."""
from collections import defaultdict
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import ledger, profiles
from scripts.product_cases.extensions.node_batch import admitted_node, node_batch


def pending_rows(plan):
    """Use reviewed declarations, never the submitted links or obligations.report."""
    links = defaultdict(list)
    for item in plan:
        for case in item['cases']:
            for owner in (item['behavior_id'], *case.get('related', ())):
                links[owner].append(case['case_id'])
    rows = []
    for item in plan:
        if not item['unimplemented']:
            continue
        row = {k: v for k, v in item.items() if k not in ('cases', 'reference_cases')}
        row['linked_case_ids'] = links[item['behavior_id']]
        if refs := item.get('reference_cases'):
            row['reference_case_ids'] = {c['gap']: c['case_id'] for c in refs}
        rows.append(row)
    return rows


def check_pending(plan, dual):
    version = dual.get('upstream_version')
    legacy = version == profiles.LEGACY_VERSION
    snapshot = profiles.run.LEGACY_SHA256 if legacy else profiles.run.SNAPSHOT_SHA256
    if (version not in (profiles.VERSION, profiles.LEGACY_VERSION)
            or dual.get('snapshot_sha256') != snapshot
            or any(item['behavior_id'].startswith('legacy:') != legacy for item in plan)):
        raise ValueError('wrong pending profile')

    # Recheck the catalog binding even if the plan and report changed together.
    profiles.obligations.check_subset(plan, legacy, ledger.digest)
    expected = pending_rows(plan)
    # Owners with no runs still count. Node-only references have no dual run.
    counts = {
        'behavior_count': len(plan),
        'case_count': sum(len(item['cases']) for item in plan),
        'unimplemented_count': sum(len(row['pending_case_ids']) for row in expected),
    }
    for key, count in counts.items():
        if type(dual.get(key)) is not int or dual[key] != count:
            raise ValueError('wrong pending report count: ' + key)
    if ledger.digest(dual.get('unimplemented')) != ledger.digest(expected):
        raise ValueError('changed pending obligations')

    # A correct list of links still needs the corresponding runs in this report.
    missing = object()
    for source, key in (('cases', 'results'), ('reference_cases', 'reference_only')):
        cases = [case for item in plan for case in item.get(source, ())]
        rows = dual.get(key)
        if not isinstance(rows, list) or len(rows) != len(cases):
            raise ValueError('incomplete pending evidence: ' + key)
        for case, row in zip(cases, rows, strict=True):
            if (not isinstance(row, dict) or row.get('case_id') != case['case_id']
                    or row.get('behavior_id') != case['behavior_id']
                    or row.get('related') != case.get('related', [])
                    or row.get('case_sha256') != ledger.digest(case)
                    or row.get('reference_only', missing) is not case.get('reference_only', missing)
                    or row.get('gap', missing) != case.get('gap', missing)):
                raise ValueError('misassociated pending evidence: ' + key)


def execute_pending(items, binary, oracle):
    # Wait for the profile's Node slot before starting any peer deadlines.
    launcher, base = oracle
    with admitted_node(launcher) as node:
        selected = (node, base)
        rows = profiles.run.execute(items, binary, selected)
        return rows, profiles.run.run_references(items, selected)


class Pending(unittest.TestCase):
    def test_failed_launcher_stops_before_pending_probes(self):
        with self.assertRaisesRegex(RuntimeError, 'Node launcher did not report its executable'):
            execute_pending([], None, ('/bin/false', profiles.CATALOG))

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_recount_preserves_open_work_and_its_witnesses(self):
        from scripts.product_cases.extensions.test_recount import dual_reasons

        # Keep the same launcher slot for catalog export and both serial replays.
        self.enterContext(node_batch())
        plans, _ = profiles.profiles()
        self.assertEqual(set(plans), {profiles.VERSION, profiles.LEGACY_VERSION})
        run = profiles.run
        reports = {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                items = [i for i in profile['plan'] if i.get('reference_cases')
                         or i['behavior_id'].removeprefix('legacy:').startswith('history:')]
                # Pin the selected rows before execution can change the shared plan.
                current = pending_rows(profile['plan'])
                self.assertEqual(ledger.digest(current), ledger.PUBLIC_PENDING[version])
                owners = {item['behavior_id'] for item in items}
                expected = ledger.digest([row for row in current if row['behavior_id'] in owners])
                rows, refs = execute_pending(items, cli.path, profile['oracle'])
                dual = run.summarize(items, 'all', dict(sha256=cli.sha256), rows, references=refs,
                                     focused=True, legacy=version == profiles.LEGACY_VERSION)
                self.assertEqual(dual['upstream_version'], version)
                self.assertEqual(dual['snapshot_sha256'], profile['snapshot'])
                self.assertEqual(ledger.digest(dual['unimplemented']), expected)
                # Include the 42 reserved historical replays even when their owners have no runs.
                self.assertEqual((len(rows), len(refs), dual['unimplemented_count']), (23, 5, 48))
                self.assertIn('unimplemented', dual_reasons(items, dual))
                reports[version] = items, dual
                print(version, 'dual', len(rows), 'different', dual['unresolved_differences'],
                      'Node references', len(refs), 'pending', dual['unimplemented_count'], flush=True)
                for change, altered in mutations(dual):
                    with self.subTest(version=version, change=change), self.assertRaisesRegex(
                            ValueError, 'pending'):
                        dual_reasons(items, altered)
                for change, altered in inspect_mutations(items, dual):
                    with self.subTest(version=version, change=change), self.assertRaisesRegex(ValueError, 'inspect'):
                        dual_reasons(items, altered)

        # Both versions have identical counts. Swapping any one collection must still fail.
        for version, (items, dual) in reports.items():
            other, = [report for v, (_, report) in reports.items() if v != version]
            for keys in (('upstream_version',), ('snapshot_sha256',), ('upstream_version', 'snapshot_sha256')):
                altered = dict(dual, **{key: other[key] for key in keys})
                with self.subTest(version=version, swapped=keys), self.assertRaisesRegex(
                        ValueError, 'wrong pending profile'):
                    check_pending(items, altered)
            for key in ('unimplemented', 'results', 'reference_only'):
                altered = dict(dual, **{key: other[key]})
                error = ('changed pending obligations' if key == 'unimplemented'
                         else 'misassociated pending evidence: ' + key)
                with self.subTest(version=version, swapped=key), self.assertRaisesRegex(ValueError, error):
                    check_pending(items, altered)

            # An unexecuted reservation can change on both sides without changing any count or run.
            source = 'bug-20261221-08e96c.md'
            foreign, = [row for row in other['unimplemented'] if row.get('source') == source]
            changed = [dict(item, pending_case_ids=foreign['pending_case_ids'])
                       if item.get('source') == source else item for item in items]
            altered = dict(dual, unimplemented=pending_rows(changed))
            with self.subTest(version=version, swapped='plan and report'), self.assertRaisesRegex(
                    ValueError, 'unreviewed behavior, owner or pending obligation'):
                check_pending(changed, altered)


def inspect_mutations(items, dual):
    """Keep case links and total mismatches intact, even when a different field changes."""
    cases = {c['case_id']: c for item in items for c in item['cases'] if c.get('driver') == 'cli-inspect'}
    rows = {r['scenario']: r for r in dual['results'] if r['driver'] == 'cli-inspect'}
    other = rows['restart-archived']['rust']['stdout_sha256']
    for scenario, field, value in (
        ('retry', 'stdout_sha256', other),
        ('first', 'stdout_sha256', other),
        ('recover', 'stdout_sha256', other),
        ('internal', 'stdout_sha256', other),
        ('blank', 'stderr_sha256', rows['restart-absent']['rust']['stderr_sha256']),
        ('spaces', 'inspect_mismatches', ['extra-fields']),
        ('archived-prefix', 'cwd_substituted', False),
        ('first', 'record_boot', 'other'),
        ('retry', 'shutdown_unchanged', False),
        ('recover', 'shutdown_unchanged', False),
        ('title', 'registries_unchanged', False),
        ('background', 'records_unchanged', False),
        ('still-internal', 'fallback_unchanged', False),
    ):
        source = rows['restart-' + scenario]
        row = deepcopy(source)
        row['rust'][field] = value
        row['differences'] = profiles.run.differences(row['node'], row['rust'], cases[row['case_id']])
        if row == source or not row['differences'] or row['status'] != 'different':
            raise ValueError('ineffective inspect mutation')
        yield (scenario, field), dict(dual, results=[row if r is source else r for r in dual['results']])


def mutations(dual):
    gaps = dual['unimplemented']
    browser, = [r for r in gaps if 'reference_case_ids' in r]
    recovery, = [r for r in gaps if r['behavior_id'].endswith('history:bug-20261216-047d08')]
    send, = [r for r in gaps if r['behavior_id'].endswith('history:bug-20261221-686a41')]
    wait, = [r for r in gaps if r.get('source') == 'bug-20261221-08e96c.md']
    cleanup, = [r for r in gaps if r.get('source') == 'bug-20261222-472617.md']
    retry, = [cid for cid in send['linked_case_ids'] if '.prompt-file-retry.' in cid]

    def replace(target, **fields):
        return dict(dual, unimplemented=[dict(r, **fields) if r is target else r for r in gaps])

    executed = {row['behavior_id'] for row in dual['results']}
    yield 'count-only-executed-owners', dict(dual, behavior_count=len(executed))
    yield 'count-references-as-dual', dict(dual, case_count=len(dual['results']) + len(dual['reference_only']))
    yield 'count-rows', dict(dual, unimplemented_count=len(gaps))
    for key in ('behavior_count', 'case_count', 'unimplemented_count'):
        yield 'count-type-' + key, dict(dual, **{key: float(dual[key])})
    yield 'omitted', dict(dual, unimplemented=gaps[:-1])
    yield 'duplicate', dict(dual, unimplemented=[*gaps[:-1], gaps[0]])
    yield 'reordered', dict(dual, unimplemented=gaps[::-1])
    yield 'source', replace(send, source=recovery['source'])
    yield 'reservation', replace(send, pending_case_ids={})
    yield 'wrong-cleanup-anchor', replace(cleanup, anchor=wait['anchor'])
    yield 'unrelated-wait-retry', replace(wait, linked_case_ids=[retry])
    yield 'retry', replace(send, linked_case_ids=[cid for cid in send['linked_case_ids'] if cid != retry])
    yield 'related', replace(recovery, linked_case_ids=[])
    yield 'reference', replace(browser, reference_case_ids={})
    yield 'reference-as-dual', replace(browser, linked_case_ids=list(browser['reference_case_ids'].values()))
    yield 'missing-reference-run', dict(dual, reference_only=dual['reference_only'][:-1])
    yield 'missing-restart-run', dict(dual, results=[r for r in dual['results'] if r['driver'] != 'cli-inspect'])
    first, *rest = dual['results']
    for key in ('reference_only', 'gap'):
        yield 'null-' + key, dict(dual, results=[dict(first, **{key: None}), *rest])
    refs = dual['reference_only']
    yield 'wrong-reference-gap', dict(dual, reference_only=[dict(refs[0], gap=refs[1]['gap']), *refs[1:]])
    yield 'lost-recovery-link', dict(dual, results=[
        dict(r, related=[name for name in r['related'] if name != recovery['behavior_id']])
        if r['driver'] == 'cli-inspect' else r for r in dual['results']])
