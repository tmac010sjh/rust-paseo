"""Check open work against real restart, prompt-file and Node-only browser journeys."""
from collections import defaultdict
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import ledger, profiles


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
    expected = pending_rows(plan)
    count = sum(len(row['pending_case_ids']) for row in expected)
    if type(dual.get('unimplemented_count')) is not int or dual['unimplemented_count'] != count:
        raise ValueError('wrong pending case count')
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


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class Pending(unittest.TestCase):
    def test_recount_preserves_open_work_and_its_witnesses(self):
        from scripts.product_cases.extensions.test_recount import dual_reasons

        plans, _ = profiles.profiles()
        run = profiles.run
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                items = [i for i in profile['plan'] if i.get('reference_cases')
                         or i['behavior_id'].removeprefix('legacy:').startswith('history:')]
                rows = run.execute(items, cli.path, profile['oracle'])
                refs = run.run_references(items, profile['oracle'])
                dual = run.summarize(items, 'all', dict(sha256=cli.sha256), rows, references=refs,
                                     focused=True, legacy=version == profiles.LEGACY_VERSION)
                # Include the 42 reserved historical replays even when their owners have no runs.
                self.assertEqual((len(rows), len(refs), dual['unimplemented_count']), (23, 5, 48))
                self.assertIn('unimplemented', dual_reasons(items, dual))
                print(version, 'dual', len(rows), 'different', dual['unresolved_differences'],
                      'Node references', len(refs), 'pending', dual['unimplemented_count'], flush=True)
                for change, altered in mutations(dual):
                    with self.subTest(version=version, change=change), self.assertRaisesRegex(
                            ValueError, 'pending'):
                        dual_reasons(items, altered)
                for change, altered in inspect_mutations(items, dual):
                    with self.subTest(version=version, change=change), self.assertRaisesRegex(ValueError, 'inspect'):
                        dual_reasons(items, altered)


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

    yield 'count-rows', dict(dual, unimplemented_count=len(gaps))
    yield 'count-type', dict(dual, unimplemented_count=float(dual['unimplemented_count']))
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
