"""Verify that the independent catalog and the runner use the same IDs and order."""
from export_plan import export_plan
import run


def check_export(plan, rejects, *, legacy=False):
    def project(items, suite='all'):
        return export_plan(items, suite, legacy=legacy)

    full = project(plan)
    if (full['plan_sha256'] != run.digest(plan) or full['behavior_count'] != len(plan)
            or full['case_count'] != sum(len(i['cases']) for i in plan)
            or full['unimplemented_count'] != sum(len(i['unimplemented']) for i in plan)
            or full['reference_count'] != 5):
        raise AssertionError('incorrect export counts or plan digest')
    for item, row in zip(plan, full['behaviors'], strict=True):
        if (row['behavior_id'] != item['behavior_id'] or row['domain'] != item['domain']
                or row['pending_case_ids'] != item.get('pending_case_ids', {})
                or any(row.get(k) != item.get(k) for k in ('source', 'anchor'))):
            raise AssertionError('changed export owner or obligation')
        for key, group in [('cases', 'cases'), ('reference_only', 'reference_cases')]:
            for binding, case in zip(row[key], item.get(group, []), strict=True):
                if (binding['case_id'] != case['case_id'] or binding['case_sha256'] != run.digest(case)
                        or binding['related'] != case.get('related', []) or binding.get('gap') != case.get('gap')
                        or set(binding) - {'case_id', 'case_sha256', 'scenario', 'related', 'step', 'boot',
                                           'journey', 'driver', 'kind', 'gap'}):
                    raise AssertionError('changed export link or unreviewed field')
    for domain in run.DOMAINS:
        part = project(plan, domain)
        if part['behaviors'] != [b for b in full['behaviors'] if b['domain'] == domain]:
            raise AssertionError('suite export differs from full catalog')
    outside = next(i for i in plan if i['domain'] != 'transport')
    rejects('incomplete export outside suite', project, [i for i in plan if i is not outside], 'transport')
    rejects('duplicate export', project, [*plan, outside], 'transport')
    rejects('mixed profile export', lambda: export_plan(plan, 'all', legacy=not legacy))
    rejects('extension under Node ownership', project, plan, 'extensions')


def check_export_evidence(index, report):
    for key in ('upstream_version', 'snapshot_sha256', 'suite', 'behavior_count', 'case_count', 'unimplemented_count'):
        if index[key] != report[key]:
            raise AssertionError('export and evidence disagree on ' + key)
    for group, results in [('cases', 'results'), ('reference_only', 'reference_only')]:
        bindings = (dict(c, behavior_id=i['behavior_id'], domain=i['domain'])
                    for i in index['behaviors'] for c in i[group])
        for link, row in zip(bindings, report[results], strict=True):
            if run.digest(link) != run.digest({k: row[k] for k in link}):
                raise AssertionError('export does not match real evidence')
    gaps = [(i['behavior_id'], i['pending_case_ids']) for i in index['behaviors'] if i['pending_case_ids']]
    if gaps != [(i['behavior_id'], i['pending_case_ids']) for i in report['unimplemented']]:
        raise AssertionError('export and report disagree on pending cases')
