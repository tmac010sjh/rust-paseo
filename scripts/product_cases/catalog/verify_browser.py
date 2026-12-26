"""Check live owned registrations and separate, unscored broker observations."""
from copy import deepcopy

import browser_host
from catalog import digest
from process import differences
import run


def check_browser(plan, rows, oracle, rejects, *, legacy=False):
    prefix = 'legacy:' if legacy else ''
    owner = prefix + 'api:client:DaemonClientCore.registerBrowserHost'
    reverse = prefix + 'ws:session.out:browser.automation.execute.request'
    items = [i for i in plan if i['behavior_id'] in (owner, reverse)]
    by_id = {i['behavior_id']: i for i in items}
    reference = by_id[reverse]['reference_cases']
    cases = by_id[owner]['cases']
    dual = [r for r in rows if r.get('journey') == 'browser-host']
    if ([c['scenario'] for c in cases] != ['browser-host-minimal', 'browser-host-max-label', 'browser-host-retry']
            or len(cases[1]['host']['registration']['label']) != 160 or cases[2]['host'] != cases[1]['host']
            or [c['host']['mode'] for c in reference] != ['empty', 'denied', 'concurrent', 'disconnect', 'recovered']
            or len(dual) != 3 or any(not r['node']['success'] for r in dual)):
        raise AssertionError('wrong host registration or reference plan')
    refs = run.run_references(items, oracle)

    def report(data):
        return run.summarize(items, 'services', {}, dual, legacy=legacy, references=data, focused=True)

    summary = report(refs)
    gaps = {i['behavior_id']: i for i in summary['unimplemented']}
    if (len(refs) != 5 or not all(r['node']['assertion_ok'] for r in refs)
            or summary['case_count'] != 3 or summary['unimplemented_count'] != 7
            or gaps[reverse]['linked_case_ids'] or gaps[owner]['linked_case_ids'] != [r['case_id'] for r in dual]
            or [r['case_id'] for r in refs] != list(gaps[reverse]['reference_case_ids'].values())
            or any(r['node']['success'] or 'rust' in r or not r['reference_only'] for r in refs)
            or refs[2]['node']['host']['pending'] != [0, 1, 2, 1, 0]
            or refs[3]['node']['requests'] != 2 or refs[3]['node']['received'] != 3):
        raise AssertionError('reverse request evidence missing or incorrectly credited')
    for c, row in zip(cases, dual, strict=True):
        if row['behavior_id'] != owner or row['related'] != [prefix + label for label in [
                'api:client:OwnedSubscription.subscribe', 'api:client:OwnedSubscription.release',
                'ws:session.in:browser.host.register.request', 'ws:session.out:browser.host.register.response',
                'ws:session.in:subscription.release.request', 'ws:session.out:subscription.release.response']]:
            raise AssertionError('wrong browser registration association')
        bad = deepcopy(row['node'])
        bad['host']['snapshots'] = True
        rejects('coerced snapshot count', differences, bad, bad, c)
        declared = browser_host.declared(c['host'])
        declared['trace'][2]['message']['subscriptionId'] = '$open'
        bad = dict(row['node'], trace_sha256=digest(declared))
        rejects('release identity', differences, bad, bad, c)
    for label, data in [('missing', refs[:-1]), ('extra', refs + refs[:1]), ('order', refs[::-1]),
                        ('duplicate', [refs[0], *refs[:-1]]), ('dual', dual)]:
        rejects('reference ' + label, report, data)
    for key, value in [('reference_only', False), ('behavior_id', owner), ('gap', 'reverse-request:dual-trace'),
                       ('step', True), ('rust', refs[0]['node'])]:
        rejects('reference ' + key, report, [dict(refs[0], **{key: value}), *refs[1:]])
    for key, value in [('pending', [0, 1, 0]), ('updates', 1), ('settled', 1), ('stage', 'reply')]:
        changed = deepcopy(refs)
        changed[2]['node']['host'][key] = value
        rejects('pending reference ' + key, report, changed)
    for field in ('wire', 'settled', 'updates', 'trace'):
        changed = deepcopy(refs)
        declared = browser_host.declared(reference[2]['host'])
        declared[field].reverse()
        changed[2]['node']['trace_sha256'] = digest(declared)
        rejects('wrong reverse order ' + field, report, changed)
    print(f'real {summary["upstream_version"]} browser host: {summary["matched"]}/3 matched, '
          '5 Node-only pending probes verified, dual gaps retained')
