"""Mutation checks over real subscriptions, including identical errors on both sides."""
from copy import deepcopy

import run
from catalog import digest
from process import differences
from sdk import side
from workspace_watch import JOURNEY


def check_workspace_watch(plan, rows, rejects, *, legacy=False):
    subset = [dict(i, cases=selected) for i in plan
              if (selected := [c for c in i['cases'] if c.get('journey') == JOURNEY])]
    found = [r for r in rows if r.get('journey') == JOURNEY]
    cases = sorted((c for i in subset for c in i['cases']), key=lambda c: c['step'])
    ordered = sorted(found, key=lambda r: r['step'])
    report = run.summarize(subset, 'projects', {}, found, legacy=legacy, focused=True)
    labels = ['bad-cursor', 'observe', 'name', 'subscribe', 'missing', 'release-first',
              'retry', 'reset', 'rename', 'release-last', 'detached', 'barrier']
    if ([c['scenario'] for c in cases] != ['watch-' + name for name in labels]
            or any(not item['unimplemented'] for item in subset)):
        raise AssertionError('missing subscription coverage or lost signature obligation')
    prefix = 'legacy:' if legacy else ''
    pushes = {3, 8, 9} if legacy else {3, 7, 8, 9}
    for n, (c, r) in enumerate(zip(cases, ordered, strict=True), 1):
        owner = ('observeWorkspaces' if n in (2, 6) else 'fetchWorkspaces' if n in (1, 4, 10, 12)
                 else 'setWorkspaceTitle')
        active = 'AB' if n in (4, 5) else 'A' if n in (2, 3) else 'B' if 6 <= n <= 9 else ''
        rpc = ('subscription.release.' if n in (6, 10) else 'fetch_workspaces_'
               if n in (1, 2, 4, 12) else 'workspace.title.set.')
        response = 'rpc_error' if n == 1 else rpc + 'response'
        links = ['ws:session.in:' + rpc + 'request', 'ws:session.out:' + response]
        if n in pushes:
            links.append('ws:session.out:workspace_update')
        if n in (2, 4, 6, 10):
            links.append('api:client:OwnedSubscription.' + ('subscribe' if n < 6 else 'release'))
        node = r['node']
        if (c['step'] != n or c['boot'] != 1 or c['negative'] != (n in (1, 5))
                or c['behavior_id'] != prefix + 'api:client:DaemonClientCore.' + owner
                or c['related'] != [prefix + link for link in links]
                or not node['assertion_ok'] or node['success'] != (n not in (1, 5))
                or node['watch']['active'] != list(active) or node['watch']['updates'] != int(n in pushes)
                or n in pushes and node['sequence'][1] != 'out:workspace_update'):
            raise AssertionError('incorrect workspace subscription: ' + c['scenario'])
    rejects('lost last release', side, cases[:9] + cases[10:], None)
    for field, value in [('active', ['B']), ('notify', 'B'), ('event', None)]:
        bad = deepcopy(cases)
        bad[2]['watch'][field] = value
        rejects('subscription declaration ' + field, side, bad, None)
    for n, field, value in [(1, 'active', ['A']), (2, 'snapshots', True), (3, 'identities', False),
                            (3, 'callbacks_sha256', '0' * 64), (4, 'snapshots', 2), (5, 'updates', 1),
                            (6, 'active', []), (7, 'wire_updates', int(legacy)),
                            (8, 'updates', 0), (9, 'updates', 2), (10, 'active', ['B']),
                            (11, 'wire_updates', 1), (12, 'updates', 1)]:
        bad = deepcopy(ordered[n - 1]['node'])
        bad['watch'][field] = value
        rejects('same wrong workspace callback ' + field, differences, bad, bad, cases[n - 1])
    bad = deepcopy(ordered[2]['node'])
    seq = bad['sequence']
    seq[1], seq[2] = seq[2], seq[1]
    rejects('workspace event after acknowledgment', differences, bad, bad, cases[2])
    for n in (3, 8, 10):
        c = cases[n - 1]
        ws = c['workspace']
        replies = [ws['response']]
        if n != 10:
            replies.insert(0, c['watch']['event'])
        trace = [dict(direction='in', message=ws['request'])]
        trace.extend(dict(direction='out', message=m) for m in replies)
        wire = deepcopy(replies)
        if n == 3:
            wire[0]['payload']['requestId'] = ws['request']['requestId']
        else:
            wire[0]['payload']['subscriptionId'] = '$owner-A'
        bad = dict(ordered[n - 1]['node'], trace_sha256=digest(dict(trace=trace, wire=wire)))
        rejects('wrong subscription identity on wire', differences, bad, bad, c)
    event = cases[7]['watch']['event']
    swapped = digest([dict(slot='A', type='update', value=event)])
    bad = deepcopy(ordered[7]['node'])
    bad['watch']['callbacks_sha256'] = swapped
    rejects('released callback received live event', differences, bad, bad, cases[7])
    print(f'real {report["upstream_version"]} workspace subscriptions: {report["matched"]}/12 matched; '
          f'{len(pushes)} ordered updates, overlapping handles and release checked')
