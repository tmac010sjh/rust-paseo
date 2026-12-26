"""Check live same-ID batches and replay mutations on redacted evidence."""
from copy import deepcopy

import run
from agent_connections import JOURNEY, check_history
from catalog import digest
from process import differences, listing_trace
from sdk import side


def check_connections(plan, rows, oracle, rejects, *, legacy=False):
    subset = [dict(i, cases=group) for i in plan
              if (group := [c for c in i['cases'] if c.get('journey') == JOURNEY])]
    found = [r for r in rows if r.get('journey') == JOURNEY]
    cases = sorted((c for i in subset for c in i['cases']), key=lambda c: c['step'])
    ordered = sorted(found, key=lambda r: r['step'])

    def report(results):
        return run.summarize(subset, 'agents', {}, results, legacy=legacy, focused=True)

    counts = report(found)
    expected = ['first-a1', 'first-b1', 'swap-a1', 'swap-b1', 'retry-a1', 'retry-b1',
                'survivor-a1', 'rejoin-a1', 'rejoin-b2', 'recover-a1', 'recover-b2']
    operations = ['agents-sort-min', 'agents-bad-cursor', 'agents-bad-cursor', 'agents-sort-retry',
                  'agents-sort-retry', 'history-search-max', 'agents-max', 'history-bad-cursor',
                  'agents-max', 'history-retry', 'agents-sort-min']
    prefix = 'legacy:' if legacy else ''
    if ([c['scenario'] for c in cases] != ['connection-' + label for label in expected]
            or any(not i['unimplemented'] for i in subset)):
        raise AssertionError('lost concurrent SDK operation or full API obligation')
    for n, (c, r) in enumerate(zip(cases, ordered, strict=True), 1):
        peer = c['connection']
        history, refusal = n in (6, 8, 10), n in (2, 3, 8)
        method = 'fetchAgentHistory' if history else 'fetchAgents'
        stem = 'fetch_agent_history_' if history else 'fetch_agents_'
        reply = 'rpc_error' if refusal else stem + 'response'
        links = ['ws:session.in:' + stem + 'request', 'ws:session.out:' + reply]
        node = r['node']
        if (c['step'] != n or c['boot'] != 1 or c['domain'] != 'agents'
                or c['behavior_id'] != prefix + 'api:client:DaemonClientCore.' + method
                or c['related'] != [prefix + link for link in links]
                or peer['operation'] != operations[n - 1] or peer['request_id'] != 'rp13b-agents-shared'
                or node['connection']['first_reply_after'] != (1 if n == 7 else 2)
                or node['success'] == refusal or not node['assertion_ok']):
            raise AssertionError('wrong SDK connection or reply: ' + c['scenario'])

    rejects('missing peer before launch', side, cases[1:], oracle)
    rejects('missing peer after launch', check_history, ordered[1:], digest)
    rejects('skipped peer', report, [dict(found[0], status='skipped'), *found[1:]])
    for key, value in [('channel', 'B1'), ('request_id', 'other')]:
        bad = deepcopy(cases)
        bad[0]['connection'][key] = value
        rejects('wrong peer ' + key, side, bad, oracle)
    bad = deepcopy(cases)
    bad[0]['options']['page']['limit'] = True
    rejects('wrong concurrent argument type', side, bad, oracle)
    bad = deepcopy(cases)
    bad[0]['related'] = cases[1]['related']
    rejects('wrong concurrent WS link', side, bad, oracle)
    for n, key, value in [(1, 'channel', 'B1'), (2, 'first_reply_after', 1), (3, 'settled', False),
                          (4, 'sent', ['B1', 'A1']), (7, 'first_reply_after', True),
                          (7, 'open', ['A1', 'B1']), (9, 'channel', 'B1'), (10, 'sent', ['A1', 'B1'])]:
        bad = deepcopy(ordered[n - 1]['node'])
        bad['connection'][key] = value
        rejects('same malformed connection ' + key, differences, bad, bad, cases[n - 1])
    for n, m in [(0, 1), (4, 5), (7, 8)]:
        trace = listing_trace(cases[n])
        trace['wire'] = listing_trace(cases[m])['wire']
        bad = dict(ordered[n]['node'], trace_sha256=digest(trace))
        rejects('same misrouted response', differences, bad, bad, cases[n])
    for peer in ('node', 'rust'):
        bad = deepcopy(found)
        bad[0][peer]['connection']['batch_sha256'] = '0' * 64
        rejects('stale connection batch ' + peer, report, bad)
    print(f'real {counts["upstream_version"]} shared request ID: {counts["matched"]}/11 matched, '
          'five pairs, survivor and rejoin checked')
