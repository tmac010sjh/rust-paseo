"""Real static replies must agree with the declaration, not just the other peer."""
import copy

import run
from catalog import digest
from process import differences, listing_trace
from sdk import side


def check_lists(plan, rows, oracle, rejects, *, legacy=False):
    cases = [c for i in plan for c in i['cases'] if 'listing' in c and 'connection' not in c]
    baseline = {'empty-agents', 'empty-projects', 'empty-terminals', 'empty-schedules'}
    order = ['agents-sort-min', 'agents-bad-cursor', 'agents-sort-retry', 'agents-max',
             'history-empty', 'history-search-max', 'history-bad-cursor', 'history-retry']
    by_name = {c['scenario']: c for c in cases}
    observed = {r['scenario']: r for r in rows if 'listing' in r['node'] and 'connection' not in r['node']}
    if by_name.keys() != baseline.union(order) or observed.keys() != by_name.keys():
        raise AssertionError('missing SDK list coverage')
    pages = [by_name[name] for name in order]
    if any(c['journey'] != 'agent-pages' or c['step'] != n or c['boot'] != 1
           or c['domain'] != 'agents' for n, c in enumerate(pages, 1)):
        raise AssertionError('misordered SDK list journey')
    if ('order' in pages[3]['options']) == legacy:
        raise AssertionError('wrong version of agent ordering')
    for i in (0, 5):
        before, refusal, after = pages[i:i + 3]
        if (before['options'] != after['options'] or before['listing'] != after['listing']
                or refusal['listing']['code'] != 'invalid_cursor'
                or observed[refusal['scenario']]['kind'] != 'rejection'
                or refusal['exchanges'][0][1] != 'rpc_error'):
            raise AssertionError('lost rejection or recovery probe')
    # Even two exact, correlated cursor rejections do not prove a working page.
    subset = [dict(i, cases=refusals) for i in plan
              if (refusals := [c for c in i['cases'] if c['scenario'] in by_name and c.get('negative')])]
    only_errors = [r for r in observed.values() if r['kind'] == 'rejection']
    report = run.summarize(subset, 'agents', {}, only_errors, legacy=legacy, focused=True)
    if len(only_errors) != 2 or report['no_dual_success'] != ['agents']:
        raise AssertionError('rejections credited as a successful page')
    rejects('missing list step', side, pages[1:], oracle)
    wrong = copy.deepcopy(pages)
    wrong[0]['options']['page']['limit'] = True
    rejects('list limit true instead of 1', side, wrong, oracle)

    for name, c in by_name.items():
        obs = observed[name]['node']
        if not obs['assertion_ok'] or obs['success'] == bool(c.get('negative')):
            raise AssertionError('upstream list drift: ' + name)
        bad = dict(obs, trace_sha256='0' * 64)
        rejects('identical false digest ' + name, differences, bad, bad, c)
        for layer in ('wire', 'sdk'):
            bad = copy.deepcopy(obs)
            bad['listing'][layer][0]['subscription'] = 'null'
            rejects('identical optional field drift ' + name, differences, bad, bad, c)
        if c['method'] not in ('fetchAgents', 'fetchAgentHistory'):
            continue
        for layer in ('wire', 'trace'):
            trace = copy.deepcopy(listing_trace(c))
            # Only corrupt one layer, not both references to the same reply.
            response = copy.deepcopy(trace['wire'][0])
            if c.get('negative'):
                response['payload']['code'] = 'unknown_request'
            else:
                response['payload']['pageInfo']['totalCount'] = False
            if layer == 'wire':
                trace['wire'][0] = response
            else:
                trace['trace'][1]['message'] = response
            bad = dict(obs, trace_sha256=digest(trace))
            rejects('same malformed list reply ' + layer, differences, bad, bad, c)
    matched = sum(observed[name]['status'] == 'matched' for name in order)
    print(f'real {"0.18.2" if legacy else "0.21.0"} agent pages: {matched}/{len(order)} matched; '
          'min/max, invalid cursors and retries checked')
