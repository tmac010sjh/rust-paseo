"""Recompute signal traces independently of the JS peer and reject forged agreement."""
from copy import deepcopy

import run
from catalog import digest
from process import differences
from sdk import side
from session_signals import declared_trace

GROUPS = {
    'transport': ['heartbeat-visible', 'heartbeat-hidden', 'heartbeat-return', 'heartbeat-retry'],
    'daemon': ['abort-idle', 'abort-idle-retry'],
    'services': ['played-absent', 'played-retry', 'dictation-cancel-absent', 'dictation-chunk-absent',
                 'dictation-finish-absent', 'dictation-cancel-retry', 'browser-orphan-list',
                 'browser-orphan-error', 'browser-orphan-retry'],
    'agents': ['permission-invalid-id', 'permission-missing-deny', 'permission-missing-allow',
               'permission-missing-retry'],
}
NEGATIVE = set(GROUPS['agents']) | {'dictation-chunk-absent', 'dictation-finish-absent'}


def check_signals(plan, rows, oracle, rejects, *, legacy=False):
    subset = [dict(i, cases=batch) for i in plan if (batch := [c for c in i['cases'] if 'signal' in c])]
    cases = [c for i in subset for c in i['cases']]
    found = [r for r in rows if 'signal' in r['node']]
    prefix = 'legacy:' if legacy else ''
    expected = {name for group in GROUPS.values() for name in group}
    if (len(cases) != len(expected) or {c['scenario'] for c in cases} != expected
            or any(not item['unimplemented'] for item in subset)):
        raise AssertionError('lost one-way session coverage or signature obligation')

    def report(results):
        return run.summarize(subset, 'all', {}, results, legacy=legacy, focused=True)

    counts = report(found)
    if counts['no_dual_success'] != sorted(GROUPS):
        raise AssertionError('silent traffic or rejected replies credited as dual success')
    rejects('missing signal', report, found[:-1])
    rejects('duplicate signal', report, [found[1], *found[1:]])
    for c, r in zip(cases, found, strict=True):
        name, msg, obs = c['scenario'], c['signal'], r['node']
        domain = c['domain']
        incoming = msg['request']['type']
        links = ['ws:session.in:' + incoming]
        if name in NEGATIVE:
            links.append('ws:session.out:' + ('rpc_error' if domain == 'agents' else 'dictation_stream_error'))
        links.extend(['api:client:DaemonClientCore.ping', 'ws:session.in:ping', 'ws:session.out:pong'])
        if (c['step'] != GROUPS[domain].index(name) + 1 or c['journey'] != 'signals-' + domain
                or c['behavior_id'] != prefix + 'api:client:DaemonClientCore.' + c['method']
                or c['related'] != [prefix + link for link in links] or c['negative'] != (name in NEGATIVE)
                or obs['success'] or not obs['assertion_ok'] or obs['requests'] != 2
                or obs['received'] != 1 + int(name in NEGATIVE)):
            raise AssertionError('wrong session signal, owner or reply: ' + name)
        for key, value in [('result', 'timeout'), ('barrier', False), ('aligned', False), ('wire_count', True)]:
            bad = deepcopy(obs)
            bad['signal'][key] = value
            rejects('identical bad signal ' + key, differences, bad, bad, c)
        trace = declared_trace(deepcopy(msg))
        request = trace['trace'][0]['message']
        if name.startswith('browser-'):
            request['requestId'] = request['payload'].pop('requestId')
        elif domain == 'agents':
            request['requestId'] = msg['barrier']
        else:
            request['requestId'] = None
        bad = dict(obs, trace_sha256=digest(trace))
        rejects('wrong signal request ID location', differences, bad, bad, c)
        if name in NEGATIVE:
            trace = declared_trace(deepcopy(msg))
            trace['wire'][0] = deepcopy(trace['wire'][0])
            trace['wire'][0]['payload']['requestId' if domain == 'agents' else 'dictationId'] = 'other'
            bad = dict(obs, trace_sha256=digest(trace))
            rejects('wrong error identity', differences, bad, bad, c)
        sequence = list(obs['sequence'])
        sequence[-1], sequence[-2] = sequence[-2], sequence[-1]
        bad = dict(obs, sequence=sequence)
        rejects('pong before ping', differences, bad, bad, c)
        bad = dict(obs, received=obs['received'] + 1, sequence=obs['sequence'] + ['out:rpc_error'])
        rejects('extra event after pong', differences, bad, bad, c)
    rejects('incomplete signal group before launch', side, cases[1:], oracle)
    bad = deepcopy(cases)
    next(c for c in bad if c['scenario'] == 'heartbeat-hidden')['signal']['params']['appVisible'] = 0
    rejects('integer in place of false', side, bad, oracle)
    bad = deepcopy(cases)
    bad[0]['related'] = [prefix + 'ws:session.in:abort_request']
    rejects('wrong signal links before launch', side, bad, oracle)
    print(f'real {counts["upstream_version"]} session signals: {counts["matched"]}/{len(found)} matched, '
          'two reverse response types, six refusals and ping boundaries checked')
