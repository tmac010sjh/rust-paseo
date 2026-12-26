"""Owned browser host subscriptions and the Node test daemon's reverse-request surface."""

OPEN = 'browser.host.register'
CLOSE = 'subscription.release'
REVERSE = 'browser.automation.execute'
METHOD = 'registerBrowserHost'
MINIMAL = {'hostKind': 'offline', 'supportedCommands': ['list_tabs']}
NAMED = dict(MINIMAL, label='甲' * 160, instanceId='70000000-0000-4000-8000-000000000001')
LINKS = ['api:client:OwnedSubscription.subscribe', 'api:client:OwnedSubscription.release']
REFERENCE = ('empty', 'denied', 'concurrent', 'disconnect', 'recovered')


def specs():
    for step, (label, registration) in enumerate((('minimal', MINIMAL), ('max-label', NAMED), ('retry', NAMED)), 1):
        yield dict(journey='browser-host', domain='services', step=step, boot=1, method=METHOD,
                   scenario='browser-host-' + label, host=dict(registration=registration, mode='registration'),
                   exchanges=[[name + '.request', name + '.response'] for name in (OPEN, CLOSE)])


def attach_reference(plan, legacy):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    index = {item['behavior_id']: item for item in plan}
    owner = prefix + 'ws:session.out:' + REVERSE + '.request'
    links = [prefix + name for name in [*LINKS, 'api:client:DaemonClientCore.' + METHOD,
             'api:client:DaemonClientCore.sendBrowserAutomationExecuteResponse',
             'ws:session.in:' + REVERSE + '.response', 'ws:session.in:' + OPEN + '.request',
             'ws:session.out:' + OPEN + '.response', 'ws:session.in:' + CLOSE + '.request',
             'ws:session.out:' + CLOSE + '.response']]
    item = index.get(owner)
    if (not item or item['domain'] != 'services' or item['unimplemented'] != ['reverse-request:dual-trace']
            or any(name not in index for name in links) or 'reference_cases' in item):
        raise ValueError('unlinked reverse host reference')
    item['reference_cases'] = []
    for step, mode in enumerate(REFERENCE, 1):
        scenario = 'browser-pending-' + mode
        gap = 'reverse-request:' + scenario
        item['unimplemented'].append(gap)
        item['reference_cases'].append(dict(
            case_id=f'rp13b.services.reference.{scenario}.{tag}.r1', behavior_id=owner, domain='services',
            scenario=scenario, journey='browser-pending', step=step, boot=1, related=links, gap=gap,
            host=dict(mode=mode, registration=NAMED), reference_only=True))


def declared(host):
    """Derive the exact trace from protocol and broker contracts, independent of observations."""
    mode = host['mode']
    opening = dict(requestId='$open', subscriptionId='$owner')
    closing = dict(requestId='$release', subscriptionId='$owner')
    trace, snapshots, updates, settled = [], [opening], [], []

    def add(direction, name, **body):
        trace.append(dict(direction=direction, message=dict(type=name, **body)))

    add('in', OPEN + '.request', requestId='$open', **host['registration'])
    add('out', OPEN + '.response', payload=opening)
    count = 0 if mode == 'registration' else 2 if mode == 'concurrent' else 1
    results = []
    for n in range(count):
        request_id = 'rp13b-browser-' + mode + '-' + str(n)
        add('out', REVERSE + '.request', requestId=request_id, subscriptionId='$owner',
            command={'command': 'list_tabs', 'args': {}})
        updates.append(trace[-1]['message'])
        if mode == 'disconnect':
            result = dict(ok=False, error=dict(code='browser_no_host', retryable=True,
                          message='The browser automation host disconnected before responding.'))
        elif mode == 'denied' or n:
            result = dict(ok=False, error=dict(code='browser_unsupported', message='离线', retryable=False))
        else:
            result = dict(ok=True, result=dict(command='list_tabs', tabs=[]))
        results.append(dict(requestId=request_id, **result))
    for result in reversed(results):
        if mode != 'disconnect':
            add('in', REVERSE + '.response', payload=result)
        settled.append(result)
    add('in', CLOSE + '.request', **closing)
    add('out', CLOSE + '.response', payload=closing)
    return dict(trace=trace, wire=[t['message'] for t in trace if t['direction'] == 'out'],
                snapshots=snapshots, updates=updates, settled=settled)


def check(case, row, digest):
    proof = row['host']
    expected = declared(case['host'])
    sequence = [v['direction'] + ':' + v['message']['type'] for v in expected['trace']]
    if (not isinstance(proof, dict) or set(proof) != {'stage', 'pending', 'snapshots', 'updates', 'settled'}
            or proof['stage'] not in ('open', 'snapshot', 'request', 'reply', 'release', 'cleanup', 'done')
            or any(type(proof[k]) is not int or proof[k] < 0 for k in ('snapshots', 'updates', 'settled'))
            or not isinstance(proof['pending'], list) or any(type(n) is not int or n < 0 for n in proof['pending'])):
        raise ValueError('invalid browser host evidence')
    count = len(expected['updates'])
    pending = ([*range(count + 1), *reversed(range(count))] if case.get('reference_only') else [])
    exact = (row['sequence'] == sequence and row['trace_sha256'] == digest(expected))
    if (row['correlated'] is not exact or (row['outcome'] == 'ok') != (proof['stage'] == 'done')
            or proof['stage'] == 'done' and proof != dict(stage='done', pending=pending,
                                                         snapshots=1, updates=count, settled=count)):
        raise ValueError('browser host evidence disagrees with registration or reverse delivery')


def verify_reference(items, results, digest, validate_observation):
    cases = [c for item in items for c in item.get('reference_cases', [])]
    for case, row in zip(cases, results, strict=True):
        binding = {k: v for k, v in case.items() if k != 'host'}
        if (not isinstance(row, dict) or row.keys() != binding.keys() | {'case_sha256', 'node'}
                or digest({k: row[k] for k in binding}) != digest(binding) or row['case_sha256'] != digest(case)):
            raise ValueError('wrong reverse reference binding')
        obs = row['node']
        if not isinstance(obs, dict) or obs.get('outcome') not in ('ok', 'assertion'):
            raise ValueError('invalid reverse reference observation')
        validate_observation(case, obs)
        check(case, obs, digest)
    return results
