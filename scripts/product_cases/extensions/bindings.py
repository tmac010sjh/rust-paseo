"""Relate review records to this run. Reference-only or parser cases cannot certify an action."""
from . import (alias_actions, aliases, claims, cli_peer, host_actions, journey, ledger, messages, placements,
               root_probe, rust_status, scope, sdk_events, sdk_repeat, send_contract, send_history)
from .evidence import METHODS, case_id, delta, history_links
from .profiles import VERSION, catalog, pending_incidents
from .review import CONTRACT, VERSIONS


def positive(row):
    return (row['status'] == 'matched' and row['driver'] != 'cli' and row['kind'] == 'positive'
            and all(row[peer]['success'] is True for peer in ('node','rust')))


def boolean(field):
    for value in (True, False):
        if field == dict(type='boolean', sha256=catalog.digest(value)):
            return value
    raise ValueError('missing or mistyped configuration switch')


def _check_root_help(receipt, cid):
    if (not isinstance(receipt, dict) or set(receipt) != {'names', 'stdout_sha256'}
            or not ledger.fingerprint(receipt['stdout_sha256']) or receipt['stdout_sha256'] == placements.EMPTY):
        raise ValueError('invalid root help receipt: ' + cid)
    root_probe.check_names(receipt['names'])


def spellings(version, specific):
    """Check both spellings in every context before grouping them by candidate."""
    # attach() indexes the execution list in insertion order. Grouping by owner
    # would otherwise hide swapped rows or an extra, unregistered spelling.
    order = []

    def check(name, args):
        cid = case_id(version, name)
        order.append(cid)
        row = specific.get(cid)
        if (not isinstance(row, dict) or row.get('case_id') != cid
                or type(row.get('step')) is not int or row['step'] != len(order)
                or type(row.get('boot')) is not int or row['boot'] != 0
                or row.get('initial_sha256') != catalog.digest('empty private home')
                or row.get('action') != args):
            raise ValueError('missing or incorrect spelling control: ' + cid)
        left, right = row.get('node'), row.get('rust')
        if name == 'cli.root.help':
            _check_root_help(left, cid)
            _check_root_help(right, cid)
            success = True
        else:
            success = placements.pair_success(left, right)
        if row.get('success_witness') is not success or row.get('differences') != delta(left, right):
            raise ValueError('incorrect spelling evidence: ' + cid)
        return cid

    check('cli.root.help', ['--help'])
    attached = {}
    for path, pair in aliases.arguments().items():
        name = path.removeprefix('agent.')
        for kind, args in zip(('alias', 'control'), pair, strict=True):
            cid = check(f'cli.{path}.{kind}', args)
            attached.setdefault(name, []).append(cid)
    ids = list(specific)
    if (ids[:len(order)] != order
            or any(not isinstance(cid, str) or cid.startswith('rp13l.extensions.cli.') for cid in ids[len(order):])):
        raise ValueError('unexpected or misordered CLI spelling evidence')
    return attached


def provider_directory(result):
    """Keep the advertised order and both availability layers until after validation."""
    ids = result.get('ids')
    layers = result.get('availability')
    if (not isinstance(ids, list) or not ids or any(not isinstance(k, str) or not k for k in ids)
            or len(set(ids)) != len(ids) or not isinstance(layers, dict) or set(layers) != {'wire', 'sdk'}):
        raise ValueError('invalid provider directory')
    for listing in layers.values():
        if (not isinstance(listing, list) or len(listing) != len(ids)
                or any(not isinstance(pair, list) or len(pair) != 2 or pair[0] != name or type(pair[1]) is not bool
                       for name, pair in zip(ids, listing))):
            raise ValueError('invalid provider order or availability')
    if layers['wire'] != layers['sdk']:
        raise ValueError('inconsistent successful provider response')
    return layers


def settings(version, specific, label):
    """Retain the wire and SDK values for every transition, including absent input."""
    rows = []
    for boot, suffix in enumerate(('', '.2', '.3'), 1):
        cid = case_id(version, 'sdk.' + label + suffix)
        item = specific.get(cid)
        if (not item or item.get('case_id') != cid or type(item.get('boot')) is not int or item['boot'] != boot
                or item.get('initial_sha256') != journey.initial_hash(boot) or item.get('action') != METHODS[label]
                or item.get('success_witness') is not True
                or any(not isinstance(item.get(side), dict) or item[side].get('name') != label
                       or item[side].get('ok') is not True or item[side].get('correlated') is not True
                       for side in ('node', 'rust'))
                or item.get('differences') != delta(item['node'], item['rust'])):
            raise ValueError('missing control: ' + cid)
        row = dict(case_id=cid, boot=boot)
        for peer in ('node','rust'):
            result = item[peer]
            if label == 'config':
                row[peer] = {layer:[boolean(result[layer].get(key)) for key in
                                    ('mcp.enabled','mcp.injectIntoAgents')] for layer in ('wire','sdk')}
            else:
                row[peer] = provider_directory(result)
        rows.append(row)
    return rows


def format_actions(version, hosts):
    """Compare the alias to both tables on each CLI, keeping cross-CLI differences."""
    host_actions.blocked(version, hosts)
    tables = [row for row in hosts if row['path'] == 'host.ls' and row['step'] in host_actions.TABLE_FLAGS]
    if [row['step'] for row in tables] != list(host_actions.TABLE_FLAGS):
        raise ValueError('misordered host table controls')
    default, alias, explicit = tables
    controls = [dict(alias=alias['case_id'], control=other['case_id'],
                     node=delta(alias['node'], other['node']), rust=delta(alias['rust'], other['rust']))
                for other in (default, explicit)]
    return dict(action_cases=[r['case_id'] for r in tables],
                action_success=[r['case_id'] for r in tables if not r['node']['exit'] and not r['rust']['exit']],
                action_differences=[r['case_id'] for r in tables if r['differences']],
                action_controls=controls)


def verify_format_links(version, hosts, candidates):
    expected = format_actions(version, hosts)
    owner = candidates.get('format-cli', {})
    expected['independent'] = [CONTRACT['format-cli'][2]]
    if version != VERSION:
        expected['regression_gap'] = 'legacy-action:format-cli'
    if (any(owner.get(key) != value for key, value in expected.items())
            or (version == VERSION and 'regression_gap' in owner)):
        raise ValueError('detached host format controls')
    for name, candidate in candidates.items():
        for field, key in (('compatibility_cases', 'action_cases'), ('incompatible', 'action_differences')):
            linked = [cid for cid in candidate[field] if cid.startswith('rp13l.extensions.host.')]
            if linked != (expected[key] if name == 'format-cli' else []):
                raise ValueError('misassigned host format cases')
    return any(row['differences'] for row in hosts)


def attach(version, static, local, dual, extensions, action_rows, hosts):
    regressions_by_alias = alias_actions.summary(version, action_rows)
    actions = {r['case_id']: r for r in dual['results']}
    specific = {r['case_id']: r for r in local['results']}
    regressions = {r['case_id']: r for r in extensions['results']}
    if (len(actions) != dual['case_count'] or len(specific) != len(local['results'])
            or len(regressions) != len(extensions['results']) or not actions or not regressions
            or dual['upstream_version'] != version or not specific):
        raise ValueError('wrong or duplicate execution set')

    def probe(name):
        cid = case_id(version, name)
        if cid not in specific:
            raise ValueError('missing counterexample: ' + name)
        return cid

    def linked(ids):
        rows = [actions[key] for key in ids]
        return dict(different=[r['case_id'] for r in rows if r['status'] != 'matched'],
                    dual_success=[r['case_id'] for r in rows if positive(r)],
                    parser_only=bool(rows) and all(r['driver'] == 'cli' for r in rows))

    def cli(path):
        return [key for key, r in actions.items() if r['behavior_id'].removeprefix('legacy:') == 'cli:' + path]

    additional = history_links(local['results'])
    controls = {label:settings(version, specific, label) for label in ('providers','config')}
    controls['spellings'] = spellings(version, specific)
    local['controls'] = controls
    if static['history']:
        scope.check_history(version, static['history'], dual['results'], dual['reference_only'])
    for row in static['history']:
        row['outcome'] = linked(row['case_ids'])
        row['additional'] = additional.get(row['old_id'], [])
        row['local_differences'] = [cid for cid in row['additional'] if specific[cid]['differences']]
        row['local_success'] = [cid for cid in row['additional'] if specific[cid]['success_witness']
                                and not specific[cid]['differences']]
    cuts = static['review']['cuts']
    service_cases = scope.services(version, actions) if cuts else {}
    for name, row in cuts.items():
        witness = row['witness']
        dual_ids = service_cases.get(name, [])
        if name == 'browser-tools':
            row['node_only_cases'] = [r['case_id'] for r in dual['reference_only']
                                      if r['journey'] == 'browser-pending' and r['reference_only'] is True]
            if not row['node_only_cases']:
                raise ValueError('missing Node browser references')
        if witness == 'pages':
            local_ids = scope.pages(version, specific)
        elif witness == 'providers':
            row['availability'] = scope.provider(controls[witness], name)
            local_ids = [c['case_id'] for c in row['availability']]
        elif witness in ('plugins','speech'):
            local_ids = [probe('sdk.' + witness)]
        else:
            local_ids = []
        if not (local_ids or dual_ids):
            raise ValueError('missing scope evidence: ' + name)
        row['case_ids'] = [*dual_ids,*local_ids]
        row['outcome'] = linked(dual_ids)
        row['outcome']['local_differences'] = [cid for cid in local_ids if specific[cid]['differences']]
        row['outcome']['no_local_success'] = [cid for cid in local_ids if not specific[cid]['success_witness']]
        if witness == 'providers':
            # A matching directory absence cannot demonstrate a model launch.
            row['outcome']['provider_differences'] = [c['case_id'] for c in row['availability']
                                                      if c['node'] != c['rust']]
            row['outcome']['launch_witness'] = False
    for name, row in static['review']['candidates'].items():
        label, check = row['compatibility'], row['regression']
        if label in ('providers','config'):
            ids = [c['case_id'] for c in controls[label]]
        elif label == 'root':
            ids = [probe('cli.root.help')]
        else:
            ids = cli(label)
        if not ids:
            raise ValueError('missing compatibility cases: ' + name)
        if name in controls['spellings']:
            row['parser_cases'] = controls['spellings'][name]
            ids.extend(row['parser_cases'])
        row['compatibility_cases'] = ids
        row['incompatible'] = [cid for cid in ids if (actions.get(cid) or specific[cid])['differences']]
        if name in ('mcp-listen','mcp-tools'):
            row['independent'] = [scope.mcp_case(version, local['mcp'], check)]
            row['control_cases'] = [r['case_id'] for r in local['mcp']]
            row['incompatible'].extend(r['case_id'] for r in local['mcp'] if r['differences'])
            row['regression_gap'] = 'HTTP and tool compatibility'
        elif name == 'tui':
            row['independent'] = ['rp13l.extensions.tui.replay.r1']
            row['regression_gap'] = 'package inventory'
        elif check.startswith('pending:'):
            # A config report or an executable bit is not a successful model invocation.
            row['independent'] = []
            row['regression_gap'] = check
        elif check.startswith('rp13b.'):
            if check not in regressions:
                raise ValueError('unexecuted Rust regression: ' + check)
            row['independent'] = [check]
            row['rust_only_assertion'] = regressions[check]['assertion_ok']
            if name == 'format-cli':
                row.update(format_actions(version, hosts))
        else:
            if check != name or not row.get('parser_cases') or name not in regressions_by_alias:
                raise ValueError('missing alias regression: ' + check)
            row.update(regressions_by_alias[name])
            row['action_registrations'] = alias_actions.registrations(version, static['entries'], name)
        if 'action_cases' in row:
            row['compatibility_cases'].extend(row['action_cases'])
            row['incompatible'].extend(row['action_differences'])
        # The common suite has no legacy action-compatibility profile for extensions.
        if version != VERSION and check in regressions:
            row['regression_gap'] = 'legacy-action:' + name
    return static


def event_checks(version, result):
    trace = sdk_events.check(version, result['dual'], result['static']['entries'])
    ledger.verify(trace, result.get('sdk_events'))
    repeat = result.get('sdk_repeat')
    summary = sdk_repeat.verify(version, result['dual'], result['static']['entries'], repeat)
    ledger.verify(trace['execution'], summary['first'])
    return {
        'sdk-ping-unverified': any(None in orders.values() for events in (trace, repeat['sdk_events'])
                                   for orders in events['ping_order'].values()),
        'sdk-repeat-drift': bool(summary['changes']),
        'sdk-repeat-difference': any(summary['different'].values()),
        'sdk-repeat-events': repeat['sdk_events']['blocked'],
        'sdk-sequence': bool(trace['changed']),
        'sdk-fields': bool(trace['fields']),
        'sdk-batches': bool(trace['batches']),
        'sdk-undeclared': any(trace['extra'].values()),
        'sdk-missing': any(trace['missing'].values()),
    }


def unresolved(report):
    """Keep blockers independent. A decision cannot mask a failed assertion or changed output."""
    reasons = []
    replay = dict(case_id='rp13l.extensions.tui.replay.r1', replay=True, cli_exposed=False, clean=True)
    if catalog.digest(report['tui']) != catalog.digest(replay):
        raise ValueError('missing TUI replay')
    if set(report['profiles']) != set(VERSIONS):
        raise ValueError('missing or unknown version')
    incidents = pending_incidents()
    if report.get('unbound_incidents') != incidents:
        raise ValueError('changed pending incidents in report')
    if incidents:
        reasons.append('unbound-incidents')
    ext = report['extensions']
    cli_peer.check_doctor_pair(report.get('public_doctor_rejection'), ext['results'])
    cli_peer.check_host_rejection(report.get('public_host_rejection'))
    reasons.append('public-host-status')
    cli_peer.check_list_rejections(report.get('public_host_list'))
    reasons.append('public-host-list-status')
    cli_peer.check_send_rejection(report.get('public_send_rejection'))
    reasons.append('public-send-status')
    if ext['failed'] or ext['unimplemented']:
        reasons.append('rust-regressions')
    for version, result in report['profiles'].items():
        static, local, dual = result['static'], result['live'], result['dual']
        if (not static['entries'] or not local['results'] or not dual['results']
                or not ext['results'] or dual['upstream_version'] != version):
            raise ValueError('missing execution evidence')
        capability = claims.review(version, local, dual)
        alias_actions.verify_links(version, static, result.get('alias_actions'))
        spelling = placements.checked_summary(version, result['placements'])
        placements.verify(version, spelling)
        placements.verify_links(static, spelling)
        if (static.get('capabilities') != capability or
                local['capabilities_without_action'] != capability['without_action']):
            raise ValueError('missing or detached capability evidence')
        checks = {
            **event_checks(version, result),
            'rust-sdk-status': rust_status.blocked(version, result.get('rust_status')),
            'host-action-difference': verify_format_links(version, result.get('host_actions'),
                                                          static['review']['candidates']),
            'host-history-difference': any(r['differences'] for r in dual['results']
                                           if r.get('journey') == 'cli-host'),
            'send-render-difference': send_contract.blocked(version, result.get('send_render')),
            'prompt-file-difference': send_history.blocked(version, dual),
            'registered-difference': any(r['direction'] != 'shared' for r in static['entries']),
            'placement-difference': spelling['different'], 'unproven-placement': spelling['unproven'],
            'pending-exclusion': any(r['decision'] == 'pending' for r in static['history']),
            'pending-review': any(r['decision'] == 'pending' for k in ('candidates','cuts')
                                  for r in static['review'][k].values()),
            'incompatible': any(r['incompatible'] for r in static['review']['candidates'].values()),
            'missing-regression': any('regression_gap' in r for r in static['review']['candidates'].values()),
            'unsupported-claim': any(capability['without_action'].values()),
            'message-delivery-difference': bool(messages.review(version, result.get('messages', []))['different']),
            'registered-host-difference': bool(capability['actions']['hostMultiplexing']['registered']['different']),
            'host-multiplexing-difference': bool(capability['actions']['hostMultiplexing']['different']),
            'capability-drift': any(any(capability[group].values()) for group in
                                    ('layer_drift','node_only','rust_only','changed')),
            'mcp-difference': any(r['differences'] for r in local['mcp']),
            'unproven-tool': local['mcp'][1]['no_success'],
            'local-mismatch': local['different'], 'no-local-success': local['no_dual_success'],
            'unimplemented': dual['unimplemented'], 'dual-mismatch': dual['unresolved_differences'],
            'no-dual-success': dual['no_dual_success'],
        }
        reasons.extend(version + ':' + reason for reason, failed in checks.items() if failed)
    return reasons
