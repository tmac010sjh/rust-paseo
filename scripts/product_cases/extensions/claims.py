"""Cross-check wire and SDK declarations against independent, same-version actions."""
from . import evidence, host_history, host_routes, journey
from .claim_actions import actions, check_action, contract


def expected_directory(version):
    rows = []
    for boot in range(1, len(journey.ACTIONS) + 1):
        cid = evidence.case_id(version, f'sdk.hosts.empty.{boot}')
        receipt = dict(case_id=cid, count=0, sequence=[
            'in:hosts.list.request', 'raw:hosts.list.response', 'sdk:hosts.list.response'])
        rows.append(dict(case_id=cid, boot=boot, initial_sha256=journey.initial_hash(boot),
                         node=receipt, rust=receipt))
    return rows


def expected_multiplexing(version):
    # Full inner feature sets, including keys outside the two host declarations.
    node_features = host_routes.FEATURE_SETS[version]
    rust_features = host_routes.FEATURE_SETS['rust']

    def receipt(cid, node):
        features = dict(connectedHosts=True)
        if node:
            features['hostMultiplexing'] = True
        events = ['raw:hosts.route.closed', 'sdk:hosts.route.closed'] if node else []
        error = 'Unknown host rp13l-missing-host' if node else 'Unknown host identity'
        return dict(case_id=cid, capability=dict(wire=True, sdk=True),
                    open=dict(sequence=['in:hosts.link.open.request', 'raw:hosts.link.open.response',
                                        'sdk:hosts.link.open.response']),
                    hello=dict(sequence=['in:hosts.route.frame.request', 'raw:hosts.route.frame',
                                         'sdk:hosts.route.frame'], frame='server_info', features=features,
                               features_sha256=node_features if node else rust_features),
                    refusal=dict(sequence=['in:hosts.route.open.request', 'raw:rpc_error', 'sdk:rpc_error'],
                                 code='host_unknown', request_type='hosts.route.open.request',
                                 error_sha256=evidence.DIGEST(error)),
                    close=dict(sequence=['in:hosts.route.close.request', 'in:hosts.list.request', *events,
                                         'raw:hosts.list.response', 'sdk:hosts.list.response'], events=len(events)))

    rows = []
    for boot in range(1, len(journey.ACTIONS) + 1):
        cid = evidence.case_id(version, f'sdk.hosts.route.{boot}')
        rows.append(dict(case_id=cid, boot=boot, initial_sha256=journey.initial_hash(boot),
                         node=receipt(cid, True), rust=receipt(cid, False)))
    return rows


def directory_boundary(version, local):
    """Bind each empty list to the actual declaration on its own connection."""
    rows = local.get('host_directory')
    if evidence.DIGEST(rows) != evidence.DIGEST(expected_directory(version)):
        raise ValueError('missing or changed host directory receipts')
    greetings = [r for r in local['results'] if 'features' in r['node'] or 'features' in r['rust']]
    enabled = dict(type='boolean', sha256=evidence.DIGEST(True))
    for row, greeting in zip(rows, greetings, strict=True):
        boot = row['boot']
        if (greeting['case_id'] != evidence.case_id(version, f'session.{boot}.features')
                or greeting['action'] != 'connect' or type(greeting['boot']) is not int or greeting['boot'] != boot
                or greeting.get('initial_sha256') != row['initial_sha256']
                or any(greeting[side].get('features', {}).get(layer, {}).get(feature) != enabled
                       for side in ('node', 'rust') for layer in ('wire', 'sdk')
                       for feature in ('connectedHosts', 'hostMultiplexing'))):
            raise ValueError('host directory detached from greeting')
    ids = [r['case_id'] for r in rows]
    return dict(case_ids=ids, positive=ids, different=[], boundary=True, witness=False)


def physical_link_boundary(version, local):
    rows = local.get('host_multiplexing')
    if evidence.DIGEST(rows) != evidence.DIGEST(expected_multiplexing(version)):
        raise ValueError('missing or changed host multiplexing receipts')
    ids = [row['case_id'] for row in rows]
    different = [row['case_id'] for row in rows if evidence.delta(row['node'], row['rust'])]
    return dict(case_ids=ids, positive=[], different=different, boundary=True, witness=False)


def multiplexing_boundary(version, local):
    # Keep separate case sets: a physical channel alone cannot prove routing.
    physical = physical_link_boundary(version, local)
    return dict(physical, registered=host_routes.review(version, local.get('host_routes')))


def declarations(version, results, checks):
    expected = {evidence.case_id(version, f'session.{boot}.features'): boot
                for boot in range(1, len(journey.ACTIONS) + 1)}
    observed = [r for r in results if r['case_id'] in expected or any('features' in r[s] for s in ('node','rust'))]
    if [r['case_id'] for r in observed] != list(expected):
        raise ValueError('incomplete or reordered feature observations')
    report = {k:{} for k in ('without_action','node_only','rust_only','changed','layer_drift','witnessed')}
    enabled = dict(type='boolean', sha256=evidence.DIGEST(True))
    for row in observed:
        if (row['action'] != 'connect' or type(row['boot']) is not int or row['boot'] != expected[row['case_id']]
                or any(set(row[peer].get('features', {})) != {'wire','sdk'} for peer in ('node','rust'))):
            raise ValueError('wrong feature declaration')
        left, right = (row[peer]['features'] for peer in ('node','rust'))
        inconsistent = set(evidence.delta(left['wire'], left['sdk'])) | set(evidence.delta(right['wire'], right['sdk']))
        report['layer_drift'][row['case_id']] = sorted(inconsistent)
        for layer in ('wire','sdk'):
            name = f"{row['boot']}.{layer}"
            node, rust = left[layer], right[layer]
            if not node or not rust:
                raise ValueError('empty capability declarations')
            report['node_only'][name] = sorted(node.keys() - rust.keys())
            report['rust_only'][name] = sorted(rust.keys() - node.keys())
            report['changed'][name] = sorted((node.keys() & rust.keys()).intersection(evidence.delta(node, rust)))
            # A successful, typed action on a separate fixture only supports its
            # named scope. It cannot reconcile a version or wire/SDK mismatch.
            witnessed = {feature for feature, check in checks.items() if check['witness'] is True
                         and feature not in inconsistent and node.get(feature) == rust.get(feature) == enabled}
            report['witnessed'][name] = sorted(witnessed)
            report['without_action'][name] = evidence.unproven(node, rust, witnessed)
    return report


def host_source_differences(version, dual):
    rows = host_history.checked_rows(version, dual)
    return dict(output=[r['case_id'] for r in rows if r['kind'] == 'positive' and 'stdout_sha256' in r['differences']],
                disk=[r['case_id'] for r in rows if 'disk_sha256' in r['differences']])


def review(version, local, dual):
    if dual['upstream_version'] != version or len(dual['results']) != dual['case_count']:
        raise ValueError('wrong capability execution set')
    checks = actions(version, dual['results'])
    checks['connectedHosts'] = directory_boundary(version, local)
    checks['hostMultiplexing'] = multiplexing_boundary(version, local)
    return dict(actions=checks, host_source_differences=host_source_differences(version, dual),
                **declarations(version, local['results'], checks))
