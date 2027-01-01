"""Versioned controls for hidden Node options registered as Rust aliases."""
from . import action_peer as peer, evidence
from .profiles import catalog
from prompt_file import check_version


def arguments(name, path, variant):
    args = ['--home', './home', *path.split('.')]
    if path == 'onboard':
        values = ','.join(peer.HOSTS)
        hosts = ['--allowed-hosts' if variant == 'alias' else '--hostnames', values]
        if variant == 'both':
            hosts.extend(['--allowed-hosts', 'other.test'])
        return [*args, *hosts, '--no-relay', '--no-mcp', '--voice', 'disable', '--json', '--timeout', '5']
    title = ['--name' if name == 'name' and variant == 'alias' else '--title', '甲']
    if variant == 'both':
        title.extend(['--name', '乙'])
    flag = '--no-wait'
    if variant == 'short':
        flag = '-d'
    elif name != 'name' and variant == 'alias':
        flag = '--' + name
    return [*args, '  甲  ', '--provider', 'pi', '--workspace', 'w-one', *title, '--label', 'key=a=b',
            flag, '--json']


def journeys(version):
    for name in ('name', 'background', 'detach', 'allowed-hosts'):
        for path in (('onboard',) if name == 'allowed-hosts' else ('run', 'agent.run')):
            options = {'background':['short'], 'name':['both'], 'allowed-hosts':['both']}
            for variant in ('alias', 'control', *options.get(name, [])):
                args = arguments(name, path, variant)
                prefix = f'action.{path}.{name}.{variant}.'
                steps = ('first','refused','retry') if variant in ('alias','control') else ('boundary',)
                yield [dict(case_id=evidence.case_id(version, prefix + step), name=name, path=path,
                            variant=variant, step=step, args=args) for step in steps]


def cases(version):
    return [case for batch in journeys(version) for case in batch]


def case_ids(version):
    return [case['case_id'] for case in cases(version)]


def execute(version, profile, cli):
    node, base = profile['oracle']
    check_version(base, version != evidence.VERSION)
    rows = []
    for batch in journeys(version):
        left = peer.execute([node, base / 'cli/bin/paseo'], version, 'node', batch)
        right = peer.execute([cli], version, 'rust', batch)
        for case, a, b in zip(batch, left, right, strict=True):
            rows.append(dict(case, node=a, rust=b, differences=evidence.delta(a, b)))
    return rows


# Byte contracts for multiline CLI output and complete config documents, after
# only the validated instance, request, path and listener substitutions.
EMPTY = peer.fingerprint(b'')
CONFLICT = {
    'run': 'c612dbc59498c1294a010fc0494937a7151cb0c2de766a50207ae4491f322fbd',
    'agent.run': '5b75a425afb08c457ca7f39f589cc75da6c6dcbf753ea8e0922bdc99314214d2',
}
ONBOARD = {
    ('node', False): ('43f76c68f44bd5f77f5233c688d53200ff5a15d13e6758815cae1cff47ee0cbe', EMPTY),
    ('rust', False): ('055aee455dec80326f313bcd00eba67c41d76f72b34adbadc1e3de7c1061103d', EMPTY),
    ('node', True): ('aaae4c762ef2aae13522c453e97afd417619218af1d710e14bb2c0e1d1d62df8',
                     '8e6d0eaf2ab53a31cf804504d04f70a55a3a1de73ea39e25e1d8e1d73f522133'),
    ('rust', True): (EMPTY, 'e491d7c2e21450115a00d51c0f52aa4d0bda9370156a114488659f46d1cef300'),
}
CONFIG = {
    'node': '0c4dd60900cfdec0b5d75adb0d7b428d0cfc18f9e8b2925ce7209e5521075925',
    'rust': '5e9dfe705f25e953efd7374fe9546b15587e2d9d33f6398c80d6db472c306e7a',
    'combined': '3cc2e1e6c0d9fff7ab9e2a6b09a686b2942d836870f5f69c2a2e70a2b0c935cb',
}


def run_streams(case, node, refused):
    stderr = b''
    if node:
        if case['name'] == 'background' and case['variant'] in ('alias', 'short'):
            stderr += b'Warning: --background (-d) is deprecated. Use --no-wait instead.\n'
        stderr += b'Using workspace w-one\n'
    if refused:
        stdout = b''
        error = dict(code='action_refused', message='Fixture refused')
        if node:
            error = dict(name='DaemonRpcError', requestId='$request-2', requestType=peer.CREATE,
                         code='action_refused', serverId='rp13l-server', userMessage='Fixture refused',
                         message='Fixture refused requestType=agent.create.request code=action_refused')
        stderr += peer.encode(dict(error=error))
    else:
        stdout = peer.encode(dict(agentId=peer.AGENT['id'], status='running', provider='pi',
                                  cwd='/fixture', title='甲'))
    return peer.fingerprint(stdout), peer.fingerprint(stderr)


def expected(version, case, side):
    """Reconstruct the two reviewed outcomes separately. Neither is a waiver."""
    node = side == 'node'
    refused = case['step'] == 'refused'
    first = case['step'] in ('first', 'boundary')
    code = int(refused)
    trace = peer.contract(version, case, side)
    before = after = dict(sha256=peer.fingerprint(peer.encode(peer.initial('$listen'))), hostnames='$absent')
    change = 'same'
    if case['path'] == 'onboard':
        out, err = ONBOARD[side, refused]
        combined = not node and case['variant'] == 'both'
        hosts = [*peer.HOSTS, 'other.test'] if combined else peer.HOSTS
        after = dict(sha256=CONFIG['combined' if combined else side], hostnames=hosts)
        if not first:
            before = after
        if node or first:
            change = 'replaced'
    elif not node and case['variant'] == 'both':
        code, trace, out, err = 2, [], EMPTY, CONFLICT[case['path']]
    else:
        out, err = run_streams(case, node, refused)
    return dict(exit=code, stdout=out, stderr=err, trace=trace,
                client_before='private' if node and not first else 'absent',
                client_after='private' if node else 'absent', client_change='created' if node and first else 'same',
                config_before=before, config_after=after, config_change=change)


def summary(version, rows):
    if not isinstance(rows, list):
        raise ValueError('missing paired alias actions')
    results, controls = {}, {}
    for case, row in zip(cases(version), rows, strict=True):
        cid, name = case['case_id'], case['name']
        node, rust = (expected(version, case, side) for side in ('node', 'rust'))
        delta = evidence.delta(node, rust)
        if catalog.digest(dict(case, node=node, rust=rust, differences=delta)) != catalog.digest(row):
            raise ValueError('unknown or incomplete alias action: ' + cid)
        item = results.setdefault(name, dict(independent=[], action_cases=[], action_differences=[],
                                             action_success=[], action_controls=[]))
        item['action_cases'].append(cid)
        if delta:
            item['action_differences'].append(cid)
        if case['variant'] == 'alias':
            item['independent'].append(cid)
        if not node['exit'] and not rust['exit'] and node['trace'] and rust['trace']:
            item['action_success'].append(cid)
        key = name, case['path'], case['step']
        if case['variant'] == 'alias':
            controls[key] = row
        elif case['variant'] == 'control':
            alias = controls.pop(key)
            item['action_controls'].append(dict(alias=alias['case_id'], control=cid,
                node=evidence.delta(alias['node'], node), rust=evidence.delta(alias['rust'], rust)))
    if controls or any(not item['action_success'] for item in results.values()):
        raise ValueError('missing spelling control or action')
    return results


def registrations(version, entries, name):
    from .ledger import registration_id
    index = {r['case_id']:r for r in entries}
    paths = ('onboard',) if name == 'allowed-hosts' else ('run', 'agent.run')
    target = {'name':'title', 'allowed-hosts':'hostnames'}.get(name, 'no-wait')
    links = {}
    for path in paths:
        flag = path + ':--' + name
        node = registration_id(version, 'option', flag)
        rust = registration_id(version, 'alias', flag)
        control = registration_id(version, 'option', path + ':--' + target)
        short = 'd' if name == 'background' else None
        if (index[node]['node_sha256'] != catalog.digest([short, True])
                or index[rust]['rust_sha256'] != catalog.digest(target)
                or index[control]['node_sha256'] != catalog.digest([None, False])
                or index[control]['rust_sha256'] != catalog.digest(['d' if target == 'no-wait' else None, False])):
            raise ValueError('unbound Node hidden option or Rust alias')
        links[path] = dict(node=node, rust=rust, control=control)
    return links


def verify_links(version, static, rows):
    for name, item in summary(version, rows).items():
        candidate = static['review']['candidates'][name]
        links = registrations(version, static['entries'], name)
        if (any(candidate.get(k) != v for k,v in item.items()) or candidate.get('action_registrations') != links
                or 'regression_gap' in candidate):
            raise ValueError('detached alias action: ' + name)
        for group, key in (('compatibility_cases','action_cases'), ('incompatible','action_differences')):
            ids = [cid for cid in candidate[group] if cid.startswith('rp13l.extensions.action.')]
            if ids != item[key]:
                raise ValueError('detached alias differences: ' + name)
