"""Bind local observations to the two boots and preserve order, types and errors."""
from . import aliases, journey, root_probe
from .profiles import VERSION, LEGACY_VERSION, catalog
from .inventory import put

DIGEST = catalog.digest
METHODS = {
    'paused': 'scheduleList', 'retry': 'scheduleList', 'reopen': 'scheduleList',
    'config': 'getDaemonConfig', 'providers': 'listAvailableProviders',
    'plugins': 'listPlugins', 'speech': 'listLocalSpeechModels',
}


def delta(a, b):
    return sorted(k for k in a.keys() | b.keys() if k not in a or k not in b or DIGEST(a[k]) != DIGEST(b[k]))


def unproven(node, rust, witnessed):
    # A matching advertised bit by itself never proves the advertised action.
    disabled = dict(type='boolean', sha256=DIGEST(False))
    return sorted(k for k, declaration in rust.items() if declaration != disabled and
                  (k not in witnessed or declaration != node.get(k)))


def case_id(version, name):
    tag = {VERSION: 'v021', LEGACY_VERSION: 'v0182'}[version]
    return 'rp13l.extensions.' + name + '.' + tag + '.r1'


def disk_unchanged(side):
    disk = side.get('disk')
    if not isinstance(disk, dict) or set(disk) != {'config.json', 'rp13l-paused.json', 'index.html'}:
        raise ValueError('incomplete disk observation')
    for checks in disk.values():
        if (not isinstance(checks, dict) or set(checks) != {'exact', 'private', 'untouched'}
                or any(type(value) is not bool for value in checks.values())):
            raise ValueError('invalid disk checks')
    clean = all(all(checks.values()) for checks in disk.values())
    if side.get('unchanged') is not clean:
        raise ValueError('inconsistent disk observation')
    return clean


def local(version, observations):
    """A local counterexample is an observation, never an implicit waiver."""
    from .placements import pair_success

    rows, keys = [], set()

    def add(name, action, left, right, *, boot=0, positive=True):
        cid = case_id(version, name)
        if cid in keys:
            raise ValueError('duplicate local case')
        keys.add(cid)
        initial = journey.initial_hash(boot) if boot else DIGEST('empty private home')
        row = dict(case_id=cid, boot=boot, step=len(rows)+1, initial_sha256=initial,
                   action=action, node=left, rust=right, differences=delta(left, right),
                   expected='exact Node result, type, error, order and side effects',
                   success_witness=positive, cleanup='private process group and temporary home')
        rows.append(row)

    root = observations['root']
    root_probe.compare(root['node']['names'], root['rust']['names'])  # Also rejects duplicate and empty registries.
    add('cli.root.help', ['--help'], root['node'], root['rust'])
    args = aliases.arguments()
    if list(observations['aliases']) != list(args):
        raise ValueError('missing or extra spelling probe')
    for name, argv in args.items():
        item = observations['aliases'][name]
        if item['args'] != argv or item['case_sha256'] != DIGEST(argv):
            raise ValueError('unreviewed parser input')
        for label, cmd, node, rust in zip(('alias', 'control'), argv, item['node'], item['rust'], strict=True):
            add('cli.' + name + '.' + label, cmd, node, rust,
                positive=pair_success(node, rust))
    for boot, (actions, left, right) in enumerate(zip(journey.ACTIONS, observations['node'],
                                                      observations['rust'], strict=True), 1):
        for side in [left, right]:
            if (tuple(r['name'] for r in side['rows']) != actions or tuple(side['pages']) != journey.PAGES
                    or side['initial_sha256'] != journey.initial_hash(boot)
                    or not side['features']['wire'] or not side['features']['sdk'] or not side['greeting']):
                raise ValueError('wrong initial state or incomplete boot')
        for path in journey.PAGES:
            a, b = left['pages'][path], right['pages'][path]
            add(f'http.{boot}.' + (path.strip('/').replace('/', '.') or 'index'), ['GET', path], a, b,
                boot=boot, positive=all(x.get('status') == 200 for x in (a, b)))
        for label in ('greeting', 'features'):
            add(f'session.{boot}.' + label, 'connect', {label: left[label]}, {label: right[label]}, boot=boot)
        for a, b in zip(left['rows'], right['rows'], strict=True):
            name = a['name']
            if name in ('paused', 'retry', 'reopen') and (
                    a['ok'] is not True or type(a['count']) is not int or a['count'] != 1):
                raise ValueError('reference did not return the seeded record')
            if any(not x['sequence'] or not x['digest'] or not x.get('members') for x in (a,b)):
                raise ValueError('missing trace')
            suffix = '.' + str(boot) if boot > 1 and name in ('config','providers') else ''
            add('sdk.' + name + suffix, METHODS[name], a, b, boot=boot,
                positive=all(x['ok'] is True and x['correlated'] is True for x in (a, b)))
        clean_left, clean_right = disk_unchanged(left), disk_unchanged(right)
        add(f'disk.{boot}', 'stop and compare files', left['disk'], right['disk'], boot=boot,
            positive=clean_left and clean_right)
    return rows


def host_directory(observations):
    """Keep the SDK receipts separate from the original local observation inventory."""
    rows = []
    for boot, (node, rust) in enumerate(zip(observations['node'], observations['rust'], strict=True), 1):
        if node['initial_sha256'] != rust['initial_sha256'] or any(
                not isinstance(side.get('host_directory'), dict) for side in (node, rust)):
            raise ValueError('missing host directory or different initial state')
        rows.append(dict(case_id=node['host_directory'].get('case_id'), boot=boot,
                         initial_sha256=node['initial_sha256'],
                         node=node['host_directory'], rust=rust['host_directory']))
    return rows


def host_multiplexing(version, observations):
    """Bind the physical link, routed refusal and close receipt to each boot."""
    rows = []
    for boot, (node, rust) in enumerate(zip(observations['node'], observations['rust'], strict=True), 1):
        expected = case_id(version, f'sdk.hosts.route.{boot}')
        if (node['initial_sha256'] != rust['initial_sha256']
                or not isinstance(node.get('host_multiplexing'), dict)
                or not isinstance(rust.get('host_multiplexing'), dict)
                or node['host_multiplexing'].get('case_id') != expected
                or rust['host_multiplexing'].get('case_id') != expected):
            raise ValueError('missing or cross-version host multiplexing receipt')
        rows.append(dict(case_id=expected, boot=boot, initial_sha256=node['initial_sha256'],
                         node=node['host_multiplexing'], rust=rust['host_multiplexing']))
    return rows


def observed(rows, side):
    """The SDK may discard wire members, so both projections must be frozen."""
    result = {}
    for row in rows:
        key = row['case_id'].split('.extensions.')[1].rsplit('.', 2)[0]
        data = row[side]
        put(result, 'observation', key, DIGEST(data))
        if 'features' in data or key.split('.')[:2] == ['sdk','config']:
            surface = 'capability' if 'features' in data else 'config-value'
            for source in ('sdk','wire'):
                for name, value in data.get('features', data)[source].items():
                    put(result, surface, str(row['boot']) + '.' + source + ':' + name, value)
        if 'sequence' in data:
            put(result, 'sequence', key, data['sequence'])
            for path, kind in data['members'].items():
                put(result, 'member', key + ':' + path, kind)
        if key.split('.')[:2] == ['sdk','providers']:
            for position, provider in enumerate(data['ids']):
                put(result, 'advertised-provider', str(row['boot']) + ':' + provider, position)
            for layer in ('sdk','wire'):
                for name, available in data['availability'][layer]:
                    put(result, 'availability', str(row['boot']) + '.' + layer + ':' + name, available)
    return result


def history_links(rows):
    """Bind old WS exclusions to actual Node sends and raw replies in this run."""
    linked = {}
    for row in rows:
        for label in row['node'].get('sequence', ()):
            side, tag = label.split(':', 1)
            if side in ('in', 'raw'):
                cases = linked.setdefault('ws:' + tag, [])
                if row['case_id'] not in cases:
                    cases.append(row['case_id'])
    return linked
