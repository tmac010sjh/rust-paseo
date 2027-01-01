"""Independent registration and source evidence. Names never authorize execution."""
from collections import defaultdict
import json
from pathlib import Path
import re
import tempfile
import subprocess

from .node_batch import admitted_node
from .profiles import HERE, ROOT, catalog, file_hash, read
from .reverse import _index
from .build import HELPER, queued
from oracle import isolated_env
from scripts.wire_catalog.catalog import Graph, SCHEMA, value_types, variants

CRATES = ROOT / 'crates'
DAEMON = CRATES / 'paseo-daemon/src'
CLI = CRATES / 'paseo-cli/src'
ENV_NAME = r'((?:RUST_)?PASEO_[A-Z0-9_]+)'


def discover():
    with queued(HELPER) as (binary, identity):
        return json.loads(subprocess.check_output([binary], env={}, timeout=10)), identity


def put(index, surface, name, value):
    if not name or (surface, name) in index:
        raise ValueError('empty or duplicate registration: ' + surface)
    index[surface, name] = value


def registration(data):
    result = {}
    for item in data['commands']:
        name = catalog.key(item['path'])
        put(result, 'cli', name, [item['hidden'], item['aliases'], item['help_command']])
        for alias in item['aliases']:
            put(result, 'command-alias', catalog.key([*item['path'][:-1], alias]), name)
        pos = 0
        for arg in item['arguments']:
            if not arg['long'] and not arg['short']:
                put(result, 'positional', name + ':' + str(pos), arg['id'])
                pos += 1
                continue
            flag = name + ':' + ('--' + arg['long'] if arg['long'] else '-' + arg['short'])
            put(result, 'option', flag, [arg['short'], arg['hidden']])
            if arg['defaults']:
                put(result, 'default', flag, arg['defaults'])
            for key, prefix in [('aliases', '--'), ('short_aliases', '-')]:
                for alias in arg[key]:
                    put(result, 'alias', name + ':' + prefix + alias, arg['long'] or arg['short'])
            for value in arg['values']:
                for alias in value['names'][1:]:
                    put(result, 'value-alias', flag + ':' + alias, value['names'][0])
    for name, signature in data['client']:
        put(result, 'api', 'rust:paseo_cli.client.' + name, signature)
    for kind, name, signature in data['sdk']:
        put(result, 'sdk-' + kind, name, signature)
    # Preserve full arity, action, hidden attributes, propagation and type details
    # separately from the comparable name/default projections.
    put(result, 'registration', 'clap', catalog.digest(data['commands']))
    return result


def literals(text):
    """Conservative Rust handler/emitter leads, separate from wire registration.

    Match slash names as well as dots, underscores and hyphens. In particular,
    never require a request/response suffix or a pre-existing Node / Rust tag.
    """
    result = {}
    name = r'"([a-zA-Z0-9_./-]+)"'
    for block in re.finditer(r'(' + name + r'(?:\s*[|]\s*' + name + r')*)\s*=>', text):
        for tag in re.findall(name, block[1]):
            result['route', tag] = True
    constants = defaultdict(set)
    for key, tag in re.findall(r'\bconst\s+(\w+)\s*:\s*&str\s*=\s*' + name + r'\s*;', text):
        constants[key].add(tag)
    selector = r'(?:\["type"\]|\brequest_type\b|\bkind\b)'
    for tag in re.findall(selector + r'\s*==\s*' + name, text):
        result['route', tag] = True
    pattern = (r'matches!\s*\(\s*(?:\w+\["type"\](?:\.as_str\(\))?|kind|request_type)'
               r'\s*,\s*(?:Some\s*\()?([^)]*)\)')
    for block in re.findall(pattern, text):
        for tag in re.findall(name, block):
            result['route', tag] = True
        for key in re.findall(r'\b[A-Z][A-Z_0-9]*\b', block):
            for tag in constants.get(key, ()):
                result['route', tag] = True
    emitter = r'(?:\b(?:message|reply)\s*[(]|"type"\s*:)\s*'
    for tag in re.findall(emitter + name, text):
        result['emit', tag] = True
    # Resolve only a bare tag at the emission site. A file-wide scan cannot
    # decide which of two different bindings in nested modules is in scope.
    for key in re.findall(emitter + r'([A-Z_][A-Z_0-9]*)\s*(?=[,}])', text):
        if len(constants[key]) != 1:
            raise ValueError('unresolved or ambiguous event constant')
        tag, = constants[key]
        result['emit', tag] = True
    # Walk only literal result blocks of the first argument. Predicates can
    # contain request names, and an incomplete chain must not yield a partial list.
    arm = re.compile(r'if\b[^{};]+\{\s*' + name + r'\s*\}\s*else\b\s*')
    final = re.compile(r'\{\s*' + name + r'\s*\}\s*,')
    for call in re.finditer(r'\b(?:message|reply)\s*\(\s*(?=if\b)', text):
        pos = call.end()
        while branch := arm.match(text, pos):
            result['emit', branch[1]] = True
            pos = branch.end()
        if not (last := final.match(text, pos)):
            raise ValueError('unreviewed conditional reply')
        result['emit', last[1]] = True
    return result


def host_literals(text):
    """Classify literal host traffic by the sending code, not a tag suffix.

    The manager also acts as a client of another daemon. Its WS frames and
    the requests carried inside session envelopes are distinct inputs there.
    Retain reply() calls even when they reuse a downstream tag.
    """
    result = {}
    method = (r'^( *)(?:pub\(crate\) )?(?:async )?fn '
              r'(channel_request|connect|outbound|run)\(.*?^\1\}')
    seen = set()

    def classify(match):
        name, body = match[2], match[0]
        if name in seen:
            raise ValueError('ambiguous host channel method')
        seen.add(name)
        if name == 'channel_request':
            result.update({key: True for key in literals(body) if key[0] == 'route'})
            return body

        def outbound(field):
            # run() builds session requests and wraps them for write_json.
            # connect() and outbound() construct unwrapped control frames.
            layer = 'session' if name == 'run' and not field['envelope'] else 'ws'
            result['host-send', f'{layer}.in:{field[1]}'] = True
            return ''

        return re.sub(r'"type"\s*:\s*"([\w./-]+)"(?P<envelope>\s*,\s*"message"\s*:)?', outbound, body)

    remaining = re.sub(method, classify, text, flags=re.M | re.S)
    if seen != {'channel_request', 'connect', 'outbound', 'run'}:
        raise ValueError('missing host channel method')
    result.update({key: True for key in literals(remaining) if key[0] == 'emit'})
    return result


def shapes(base, ref):
    node = base[ref]
    if node['kind'] == 'object':
        return [sorted(name for name, _ in node['fields'])]
    if node['kind'] == 'union':
        return [shape for child in node['options'] for shape in shapes(base, child)]
    if node['kind'] == 'intersection':
        return [sorted(set(a) | set(b)) for a in shapes(base, node['left']) for b in shapes(base, node['right'])]
    raise ValueError('unreviewed Rust payload shape')


def production_source(text):
    # A rustfmt top-level test module ends at the unindented brace. Match
    # single-line modules separately so they cannot swallow the next item.
    return re.sub(r'^#\[cfg\(test\)\]\s*mod \w*tests\s*\{(?:[^\n]*\}[ \t]*$|.*?^\})',
                  '', text, flags=re.M | re.S)


def rust_env(text):
    return re.findall(r'\bvar(?:_os)?\(\s*"' + ENV_NAME + '"', production_source(text))


def check_default_constants():
    # The Default expressions retain the same spelling when these limits change.
    for path, name, expected in (
            (DAEMON / 'provider_runs.rs', 'PROVIDER_TOOL_IDLE_TIMEOUT', 'Duration = Duration::from_secs(450)'),
            (CRATES / 'paseo-storage/src/lib.rs', 'PROJECTED_TIMELINE_PAGE_BYTES', 'usize = 2 * 1024 * 1024')):
        source = production_source(path.read_text())
        declarations = re.findall(rf'^[ \t]*(?:pub(?:\([^)]+\))?\s+)?const\s+{name}\s*:\s*([^;]+);',
                                  source, re.M)
        if len(declarations) != 1 or ' '.join(declarations[0].split()) != expected:
            raise ValueError('unreviewed runtime default constant: ' + name)


def rust_sources():
    result = {}
    graph = Graph(SCHEMA, None)
    base = value_types(graph)
    for (direction, layer, tag), ref in variants(graph).items():
        axis = 'in' if direction == 'client_to_daemon' else 'out'
        fields = sorted(name for name, _ in base[ref]['fields'])
        put(result, 'ws', f'{layer}.{axis}:{tag}', fields)
        if (layer, axis) == ('session', 'out'):
            put(result, 'payload', tag, shapes(base, dict(base[ref]['fields'])['payload']))
    # Type and nested-field drift may leave every top-level key unchanged.
    put(result, 'registration', 'schema', file_hash(SCHEMA))
    for path in sorted(DAEMON.rglob('*.rs')):
        if 'tests' in path.parts or path.stem.endswith(('tests', '_bench')):
            continue
        text = production_source(path.read_text())
        if path == DAEMON / 'hosts.rs':
            result.update(host_literals(text))
            continue
        for (kind, tag) in literals(text):
            if kind == 'route' and (path.stem.endswith('routes') or path.stem in (
                    'dispatch', 'provider_catalog', 'transport', 'server', 'session_context')
                    or path.parent.name == 'workspace_scripts'):
                result[kind, tag] = True
            if kind == 'emit' and 'mcp_gateway' not in str(path):
                result[kind, tag] = True
        if 'mcp_gateway' in str(path):
            for name in re.findall(r'Tool::new\(\s*"([a-zA-Z0-9_.-]+)"', text):
                put(result, 'mcp', name, True)
        if path == DAEMON / 'mcp_gateway/schedule_tools.rs':
            for name in re.findall(r'(?:\badd|^        )\(\s*"([a-zA-Z0-9_.-]+)",\s*"', text, re.M):
                put(result, 'mcp', name, True)
    for name in re.findall(r'"(/[a-zA-Z0-9_./-]+)"', (DAEMON / 'transport_http.rs').read_text()):
        result['http', name] = 'path'
    for name in re.findall(r'"(--[a-z-]+)"\s*=>', (DAEMON / 'main.rs').read_text()):
        put(result, 'daemon-flag', name, True)
    for name in re.findall(r'config((?:\["[A-Za-z]+"\])+)', (CLI / 'onboard.rs').read_text()):
        parts = name[2:-2].split('"]["')
        result['config', 'persisted:' + '.'.join(parts)] = True
    provider = (DAEMON / 'provider_catalog.rs').read_text()
    for name in json.loads(re.search(r'const PROVIDERS: [^=]+ = (\[.*?\]);', provider)[1]):
        put(result, 'provider', name, True)
    check_default_constants()
    for file, config in [('provider_runs', 'ProviderLaunchConfig'), ('transport', 'LocalTransportConfig')]:
        text = (DAEMON / (file + '.rs')).read_text()
        block = text.split('impl Default for ' + config + ' {', 1)[1].split('\n}', 1)[0]
        for key, value in re.findall(r'^            (\w+): (.*(?:\n +\..*)*),$', block, re.M):
            put(result, 'runtime-default', config + '.' + key, value)
    if result.get(('runtime-default', 'ProviderLaunchConfig.max_processes')) != '64':
        raise ValueError('unreviewed provider process limit')
    for base_dir in (CLI, DAEMON):
        for path in sorted(base_dir.rglob('*.rs')):
            if 'tests' in path.parts or path.stem.endswith(('tests', '_bench')):
                continue
            for var in rust_env(path.read_text()):
                result['env', var] = True
    return result


def check_node_control(path, flag, option):
    # The interned reference only identifies a long name. In particular,
    # plugin update consumes a version value instead of printing the CLI version.
    expected = dict(key=flag[2:], required=False, variadic=False, optional=False,
                    mandatory=False, negate=False, hidden=False, conflicts=[])
    if flag == '--format':
        expected.update(flags='-o, --format <format>', required=True, default='table')
    elif path == 'plugin.update':
        expected.update(flags='--version <version>', required=True)
    else:
        expected.update(flags='-v, --version')
    actual = {key: value for key, value in option.items() if key != 'description'}
    if catalog.digest(actual) != catalog.digest(expected):
        raise ValueError(f'unreviewed Commander alias control: {path}:{flag}')


def check_terminal_options(path, refs, options):
    # Commander interns declarations by long flag, including distinct workspace
    # placeholders for terminal and script. Check the actual use on each path.
    scope = {'--workspace': '--workspace <id>', '--cwd': '--cwd <path>'}
    scripts = {**scope, '--workspace': '--workspace <workspace-id>'}
    local = {
        'terminal.ls': {**scope, '--all': '--all'},
        'terminal.create': {**scope, '--name': '--name <name>'},
        'terminal.capture': {'--start': '--start <n>', '--end': '--end <n>',
                             '--scrollback': '-S, --scrollback', '--ansi': '--ansi'},
        'terminal.send-keys': {'--literal': '-l, --literal'},
        'script.ls': scripts, 'script.start': scripts, 'script.stop': scripts,
    }
    common = {'--host': '--host <host>', '--home': '--home <path>', '--json': '--json'}
    if path in ('terminal', 'script'):
        common.update({'--quiet': '-q, --quiet', '--no-color': '--no-color', '--no-headers': '--no-headers'})
    expected = {}
    for flag, flags in (common | local.get(path, {})).items():
        expected[flag] = dict(flags=flags, key=flag[2:].removeprefix('no-'), required='<' in flags, variadic=False,
                              optional=False, mandatory=False, negate=flag.startswith('--no-'), hidden=False,
                              conflicts=['cwd', 'workspace'] if flag == '--all' else [])
    # In both versions parseArg rejects conflicting duplicate target selectors.
    for flag in ('--host', '--home'):
        expected[flag]['parser'] = '14a1057ec6034c6757e53c4cf0f166a29683da793e0cfc5c8ed16570ac351162'
    for ref in refs:
        flag = ref.partition('#')[0]
        if flag in ('--version', '--format'):  # Checked by check_node_control.
            continue
        actual = {k: v for k, v in options[ref].items() if k != 'description'}
        if catalog.digest(actual) != catalog.digest(expected.pop(flag, None)):
            raise ValueError(f'unreviewed Commander option: {path}:{flag}')
    if expected:
        raise ValueError(f'missing Commander option: {path}:{next(iter(expected))}')


def check_terminal_inputs(path, command):
    # The positional inventory keeps the original names for comparison with
    # Clap. Check arity and parser behavior before that projection loses them.
    names = {
        'terminal': (), 'terminal.ls': (), 'terminal.create': (),
        'terminal.kill': ('terminal-id',), 'terminal.capture': ('terminal-id',),
        'terminal.send-keys': ('terminal-id', 'keys'),
        'script': (), 'script.ls': (), 'script.start': ('name',), 'script.stop': ('name',),
    }
    args = command.get('args')
    if path not in names or not isinstance(args, list) or not all(isinstance(a, dict) for a in args):
        raise ValueError('unreviewed Commander command or arguments: ' + path)
    expected = dict(action='.' in path, excess=True, unknown=False, positional=False, passThrough=False,
                    args=[dict(name=name, required=True, variadic=name == 'keys') for name in names[path]])
    actual = {key: command.get(key) for key in expected}
    actual['args'] = [{k: v for k, v in arg.items() if k != 'description'} for arg in args]
    if catalog.digest(actual) != catalog.digest(expected):
        raise ValueError('unreviewed Commander parser inputs: ' + path)


def node_cli(tree):
    result = {}
    for item in tree['commands']:
        name = catalog.key(item['path'])
        if name.partition('.')[0] in ('terminal', 'script'):
            check_terminal_inputs(name, item)
            check_terminal_options(name, item['options'], tree['options'])
        # Commander exports the help flag separately from ordinary options.
        # A renamed command or implicit action would be lost in a boolean.
        if (item.get('help') != '-h, --help'
                or ('helpCommand' in item and item['helpCommand'] != 'help')
                or 'defaultCommand' not in item or item['defaultCommand'] is not None):
            raise ValueError('unreviewed Commander help or default command: ' + name)
        put(result, 'cli', name, [item['hidden'], item['aliases'], 'helpCommand' in item])
        for alias in item['aliases']:
            put(result, 'command-alias', catalog.key([*item['path'][:-1], alias]), name)
        put(result, 'option', name + ':--help', ['h', False])
        for index, arg in enumerate(item['args']):
            put(result, 'positional', name + ':' + str(index), arg['name'])
        for ref in item['options']:
            opt = tree['options'][ref]
            long = ref.partition('#')[0]
            if long in ('--version', '--format'):
                check_node_control(name, long, opt)
            flag = name + ':' + long
            short = re.match('^-(.), ', opt['flags'])
            put(result, 'option', flag, [short[1] if short else None, opt['hidden']])
            if 'default' in opt:
                put(result, 'default', flag, [opt['default']])
    return result


def node_sources(profile):
    result = node_cli(profile['tree'])
    folder = profile['folder']
    with tempfile.TemporaryDirectory(prefix='rp13l-shapes-') as temp:
        home = Path(temp) / 'home'
        home.mkdir(mode=0o700)
        with admitted_node(profile['oracle'][0]) as node:
            data = subprocess.check_output([node, HERE / 'payloads.mjs', profile['runtime']],
                                           cwd=temp, env=isolated_env(home), timeout=30)
    for tag, shapes_ in json.loads(data):
        put(result, 'payload', tag, shapes_)
    for row in read(folder / 'ws-tree.json'):
        tag = row['type']
        put(result, 'ws', row['layer'] + ':' + tag, sorted(row['fields']))
        if row['layer'] == 'session.in':
            put(result, 'route', tag, True)
        if row['layer'] == 'session.out':
            put(result, 'emit', tag, True)
    if {tag for kind, tag in result if kind == 'payload'} != {tag for kind, tag in result if kind == 'emit'}:
        raise ValueError('unbound payload')
    for row in read(folder / 'api-tree.json'):
        put(result, 'api', row['id'], row['signatures'])
    for row in read(folder / 'config-tree.json'):
        put(result, 'config', row['surface'] + ':' + row['path'], True)
    server = profile['runtime'] / 'server/dist/server/server'
    client = (profile['runtime'] / 'client/dist/daemon-client-core.js').read_text()
    for tag in re.findall(r'\bsendJsonMessage\("([^"]+)"', client):
        result['host-send', 'ws.in:' + tag] = True
    for tag in re.findall(r'\btype:\s*"(hosts\.(?:link|route)\.[^"]+)"', client):
        result['host-send', 'session.in:' + tag] = True
    for source in (server, profile['oracle'][1] / 'cli/dist'):
        for path in source.rglob('*.js'):
            if 'test-utils' not in path.parts and not path.name.endswith('.test.js'):
                for name in re.findall(r'\benv(?:\.|\["|\[\x27)' + ENV_NAME, path.read_text()):
                    result['env', name] = True
    bootstrap = (server / 'bootstrap.js').read_text()
    for verb, path in re.findall(r'app[.](\w+)\("(/[^"\n]*)"', bootstrap):
        result.setdefault(('http', path), []).append(verb)
    for path in re.findall(r'const agentMcpRoute = "(.*?)"', bootstrap):
        put(result, 'http', path, re.findall(r'app[.](\w+)\(agentMcpRoute,', bootstrap))
    for path in (server / 'agent/tools').rglob('*.js'):
        for name in re.findall(r'registerTool\(\s*"([a-z_]+)"', path.read_text()):
            result['mcp', name] = True
    providers = (server / 'agent/provider-registry.js').read_text()
    factories = providers.split('const PROVIDER_CLIENT_FACTORIES = {')[1].split('\n};')[0]
    for name in re.findall(r'^    "?([a-z-]+)"?: \(', factories, re.M):
        put(result, 'provider', name, True)
    return result


def flatten(rows):
    return _index((kind, name, value) for (kind, name), value in rows.items())


def freeze(node, rust):
    left, right = flatten(node), flatten(rust)
    rows = defaultdict(lambda: defaultdict(list))
    for key in sorted(left.keys() | right.keys()):
        kind, name = key
        direction = ('rust_only' if key not in left else 'node_only' if key not in right
                     else 'changed' if left[key] != right[key] else 'shared')
        rows[kind][direction].append(name)
    # Include both values even for shared keys and previously known differences.
    for kind, groups in rows.items():
        groups['sha256'] = catalog.digest([[k, left.get(k), right.get(k)]
            for k in sorted(left.keys() | right.keys()) if k[0] == kind])
    return {k: dict(v) for k,v in rows.items()}


def verify(frozen, node, rust):
    actual = freeze(node, rust)
    changed = sorted(k for k in frozen.keys() | actual.keys() if frozen.get(k) != actual.get(k))
    if changed:
        raise ValueError('reverse inventory drift in ' + ', '.join(changed))
