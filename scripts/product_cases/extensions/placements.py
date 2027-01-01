"""Check each propagated Rust alias and Node command alias against its own control."""
import hashlib

from . import aliases, evidence, ledger
from .node_batch import admitted_node
from .profiles import VERSION, LEGACY_VERSION, catalog

# Inputs are explicit. Never turn a newly discovered command into a subprocess.
ORIGINAL_PATHS = tuple(('agent agent.archive agent.import agent.inspect agent.logs agent.ls agent.run agent.send agent.stop '
               'archive daemon daemon-serve daemon.restart daemon.set-password daemon.start daemon.status daemon.stop '
               'doctor host host.add host.disable host.enable host.inspect host.ls host.rm host.update import inspect '
               'logs ls onboard project project.create project.delete project.ls run send status stop workspace '
               'workspace.archive workspace.ls').split())
# Keep the incremental probes addressable independently of the original 170 pairs.
TERMINAL_PATHS = ('script', 'script.ls', 'script.start', 'script.stop', 'terminal', 'terminal.capture',
                  'terminal.create', 'terminal.kill', 'terminal.ls', 'terminal.send-keys')
PRIOR_PATHS = tuple(sorted((*ORIGINAL_PATHS, *TERMINAL_PATHS)))
PATHS = tuple(sorted((*PRIOR_PATHS, 'project.rename')))
EMPTY = hashlib.sha256(b'').hexdigest()
LEAF_HELP = frozenset((
    'ls import logs stop inspect archive status agent.ls agent.import agent.logs agent.stop agent.inspect '
    'agent.archive daemon.status daemon.stop project.ls project.delete workspace.ls'
).split())
REVIEWED = {
    VERSION: '39e007821141a4f65464d85d94c8559af8818860404256a9c84cbc65d3b3f747',
    LEGACY_VERSION: 'd8263cab49f9c889b5f634aeedab7a3e412016c218a6c594290c9c19943efda0',
}
BEFORE_ONBOARD = {
    VERSION: '29f1182f5a1fbd9df7b7d756e9067922bef9968c3f2ab73a86375a7060168795',
    LEGACY_VERSION: 'b3b65f46a3eebd22d758674f95aed4a0574aa579eb1de22873e2e6d06d0462ce',
}
BEFORE_PROJECT = {
    VERSION: '421b5e870e068114e8fe0d20263be69902677debb8602aae21e84d23b944c710',
    LEGACY_VERSION: '6c6bd9f0d0158e8868bbe78cac7ba793cba94c82994cbd7bc7c9a387306bcdc5',
}
BEFORE_LEAF_HELP = {
    VERSION: '7ce980ae044581532220b1149c13a7de40087183297b47457c9e57a7c6d6f76e',
    LEGACY_VERSION: '61a87b5d779333705406f9a0609082eac7f465d1124d13ea0aa5c82529b5031b',
}
BEFORE_HOST_HELP = {
    VERSION: 'e5fd808a43ba6bae81d39f24bd4ed7aae76f68c9bea5324994bd0e4fa9ca0e37',
    LEGACY_VERSION: '15005ce324bb9760e93a62eafaa2768b8e18925bf976f21ec108ff5ffb0391bc',
}


def expected():
    node = {('command-alias','plugin.add'):'plugin.install'}
    rust = {('alias','onboard:--allowed-hosts'):'hostnames'}
    for path in ('root', *PATHS):
        rust['alias',path + ':-V'] = 'version'
        rust['value-alias',path + ':--format:cli'] = 'table'
    for path in ('run','agent.run'):
        for name, target in [('name','title'), ('background','no-wait'), ('detach','no-wait')]:
            rust['alias',path + ':--' + name] = target
    return node, rust


def check(node, rust):
    # A command without propagated aliases would be invisible in the spelling table.
    paths = {name for kind, name in rust if kind == 'cli'}
    if paths != {'root', *PATHS}:
        raise ValueError('unreviewed Rust command paths for global aliases')
    if {path for path in paths if ('cli', path) not in node} != {'doctor', 'daemon-serve'}:
        raise ValueError('unexpected Rust-only command paths for global aliases')
    # Commander declares these controls at the root and top level. Clap also
    # propagates them to leaves. The alias target alone cannot establish either.
    for kind, suffix, value in (('option', ':--version', ['v', False]),
                                ('option', ':--format', ['o', False]),
                                ('default', ':--format', ['table'])):
        expected_value = ledger.digest(value)
        for path in sorted(paths):
            key = kind, path + suffix
            shared = '.' not in path and ('cli', path) in node
            if (ledger.digest(rust.get(key)) != expected_value or (key in node) != shared
                    or (shared and ledger.digest(node[key]) != expected_value)):
                raise ValueError(f'unreviewed alias control {kind}: {path}{suffix}')
    for source, target in zip((node,rust),expected(),strict=True):
        # Every parser probe ends in --help, including the plugin control.
        help_flags = {name: value for (kind, name), value in source.items()
                      if kind == 'option' and name.endswith(':--help')}
        required = {path + ':--help': ['h', False] for kind, path in source if kind == 'cli'}
        if ledger.digest(help_flags) != ledger.digest(required):
            raise ValueError('unreviewed help options for alias controls')
        # Version and help are explicit actions. Even a default of "false"
        # changes the registration, including when both peers acquire it.
        for kind, name in source:
            if kind == 'default' and name.endswith((':--version', ':--help')):
                raise ValueError('unexpected alias control default: ' + name)
        actual = {k:v for k,v in source.items() if k[0] in ('command-alias','alias','value-alias')}
        if actual != target:
            raise ValueError('missing, new or redirected CLI spelling')
    if (('cli', 'plugin') not in node or ('cli', 'plugin.install') not in node
            or ('cli', 'plugin.add') in node):
        raise ValueError('missing or ambiguous Node plugin alias target')


def _alias_pairs(paths):
    for name, flag, control in [('version-V','-V','-v'),('format-cli','--format=cli','--format=table')]:
        for path in paths:
            yield name, path + '.' + name, path.split('.'), flag, control


def _pairs(paths):
    yield from _alias_pairs(paths)
    yield 'cli:plugin.install', 'plugin.add', ['plugin'], 'add', 'install'


def pairs():
    yield from _pairs(PATHS)


def original_plan(version):
    yield from _plan(version, _pairs(ORIGINAL_PATHS))


def _plan(version, specs):
    for _, name, path, flag, control in specs:
        for variant, token in [('alias',flag),('control',control)]:
            yield evidence.case_id(version, f'placement.{name}.{variant}'), [*path,token,'--help']


def plan(version):
    yield from _plan(version, pairs())


def terminal_plan(version):
    yield from _plan(version, _alias_pairs(TERMINAL_PATHS))


def selector_plan(version):
    """Complete argv for help-only diagnostics. These are separate from alias evidence."""
    home = ['--home', './home']
    for group in ('script', 'terminal'):
        command = [group, 'ls']
        for name, prefix in (('root-leaf', [*home, *command]),
                             ('leaves', [*command, *home]),
                             ('duplicate-home', [*home, *command, *home])):
            for step, target in (('same', './home'), ('different', './other'), ('retry', './home')):
                cid = evidence.case_id(version, f'help.{group}.ls.{name}.{step}')
                yield cid, [*prefix, '--home', target, '--help']


def execute(version, profile, cli):
    launcher, base = profile['oracle']
    rows = []
    # Queue once outside the per-command deadline. Each side still gets a fresh home.
    with admitted_node(launcher) as node:
        for cid, args in plan(version):
            left = aliases.observe([node, base / 'cli/bin/paseo'], args)
            right = aliases.observe([cli], args)
            rows.append(dict(case_id=cid, args=args, node=left, rust=right, differences=evidence.delta(left, right)))
    return rows


def replay_parser(version, rows, cli, paths, expected, *, inventory=PRIOR_PATHS):
    """Replay the previous public inventory using the actual offline parser."""
    historical = []
    for (cid, args), row in zip(_plan(version, _pairs(inventory)), rows, strict=True):
        if row['case_id'] != cid or row['args'] != args:
            raise ValueError('misassigned historical placement')
        if '.'.join(args[:-2]) in paths:
            offline = aliases.observe_argv([cli], ['--home', './home', *args], clap_help=True)
            if args[-2] in ('--format=cli', '--format=table'):
                public = row['rust']
                if (not success(public) or not success(offline) or public['stdout'] == offline['stdout']
                        or dict(offline, stdout=public['stdout']) != public):
                    raise ValueError('help changed more than its presentation')
                if paths == LEAF_HELP or paths == {'onboard'}:
                    ledger.verify(row['node'], public)
            else:
                ledger.verify(offline, row['rust'])
            row = dict(row, rust=offline, differences=evidence.delta(row['node'], offline))
        historical.append(row)
    ledger.verify(expected[version], ledger.execution(historical)['evidence'])
    return historical


def replay_project_parser(version, rows, helper):
    # Re-run the former required path and group menu on the separate
    # registration helper. Neither current parser can supply these receipts.
    historical = []
    summary(version, rows)
    for row in rows:
        args = row['args']
        path = '.'.join(args[:-2])
        if path in ('project', 'project.create', 'project.rename'):
            if args[-2].startswith('--format='):
                ledger.verify(row['node'], row['rust'])
            if path == 'project.rename':
                continue
            prior = aliases.observe([helper, '--prior-project-help'], args)
            if args[-2].startswith('--format='):
                if not success(prior) or prior['stdout'] == row['rust']['stdout']:
                    raise ValueError('project help history missing')
                row = dict(row, rust=prior, differences=evidence.delta(row['node'], prior))
            else:
                ledger.verify(row['rust'], prior)
        historical.append(row)
    ledger.verify(BEFORE_PROJECT[version], ledger.execution(historical)['evidence'])
    return historical


def replay_host_parser(version, rows, cli):
    previous = replay_parser(version, rows, cli, LEAF_HELP, BEFORE_LEAF_HELP)
    hosts = {path for path in ORIGINAL_PATHS if path == 'host' or path.startswith('host.')}
    return replay_parser(version, previous, cli, hosts, BEFORE_HOST_HELP)


def success(item):
    if (not isinstance(item,dict) or item.keys() != {'exit','clean','stdout','stderr'}
            or type(item['clean']) is not bool
            or not all(ledger.fingerprint(item[key]) for key in ('stdout','stderr'))):
        raise ValueError('invalid placement observation')
    aliases.check_exit(item['exit'])
    return item['clean'] and item['exit'] == 0 and item['stdout'] != EMPTY and item['stderr'] == EMPTY


def pair_success(node, rust):
    # An expected Node refusal must not short-circuit validation of the Rust receipt.
    left, right = success(node), success(rust)
    return left and right


def summary(version, rows):
    different, unproven, controls = [], [], []
    for (cid,args), row in zip(plan(version),rows,strict=True):
        if (not isinstance(row, dict) or row.keys() != {'case_id','args','node','rust','differences'}
                or row['case_id'] != cid or row['args'] != args):
            raise ValueError('misassigned placement: ' + cid)
        if not pair_success(row['node'], row['rust']):
            unproven.append(cid)
        if row['differences'] != evidence.delta(row['node'], row['rust']):
            raise ValueError('misassigned placement: ' + cid)
        if row['differences']:
            different.append(cid)
    for (owner,_,_,_,_), a,b in zip(pairs(),rows[::2],rows[1::2],strict=True):
        controls.append(dict(owner=owner, alias=a['case_id'], control=b['case_id'],
                             node=evidence.delta(a['node'],b['node']),rust=evidence.delta(a['rust'],b['rust'])))
    return dict(execution=ledger.execution(rows),different=different,unproven=unproven,controls=controls)


def checked_summary(version, table):
    if (not isinstance(table, dict) or set(table) != {'results', 'summary'}
            or not isinstance(table['results'], list)):
        raise ValueError('unexpected placement table')
    result = summary(version, table['results'])
    ledger.verify(result, table['summary'])
    return result


def verify(version, result):
    ids = [cid for cid,_ in plan(version)]
    ledger.verify(dict(count=len(ids),order=catalog.digest(ids),evidence=REVIEWED[version]),result['execution'])


def _links(static, result):
    targets = {key:static['review']['candidates'][key] for key in ('version-V','format-cli')}
    plugin, = [item for item in static['history'] if item['old_id'] == 'cli:plugin.install']
    targets['cli:plugin.install'] = plugin
    if plugin['upstream'] != 'cli:plugin.install' or plugin['review'] != 'management':
        raise ValueError('wrong Node command alias target')
    for name, row in targets.items():
        cases = [pair[key] for pair in result['controls'] if pair['owner'] == name for key in ('alias','control')]
        if len(cases) != (2 if row is plugin else 2*len(PATHS)) or len(cases) != len(set(cases)):
            raise ValueError('incomplete placement links')
        yield row, row is not plugin, dict(
            placement_cases=cases,
            placement_differences=[cid for cid in cases if cid in result['different']],
            placement_unproven=[cid for cid in cases if cid in result['unproven']])


def attach(static, result):
    """Keep parser-only evidence separate from extension and plugin actions."""
    for row, candidate, links in _links(static, result):
        row.update(links)
        if candidate:
            row['compatibility_cases'].extend(row['placement_cases'])
            row['incompatible'].extend(row['placement_differences'])


def verify_links(static, result):
    """Check every use of a placement ID, including uses outside its own candidate."""
    expected = {id(row): links for row, _, links in _links(static, result)}
    fields = {'placement_cases', 'placement_differences', 'placement_unproven'}
    for row in [*static['review']['candidates'].values(), *static['history']]:
        links = expected.get(id(row), {})
        if {key: row[key] for key in fields.intersection(row)} != links:
            raise ValueError('detached placement links')
        for field in ('compatibility_cases', 'incompatible', 'parser_cases', 'independent',
                      'control_cases', 'action_cases', 'action_success', 'action_differences', 'case_ids'):
            wanted = []
            if 'old_id' not in row and field in ('compatibility_cases', 'incompatible'):
                key = 'placement_cases' if field == 'compatibility_cases' else 'placement_differences'
                wanted = links.get(key, [])
            ids = row.get(field, [])
            actual = [cid for cid in ids if cid.startswith('rp13l.extensions.placement.')]
            # attach() appends one contiguous block after the parser and action evidence.
            if actual != wanted or (wanted and ids[-len(wanted):] != wanted):
                raise ValueError('misassigned placement evidence')
