"""Reverse checks: repository schema registration vs. live candidate parser.

A schema match is neither a handler match nor provenance for --binary.
"""
import json
import re
import sys

from oracle import CATALOG
from extensions import PROBES, check_probes, digest, extension_cases, invoke, sha
from extension_placements import check_placements, reviewed_placements, run_placements
from extension_worker import STEPS, check_worker, run_worker
from extension_doctor import NAMES, check_doctor, probe
from extension_remote import REMOTE, check_remote, probe_remote
import extension_lists
import extension_actions
import extension_daemon
import extension_restart

SCRIPTS = CATALOG.parents[1]


def wire_index():
    sys.path.insert(0, str(SCRIPTS))
    try:
        from wire_catalog.catalog import Graph, SCHEMA, variants
        entries = variants(Graph(SCHEMA, None))
    finally:
        sys.path.pop(0)
    return sorted(f'ws:{layer}.{"in" if direction == "client_to_daemon" else "out"}:{name}'
                  for direction, layer, name in entries)


# The public Commander help for these commands matches the pinned Node CLI.
# Only follow independently reviewed paths, never children parsed from help.
PUBLIC_GROUPS = {
    'terminal': ('ls', 'create', 'kill', 'capture', 'send-keys'),
    'script': ('ls', 'start', 'stop'),
}
PUBLIC_PATHS = set(PUBLIC_GROUPS) | {
    f'{group}.{leaf}' for group, leaves in PUBLIC_GROUPS.items() for leaf in leaves
}


def public_registration(path, output):
    args = path.split('.')
    lines = output.decode().splitlines()
    usage = [line[7:] for line in lines if line.startswith('Usage: ')]
    if len(usage) != 1 or not usage[0].startswith(' '.join(['paseo', *args]) + ' '):
        raise ValueError('invalid public command usage')
    flags = re.findall(r'^  (?:-., )?(--[a-z][a-z0-9-]*)\b', output.decode(), re.M)
    children = []
    if 'Commands:' in lines:
        for row in lines[lines.index('Commands:') + 1:]:
            child = re.fullmatch(r'  ([a-z][a-z0-9-]*)\s+.*', row)
            if not child:
                raise ValueError('invalid public subcommand')
            if child[1] != 'help':
                children.append(child[1])
    if '--help' not in flags or len(set(flags)) != len(flags) or tuple(children) != PUBLIC_GROUPS.get(path, ()):
        raise ValueError('incomplete public registration')
    return dict(children=children, flags=flags, usage=usage[0], help_sha256=sha(output))


def check_inherited(binary, args, help_bytes):
    # These inherited options are accepted after a leaf, but not advertised
    # in Node's public leaf help. Check parsing without dispatching an action.
    for flag in ('--format', '--no-color', '--no-headers', '--quiet', '--version'):
        value = '--format=json' if flag == '--format' else flag
        good = invoke(binary, [*args, value, '--help'])
        expected = b'0.21.0\n' if flag == '--version' else help_bytes
        bad = invoke(binary, [*args, flag + '=bad', '--help'])
        if (good.returncode or good.stderr or good.stdout != expected or
                bad.returncode != 2 or bad.stdout or flag.encode() not in bad.stderr or b"'bad'" not in bad.stderr):
            raise ValueError('inherited terminal or script option drift')


# Both released CLIs agree on these public screens. Retain
# the independent clap inventory for the extra post-command placements.
PUBLIC_HELP = {
    'onboard': '680e4e5e36af067c49eb67654f8b6d43a390bd91e65a7f491969cf9874c98579',
    'project': 'd3dea108d27839be11e2fc53f694956ca955db8d8872f408aab5e0efb1e9dc2a',
    'project.create': 'd28126431b6761ff53ca3a6e11fc75cad5d15e31e0c7c72facf16f067c69d963',
    'project.rename': 'eeae13dd9463dff930aef413b3f1a75e95ca1df440986c67bf3d65cd625507e3',
    'host': 'ed3af4275bc46bb9121e2030f502f5a2920250a0df51a3dd689119a9d08470ba',
    'host.ls': '33c2df171c67fddd4c71276e53f658caa8da27840c8ec9ee2b738ed2e2b82903',
    'host.add': '296a4a1237cfffb022ca77be75935bc32c6c54841dffe9154334dd40ac41ab2d',
    'host.update': '4cb2bf9267420171c974a832193d6997ef01471a8199481018555cb68faf33ac',
    'host.inspect': '5018ac955aeaec471c4968dff3e9e9f5ea8ad0ab1c2ce33e1267dba6dbe86a83',
    'host.enable': '11eaa951006dd9a6405993f0ec0088fff7e9c7549f683b3fd7e200c2f180e336',
    'host.disable': 'b1ebae62547b038b317e78b150d6c357cf7f40d894b6c8cee92d584417bc47a2',
    'host.rm': '12f261b051247ba15ac816357f467cef4765f175a239ee8b14299de5b452b9e7',
    'ls': 'ef7a5d77809719097903f60f251cb673fea82d42576afbe143d30a420924329e',
    'import': '020f85aaa9274efd4fa359f9adf0b59a9026fd7ef6d25ee7806f63e1247822ce',
    'logs': 'dced9edea9c45593797947df9b693aa279a0bd5a5a35a7c2662c036a44145c91',
    'stop': '6f424e976b643cc830768dbf9f3205b0d1862c0d93ba246da0818b4ad947fa0e',
    'inspect': '37712cae8dbec63a1c7656b5f7eb14d3ffca5bbfe80636453508f905cfaf64c9',
    'archive': '45e6a3347195f6592e8e5bf2148d24ccbe58ffedc0465c11394b3d4f4d29b0cc',
    'status': '2b233a56589b3299b36b395c41c293ef2f1e7e819d61e894cb634cf843c6c395',
    'agent.ls': '2b237a71d7956407e0bb47f3a8bfc1f915645d631773d9e473e00e18e516919b',
    'agent.import': '93068bab7828aa78f6a02e5c6c7a9b493f5e9ae06996617e98c75a443e33b73f',
    'agent.logs': '8017a59d10e616cacb96f2c84b7fc7a63579664254e8f693a0ab75bc59904c8f',
    'agent.stop': '9215ac5455898003f7dbc82d19c2edb9bb0542988b55b04686d3cc6cc251ff99',
    'agent.inspect': '385b6a5dc80953d4c53f0dfc4c326028deda258c8954b5268b2db28e963a3b5d',
    'agent.archive': '770d60adef7f1f2e286406fc55d3d14323208b0ffc7630ea84aa47dca54e8dd9',
    'daemon.status': '0bf42a6e475412353a5f36a4bf1778c8ef61b957cb659b7081069c3ae0127960',
    'daemon.stop': '1f5915fa2ef2d557b9e9db3c9127a5d04512ef0cb91a859eac1d0fb299bfa55f',
    'project.ls': '2dbf099c3a01e5e7748dc408e386af7fc31e8fd670ebb798b5e7a38e668a51ba',
    'project.delete': '48291b173eea43c0606c9669b6bd41cf1d548f97b7952be86588f531ea32530d',
    'workspace.ls': '2b4c7a32260a9425057e79662ebbc64434053cd75997ecd839b0cd43a79f70e2',
}


def inspect_command(binary, path):
    args = path.split('.') if path != 'root' else []
    proc = invoke(binary, [*args, '--help'])
    if proc.returncode or proc.stderr:
        raise ValueError(f'candidate CLI registration not readable: {path}')
    public_digest = sha(proc.stdout)
    if path in PUBLIC_HELP:
        if public_digest != PUBLIC_HELP[path]:
            raise ValueError(f'public help drift at {path}')
        proc = invoke(binary, [*args, '--help'], clap_help=True)
        if proc.returncode or proc.stderr:
            raise ValueError(f'candidate CLI registration not readable: {path}')
    if path in PUBLIC_PATHS:
        registration = public_registration(path, proc.stdout)
        if len(args) == 2:
            check_inherited(binary, args, proc.stdout)
        return registration, registration['help_sha256']
    output = proc.stdout.decode()
    if path == 'daemon-serve' and '--listen <LISTEN>  [default: 127.0.0.1:0]' not in output:
        raise ValueError('unreviewed worker default listener')
    usage = re.findall(r'^Usage: (.+)$', output, re.M)
    if len(usage) != 1 or not usage[0].startswith(' '.join(['rust-paseo', *args]) + ' '):
        raise ValueError(f'invalid candidate usage: {path}')
    children = []
    if 'Commands:\n' in output:
        block = output.split('Commands:\n', 1)[1].split('\n\n', 1)[0]
        for line in block.splitlines():
            match = re.fullmatch(r'  ([a-z][a-z0-9-]*)(?:\s+.*)?', line)
            if not match or match[1] in children:
                raise ValueError(f'unreviewed candidate help format: {path}')
            if match[1] != 'help':
                children.append(match[1])
    flags = re.findall(r'^  (?:-.?, |    )(--[a-z][a-z0-9-]*)\b', output, re.M)
    if '--help' not in flags or len(set(flags)) != len(flags):
        raise ValueError(f'incomplete option list at {path}')
    return {'children': children, 'flags': flags, 'usage': usage[0]}, public_digest


def check_index(declared, plan, actual):
    cli = {i['behavior_id'][4:] for i in plan if i['behavior_id'].startswith('cli:')}
    ws = {i['behavior_id'] for i in plan if i['behavior_id'].startswith('ws:')}
    expected_cli, expected_ws, options = node_registry()
    if cli != expected_cli or ws != expected_ws:
        raise ValueError('incomplete Node plan during reverse audit')
    return inventory(declared, actual, cli, ws, options)


def node_registry():
    tree = json.loads((CATALOG / 'cli-tree.json').read_bytes())
    messages = json.loads((CATALOG / 'ws-tree.json').read_bytes())
    options = {'.'.join(c['path']) or 'root': {r.split('#')[0] for r in c['options']}
               for c in tree['commands']}
    wire = {f"ws:{m['layer']}:{m['type']}" for m in messages}
    if len(options) != len(tree['commands']) or len(wire) != len(messages):
        raise ValueError('duplicate Node reverse input')
    return set(options), wire, options


def inventory(declared, actual, cli, ws, options):
    if (declared['schema_wire'] != actual or not actual or len(actual) != len(set(actual))
            or set(actual) - ws):
        raise ValueError('Rust schema registration changed; review RP-6D reverse inventory')
    paths = declared['cli']
    if not paths or set(paths) - cli != {'doctor', 'daemon-serve'}:
        raise ValueError('unknown Rust-only entry or stale extension')
    if ({p for p in paths if p.split('.')[0] in PUBLIC_GROUPS} != PUBLIC_PATHS or
            any(tuple(paths[p]['children']) != PUBLIC_GROUPS.get(p, ()) or
                set(paths[p]['flags']) != options[p] | {'--help'} or
                len(paths[p]['flags']) != len(options[p]) + 1 or
                not re.fullmatch('[a-f0-9]{64}', paths[p].get('help_sha256', '')) for p in PUBLIC_PATHS)):
        raise ValueError('public command inventory drift')
    reachable = ['root', 'daemon-serve']  # hidden worker, pinned in args.rs
    for parent, command in paths.items():
        for child in command['children']:
            reachable.append(child if parent == 'root' else parent + '.' + child)
    if sorted(reachable) != sorted(paths):
        raise ValueError('detached or duplicated Rust registration')
    # Unlike the public help tree, aliases and hidden commands are visible only
    # in the local source. Do not claim this proves --binary's provenance.
    source = (SCRIPTS.parent / 'crates/paseo-cli/src/args.rs').read_text()
    attrs = [attr for attr in re.findall(r'#\[(?:value|arg|command)\(.*?\)\]', source, re.S)
             if 'alias' in attr or 'hide =' in attr]
    if attrs != declared['hidden_attributes']:
        raise ValueError('hidden Rust CLI declarations changed')
    extra = []
    placements = []
    for path in sorted(cli.intersection(paths)):
        for flag in sorted(set(paths[path]['flags']) - options[path] - {'--help'}):
            (placements if flag in options['root'] else extra).append(f'{path}:{flag}')
    if placements != reviewed_placements():
        raise ValueError('Rust global option placement drift')
    if extra != ['daemon.restart:--force', 'daemon.restart:--kill-timeout']:
        raise ValueError('unknown Rust-only option or stale extension')
    return {'schema_wire_count': len(actual), 'schema_only_not_handler_evidence': True,
            'candidate_only_options': extra, 'additional_global_placements': placements,
            'node_wire_absent_from_schema': sorted(ws - set(actual)),
            'candidate_cli_count': len(paths), 'candidate_only_paths': sorted(set(paths) - cli),
            'node_paths_absent_from_candidate': sorted(cli - set(paths))}


def load_reverse(plan):
    declared = json.loads((CATALOG / 'reverse.json').read_bytes())
    summary = check_index(declared, plan, wire_index())
    return declared, summary


def audit_candidate(binary, declared):
    # Never follow arbitrary subcommands supplied by untrusted help text.
    observed = {name: inspect_command(binary, name) for name in declared['cli']}
    changed = [name for name, command in declared['cli'].items() if observed[name][0] != command]
    if changed:
        raise ValueError(f'candidate CLI drift at {changed}; review reverse.json')
    return {name: checksum for name, (_, checksum) in observed.items()}


def summarize_extensions(summary, rows):
    # Rebuild from the two registrations and the repository schema. A report's
    # own inventory cannot establish which extension obligations it must meet.
    declared = json.loads((CATALOG / 'reverse.json').read_bytes())
    expected = inventory(declared, wire_index(), *node_registry())
    if digest(summary) != digest(expected):
        raise ValueError('altered Rust extension inventory')
    check_probes(rows[:len(PROBES)])
    restart_start = len(rows) - extension_restart.COUNT
    local_start = restart_start - extension_daemon.COUNT
    action_start = local_start - extension_actions.COUNT
    render_start = action_start - len(extension_lists.STEPS) * len(extension_lists.COLUMNS)
    remote_start = render_start - len(REMOTE)
    doctor_start = remote_start - len(NAMES)
    worker_start = doctor_start - len(STEPS)
    options = rows[len(PROBES):worker_start]
    version = check_placements(summary, options, rows[0]['control_sha256'])
    check_worker(rows[worker_start:doctor_start], version)
    check_doctor(rows[doctor_start:remote_start])
    check_remote(rows[remote_start:render_start])
    extension_lists.check_lists(rows[render_start:action_start])
    extension_actions.check(rows[action_start:local_start])
    extension_daemon.check(rows[local_start:restart_start])
    extension_restart.check(rows[restart_start:])
    if len({r['case_id'] for r in rows}) != len(rows):
        raise ValueError('duplicate Rust-only case ID')
    restart = {r['scenario']: r for r in rows[restart_start:]}
    gaps = []
    if not {'paused', 'forced', 'recovered'} <= restart.keys():
        gaps.append('daemon.restart:force')
    if not {'overflow', 'forced'} <= restart.keys():
        gaps.append('daemon.restart:kill-timeout-value')
    # Help-only placements stay open even when the parser accepted the option.
    covered = (extension_lists.COVERED | extension_actions.COVERED | extension_daemon.COVERED
               | extension_restart.COVERED)
    if not covered.issubset(summary['additional_global_placements']):
        raise ValueError('Rust action detached from global placement inventory')
    gaps.extend('placement:' + s for s in summary['additional_global_placements']
                if not s.endswith(':--version') and s not in covered)
    return {'domain': 'extensions', 'inventory': summary, 'results': rows,
            'failed': [r['case_id'] for r in rows if not r['assertion_ok']], 'unimplemented': gaps}


def run_extensions(plan, binary):
    declared, summary = load_reverse(plan)
    help_hashes = audit_candidate(binary, declared)
    rows = extension_cases(binary)
    options = run_placements(summary, binary, help_hashes)
    version = check_placements(summary, options, rows[0]['control_sha256'])
    rows.extend(options)
    rows.extend(run_worker(binary, version))
    rows.extend(probe(binary, name) for name in NAMES)
    rows.extend(probe_remote(binary, name) for name in REMOTE)
    rows.extend(extension_lists.probe(binary, *case) for case in extension_lists.cases())
    rows.extend(extension_lists.probe(binary, *case) for case in extension_actions.cases())
    rows.extend(extension_daemon.run(binary))
    rows.extend(extension_restart.run(binary))
    return summarize_extensions(summary, rows)
