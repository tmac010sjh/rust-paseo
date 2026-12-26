"""Compile reviewed registrations, never observed process results, into the plan."""
import hashlib
import json

import obligations
from oracle import CATALOG, LEGACY_VERSION, VERSION, verify_sources
from wire import load_wire
from api import load_api
from config import load_config
from sdk import load_sdk
from cli_config import attach_cli_config
from cli_plugin import attach_cli_plugin
from cli_list import attach_cli_list
from regressions import attach_history

DOMAINS = ('daemon', 'agents', 'projects', 'terminal', 'transport', 'services')
SNAPSHOT_SHA256 = '7e579b7bbac665ccbbd7458030cb8ec8838e746ee21e8b439ebee80647ef1ce2'


def digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def key(path):
    return '.'.join(path) or 'root'


def scenarios(command, commands, options, version):
    """Only parser-only operations. No samples, daemon startup or unsafe fallback."""
    path = command['path']
    usage = 'Usage: paseo ' + (' '.join(path) if path else '[options]')
    if command['help'] != '-h, --help' or command['unknown'] or command['passThrough']:
        raise ValueError(f'new parser conventions at {key(path)} require review')
    yield 'help', [*path, '--help'], 'help', usage
    yield 'help-short', [*path, '-h'], 'help', usage
    if command.get('helpCommand'):
        yield 'help-command', [*path, command['helpCommand']], 'help', usage
    if path and (help_name := commands[key(path[:-1])].get('helpCommand')):
        yield 'help-child', [*path[:-1], help_name, path[-1]], 'help', usage
    for alias in command['aliases']:
        yield f'alias-{alias}', [*path[:-1], alias, '--help'], 'help', usage

    mandatory = []
    for ref in command['options']:
        spec = options[ref]
        flags = spec['flags']
        flag = ref.split('#')[0]
        if flags == '-v, --version':
            yield 'version', [*path, '--version'], 'version', version + '\n'
            yield 'version-short', [*path, '-v'], 'version', version + '\n'
        if spec['mandatory']:
            mandatory.append(flags)
        if spec['required']:
            yield ('missing-value-' + flag[2:], [*path, flag], 'rejection',
                   f"option '{flags}' argument missing")
        if 'choices' in spec:
            yield ('invalid-choice-' + flag[2:], [*path, flag, '__rp13b__'], 'rejection',
                   f"option '{flags}' argument '__rp13b__' is invalid")

    # Commander checks mandatory options before positional arguments. Do not
    # claim all N arguments were checked when the parser stops at the first.
    if mandatory:
        yield 'missing-option', path, 'rejection', f"required option '{mandatory[0]}' not specified"
    elif command['args'] and command['args'][0]['required']:
        name = command['args'][0]['name']
        yield 'missing-argument', path, 'rejection', f"missing required argument '{name}'"


def compile_plan(data, tree, *, version=VERSION):
    if (version not in (VERSION, LEGACY_VERSION) or data['schema_version'] != 2
            or data['upstream_version'] != version
            or (version == VERSION and data.get('legacy_compatibility_version') != LEGACY_VERSION)):
        raise ValueError('schema or upstream version mismatch')
    prefix, tag = ('cli:', 'v021') if version == VERSION else ('legacy:cli:', 'v0182')
    if set(data['owners']) != set(DOMAINS):
        raise ValueError('incomplete or unknown domains')
    commands = {key(c['path']): c for c in tree['commands']}
    if not commands or len(commands) != len(tree['commands']):
        raise ValueError('empty or duplicated command paths')
    owners = {}
    for domain, names in data['owners'].items():
        for name in names:
            if name in owners or name not in commands:
                raise ValueError(f'duplicate or unknown ownership: {name}')
            owners[name] = domain

    plan = []
    ids = set()
    operations = set()
    existing = dict(data['existing_ids'])
    extras = list(data['extra_rejections'])
    for name, command in commands.items():
        domain = owners.get(name, owners.get(name.split('.')[0]))
        if not domain:
            raise ValueError(f'unowned CLI path: {name}')
        cases = []
        checks = list(scenarios(command, commands, tree['options'], version))
        for extra in data['extra_rejections']:
            if extra['path'] == name:
                checks.append((extra['scenario'], command['path'] + extra['args'], 'rejection', extra['stderr']))
                extras.remove(extra)
        for scenario, args, assertion, expected in checks:
            case_id = existing.pop(f'{name}:{scenario}', f'rp13b.{domain}.cli.{name}.{scenario}.{tag}.r1')
            if not case_id.startswith(f'rp13b.{domain}.') or case_id in ids or tuple(args) in operations:
                raise ValueError(f'duplicate or misassociated case: {case_id}')
            ids.add(case_id)
            operations.add(tuple(args))
            cases.append({'case_id': case_id, 'behavior_id': prefix + name, 'domain': domain,
                          'scenario': scenario, 'args': args, 'assertion': assertion, 'expected': expected})

        # Help and syntax rejections are NOT evidence of value semantics or
        # an implemented action. Keep those open even if every byte matched.
        missing = []
        if command['action']:
            missing.append('action')
        if not command['action'] and not command.get('helpCommand'):
            missing.append('empty-command')
        if name == 'root':
            missing.extend(['implicit-onboard', 'relay-shorthand', 'open-directory'])
        missing.extend('argument:' + a['name'] for a in command['args'])
        missing.extend('alias-action:' + a for a in command['aliases'])
        missing.extend('option:' + ref.split('#')[0] for ref in command['options']
                       if tree['options'][ref]['flags'] != '-v, --version')
        plan.append({'behavior_id': prefix + name, 'domain': domain, 'cases': cases,
                     'unimplemented': missing})
    if existing or extras or set(item['domain'] for item in plan) != set(DOMAINS):
        raise ValueError('orphan cases or empty domain')
    return plan


def validate_plan(plan, snapshot):
    if digest(plan) != snapshot['plan_sha256']:
        raise ValueError('case or behavior snapshot drift; review associations, assertions and gaps')


def verify_snapshot(raw):
    if hashlib.sha256(raw).hexdigest() != SNAPSHOT_SHA256:
        raise ValueError('unreviewed catalog snapshot')
    return json.loads(raw)


def load():
    snapshot = verify_snapshot((CATALOG / 'snapshot.json').read_bytes())
    oracle, tree = verify_sources(snapshot)
    plan = compile_plan(json.loads((CATALOG / 'cases.json').read_bytes()), tree)
    plan.extend(load_wire(oracle, DOMAINS))
    plan.extend(load_api(oracle, DOMAINS))
    plan.extend(load_config(oracle, DOMAINS))
    load_sdk(plan)
    attach_cli_config(plan)
    attach_cli_plugin(plan)
    attach_cli_list(plan)
    attach_history(plan)
    obligations.reserve(plan, False)
    validate_plan(plan, snapshot)
    obligations.bind(plan, False, digest)
    return oracle, plan
