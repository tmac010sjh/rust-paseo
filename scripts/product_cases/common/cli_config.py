"""Offline config CLI actions. One private filesystem per peer and journey."""
from hashlib import sha256
from itertools import groupby
import json
from pathlib import Path
import re
import stat
import subprocess
import tempfile

from cli_plugin import PLUGIN_ERRORS, plugin_cases, plugin_output
from oracle import CATALOG, LEGACY_VERSION, VERSION, isolated_env

FLAG = 'daemon.autoArchiveAfterMerge'
TEXT = 'daemon.appendSystemPrompt'
ERRORS = {
    'unknown-path': 'Unknown configuration path: daemon.unknown. Replace its containing object with JSON for dynamic keys.',
    'invalid-path': 'Invalid configuration path: daemon..flag',
    'expected-boolean': f'[Config] Invalid config to save:\n  - {FLAG}: Invalid input: expected boolean, received string',
    'expected-string': f'[Config] Invalid config to save:\n  - {TEXT}: Invalid input: expected string, received boolean',
}


def encode(data):
    return (json.dumps(data, ensure_ascii=False, indent=2) + '\n').encode()


def fingerprint(raw):
    return sha256(raw).hexdigest() if raw is not None else None


def fixture(fields):
    if fields is None:
        return None
    if (fields.keys() - {'autoArchiveAfterMerge', 'appendSystemPrompt'}
            or type(fields.get('autoArchiveAfterMerge', False)) is not bool
            or not isinstance(fields.get('appendSystemPrompt', ''), str)):
        raise ValueError('unreviewed offline config fixture')
    return {'version': 1, 'daemon': {**fields, 'relay': {'enabled': False}}, 'log': {'level': 'warn'}}


def attach_cli_config(plan, *, legacy=False):
    version, prefix, tag = ((LEGACY_VERSION, 'legacy:cli:', 'v0182') if legacy
                            else (VERSION, 'cli:', 'v021'))
    persisted = 'legacy:config:persisted:' if legacy else 'config:persisted:'
    source = CATALOG / ('legacy/cli-config.json' if legacy else 'cli-config.json')
    spec = json.loads(source.read_bytes())
    states = {k: fixture(v) for k, v in spec['states'].items()}
    initial = {'cli-config-empty': None, 'cli-config-edit': fixture({})}
    if spec['upstream_version'] != version or spec['journeys'].keys() != initial.keys():
        raise ValueError('wrong offline CLI profile or missing journey')
    index = {i['behavior_id']: i for i in plan}
    seen = set()
    for journey, steps in spec['journeys'].items():
        if not steps:
            raise ValueError('empty offline config journey')
        before = initial[journey]
        for step, entry in enumerate(steps, 1):
            args, name, expect = entry['args'], entry['scenario'], entry['expect']
            action = args[0]
            after = states[entry['after']]
            path = args[1] if len(args) > 1 else None
            command = 'daemon.config.' + action
            owner = prefix + command
            if (action not in ('get', 'set', 'unset') or name in seen
                    or owner not in index or index[owner]['domain'] != 'daemon'
                    or len(args) not in {'get': (1, 2), 'set': (3, 4), 'unset': (2,)}[action]
                    or (len(args) == 4 and args[3] != '--string')
                    or path not in (None, FLAG, TEXT, 'daemon.unknown', 'daemon..flag')
                    or expect not in (*ERRORS, 'saved', 'configured')
                    or (expect == 'saved' and (action == 'get' or before is None or after is None))
                    or (expect == 'configured' and action != 'get')
                    or (expect != 'saved' and before != after)):
                raise ValueError('unreviewed offline config action')
            seen.add(name)
            # A CLI action is counted once, never also as a config contract.
            links = [persisted + p for p in (FLAG, TEXT, 'daemon.relay.enabled', 'log.level')
                     if p == path or (before and p in ('daemon.relay.enabled', 'log.level'))
                     or (before and p.split('.')[-1] in before['daemon'])]
            if any(link not in index for link in links):
                raise ValueError('unregistered persisted key')
            index[owner]['cases'].append({
                'case_id': f'rp13b.daemon.cli.{command}.{name}.{tag}.r1',
                'domain': 'daemon', 'behavior_id': owner, 'driver': 'cli-config', 'related': links,
                'journey': journey, 'step': step, 'boot': step, 'length': len(steps), 'scenario': name,
                'args': ['--home', './home', '--format', 'json', 'daemon', 'config', *args],
                'assertion': 'rejection' if expect in ERRORS else 'cli-config',
                'expect': expect, 'before': before, 'after': after,
            })
            before = after


def saved(home):
    return encode({'action': 'saved', 'applied': False, 'message': 'Saved; not applied to a running daemon',
                   'nextCommand': 'paseo daemon start --home ' + json.dumps(str(home))})


def configured(case):
    args = case['args'][7:]
    path = args[0] if args else None
    data = case['after'] or {}
    set_value = path is None or path.split('.')[-1] in data.get('daemon', {})
    result = {'source': 'configured', 'path': path, 'set': set_value}
    if set_value:
        result['value'] = data if path is None else data['daemon'][path.split('.')[-1]]
    return encode(result)


def errors(case):
    return PLUGIN_ERRORS if case['driver'] == 'cli-plugin' else ERRORS


def classify_error(raw, case):
    if not raw:
        return None
    command = 'plugin' if case['driver'] == 'cli-plugin' else 'config'
    if raw.splitlines()[0] == f"error: unrecognized subcommand '{command}'".encode():
        return 'missing-command'
    try:
        result = json.loads(raw)
    except ValueError:
        return 'other'
    if not isinstance(result, dict) or set(result) != {'error'}:
        return 'other'
    error = result['error']
    if (isinstance(error, dict) and set(error) == {'code', 'message', 'details'}
            and error['code'] == 'UNKNOWN_ERROR' and isinstance(error['details'], str)):
        for label, message in errors(case).items():
            prefix = 'ZodError: ' if label == 'plugin-invalid-id' else 'Error: '
            if error['message'] == message and error['details'].startswith(prefix + message + '\n    at '):
                return label
    return 'other'


def disk(root):
    home, user = root / 'home', root / 'user'
    path = home / 'config.json'
    if (user.is_symlink() or not user.is_dir() or any(user.iterdir()) or home.is_symlink()
            or set(root.iterdir()) - {user, home}):
        raise RuntimeError('unexpected write outside offline --home')
    if not home.exists():
        return None, None
    # Never continue an offline journey with a PID/instance file or a link.
    if (not home.is_dir() or set(home.iterdir()) != {path} or path.is_symlink()
            or not path.is_file() or path.stat().st_nlink != 1):
        raise RuntimeError('unsafe or unexpected offline CLI home contents')
    return fingerprint(path.read_bytes()), path.stat()


def change(first, last):
    if first is None or last is None:
        return 'same' if first is last else 'created' if first is None else 'removed'
    if first.st_ino != last.st_ino:
        return 'replaced'
    return 'same' if first.st_mtime_ns == last.st_mtime_ns and first.st_size == last.st_size else 'modified'


def correct(case, obs):
    expected = case['expect']
    if expected in errors(case):
        streams = (obs['exit_code'] == 1 and obs['stdout_sha256'] == fingerprint(b'')
                   and obs['stderr_sha256'] != fingerprint(b'') and obs['error'] == expected)
    else:
        if expected == 'plugin-saved':
            out = encode(plugin_output(case))
        else:
            out = saved('$HOME') if expected == 'saved' else configured(case)
        streams = (obs['exit_code'] == 0 and obs['stdout_sha256'] == fingerprint(out)
                   and obs['stderr_sha256'] == fingerprint(b'') and obs['error'] is None)
    return (streams and obs['private'] and obs['home_hint'] is (expected == 'saved')
            and obs['change'] == ('replaced' if expected in ('saved', 'plugin-saved') else 'same')
            and obs['before_sha256'] == fingerprint(encode(case['before']) if case['before'] else None)
            and obs['disk_sha256'] == fingerprint(encode(case['after']) if case['after'] else None))


def observe(program, root, case):
    before, first = disk(root)
    try:
        proc = subprocess.run([*program, *case['args']], cwd=root, env=isolated_env(root / 'user'),
                              capture_output=True, stdin=subprocess.DEVNULL, timeout=30)
    except subprocess.TimeoutExpired:
        raise RuntimeError('offline CLI timeout: ' + case['case_id']) from None
    after, last = disk(root)
    out, err = proc.stdout, proc.stderr
    home_hint = case['expect'] == 'saved' and out == saved(root / 'home')
    if home_hint:
        # No blanket path or JSON normalization: validate the exact bytes first.
        out = saved('$HOME')
    row = {'exit_code': proc.returncode, 'stdout_sha256': fingerprint(out), 'stderr_sha256': fingerprint(err),
           'home_hint': home_hint, 'error': classify_error(err, case), 'before_sha256': before,
           'disk_sha256': after, 'change': change(first, last),
           'private': all(s is None or stat.S_IMODE(s.st_mode) == 0o600 for s in (first, last))}
    row['assertion_ok'] = correct(case, row)
    row['success'] = row['assertion_ok'] and case['expect'] not in errors(case)
    return row


def cli_config_differences(node, rust, case):
    fields = ('exit_code', 'stdout_sha256', 'stderr_sha256', 'error', 'home_hint',
              'before_sha256', 'disk_sha256', 'change', 'private')
    delta = []
    for peer, obs in [('node', node), ('rust', rust)]:
        if (set(obs) != {*fields, 'assertion_ok', 'success'} or type(obs['exit_code']) is not int
                or obs['error'] not in (*errors(case), None, 'other', 'missing-command')
                or type(obs['private']) is not bool or type(obs['home_hint']) is not bool
                or obs['change'] not in ('same', 'created', 'removed', 'modified', 'replaced')
                or any(not isinstance(obs[key], str) or not re.fullmatch('[0-9a-f]{64}', obs[key])
                       for key in fields if key.endswith('_sha256')
                       and not (key in ('before_sha256', 'disk_sha256') and obs[key] is None))
                or obs['assertion_ok'] is not correct(case, obs)
                or obs['success'] is not (obs['assertion_ok'] and case['expect'] not in errors(case))):
            raise ValueError('inconsistent offline config evidence')
        if not obs['assertion_ok']:
            delta.append(peer + '.assertion')
    return delta + [k for k in fields if node[k] != rust[k]]


def cli_config_side(cases, program):
    if len({c['case_id'] for c in cases}) != len(cases):
        raise ValueError('duplicate offline CLI operation')
    by_id = {}
    ordered = sorted(cases, key=lambda c: (c['journey'], c['step']))
    for name, group in groupby(ordered, key=lambda c: c['journey']):
        steps = list(group)
        if name.startswith('cli-plugin-') or any(c['driver'] == 'cli-plugin' for c in steps):
            # Never fall through to online execution if --offline is lost.
            if steps != [c for c in plugin_cases() if c['journey'] == name]:
                raise ValueError('changed offline plugin operation')
        if any(type(c['step']) is not int or c['step'] != n or c['length'] != len(steps)
               for n, c in enumerate(steps, 1)):
            raise ValueError('offline CLI journey missing or duplicate step')
        with tempfile.TemporaryDirectory(prefix='rp13b-offline-') as tmp:
            root = Path(tmp).resolve()
            (root / 'user').mkdir(mode=0o700)
            initial = steps[0]['before']
            if initial is not None:
                file = root / 'home/config.json'
                file.parent.mkdir(mode=0o700)
                file.write_bytes(encode(initial))
                file.chmod(0o600)
            for case in steps:
                by_id[case['case_id']] = observe(program, root, case)
    return [by_id[c['case_id']] for c in cases]
