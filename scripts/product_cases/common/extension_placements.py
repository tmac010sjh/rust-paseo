"""Reviewed Rust global options after a leaf. Never dispatch a leaf action."""
import json
import re

from extensions import digest, invoke, sha
from oracle import CATALOG


# Explicit execution allowlist. A new or removed placement requires review even
# when the two registration trees have already been updated independently.
GROUPS = {
    'agent': ('archive', 'import', 'inspect', 'logs', 'ls', 'run', 'send', 'stop'),
    'daemon': ('restart', 'set-password', 'start', 'status', 'stop'),
    'host': ('add', 'disable', 'enable', 'inspect', 'ls', 'rm', 'update'),
    'project': ('create', 'delete', 'ls', 'rename'),
    'workspace': ('archive', 'ls'),
}
FLAGS = ('--format', '--no-color', '--no-headers', '--quiet', '--version')
EXTRA = {'agent.logs': ('--json',), 'daemon.start': ('--host', '--json'),
         'daemon.set-password': ('--host',)}
EMPTY = sha(b'')


def reviewed_placements():
    paths = (group + '.' + leaf for group, leaves in GROUPS.items() for leaf in leaves)
    return [f'{path}:{flag}' for path in paths for flag in sorted(FLAGS + EXTRA.get(path, ()))]


def variants(flag, usage):
    if flag == '--version':
        for name, arg in [('long', flag), ('short', '-v'), ('alias', '-V')]:
            yield name, [arg], 'version', None
        return
    if flag in ('--format', '--host'):
        # The host is deliberately a private, nonexistent Unix socket. --help
        # ends parsing before validation of the mutually exclusive selectors.
        value = 'cli' if flag == '--format' else 'unix:./home/unused.sock'
        yield 'value', [flag, value], 'help', None
        choices = ''
        if flag == '--format':
            yield 'inline', ['--format=json'], 'help', None
            yield 'short', ['-o', 'yaml'], 'help', None
            choices = '\n  [possible values: table, json, yaml]'
            yield 'invalid', ['--format=bad'], 'rejection', (
                "invalid value 'bad' for '--format <FORMAT>'" + choices)
        yield 'missing', [flag], 'rejection', (
            f"a value is required for '{flag} <{flag[2:].upper()}>' but none was supplied" + choices)
        return
    yield 'long', [flag], 'help', None
    if flag == '--quiet':
        yield 'short', ['-q'], 'help', None
    # clap places required named options before the erroneous boolean flag.
    synopsis = usage.replace('[OPTIONS] --provider <PROVIDER>', '--provider <PROVIDER> [OPTIONS]')
    yield 'unexpected-value', [flag + '=false'], 'rejection', (
        f"unexpected value 'false' for '{flag}' found; no more were expected\n\n"
        'Usage: ' + synopsis.replace('[OPTIONS]', flag))


def cases(summary):
    reviewed = reviewed_placements()
    if summary['additional_global_placements'] != reviewed:
        raise ValueError('global option placements changed; review the extension cases')
    cli = json.loads((CATALOG / 'reverse.json').read_bytes())['cli']
    for placement in reviewed:
        path, flag = placement.split(':')
        for scenario, values, check, message in variants(flag, cli[path]['usage']):
            argv = [*path.split('.'), *values, '--help']
            error = (f"error: {message}\n\nFor more information, try '--help'.\n".encode()
                     if check == 'rejection' else b'')
            yield {'case_id': f'rp13b.extensions.cli.{path}.placement-{flag[2:]}-{scenario}.r1',
                   'domain': 'extensions', 'behavior_id': 'rust:cli:' + path, 'placement': placement,
                   'kind': 'rejection' if check == 'rejection' else 'positive', 'check': check,
                   'args': argv, 'case_sha256': digest([placement, argv, check, sha(error)])}, sha(error)


def valid(row, expected_error):
    if row['check'] == 'version':
        name = row['placement'].split(':')[0].replace('.', '-')
        expected_out = sha(f"rust-paseo-{name} {row['version']}\n".encode())
    elif row['check'] == 'help':
        expected_out = row['control_sha256']
    else:
        expected_out = EMPTY
    return (row['exit_code'] == (2 if row['kind'] == 'rejection' else 0)
            and row['stdout_sha256'] == expected_out and row['stderr_sha256'] == expected_error)


def run_placements(summary, binary, help_hashes):
    root = invoke(binary, ['--version'])
    version = re.fullmatch(rb'rust-paseo ([0-9]+\.[0-9]+\.[0-9]+[a-zA-Z0-9.+-]*)\n', root.stdout)
    if root.returncode or root.stderr or not version:
        raise ValueError('cannot verify global version against the candidate root')
    rows = []
    for case, error in cases(summary):
        proc = invoke(binary, case['args'])
        row = dict(case, exit_code=proc.returncode, stdout_sha256=sha(proc.stdout),
                   stderr_sha256=sha(proc.stderr))
        if case['check'] == 'version':
            row['version'] = version[1].decode('ascii')
        if case['check'] == 'help':
            row['control_sha256'] = help_hashes[case['placement'].split(':')[0]]
        row['assertion_ok'] = valid(row, error)
        row['evidence_sha256'] = digest(row)
        rows.append(row)
    return rows


def check_placements(summary, rows, root_hash):
    plan = list(cases(summary))
    if len(rows) != len(plan) or len({c['case_id'] for c, _ in plan}) != len(plan):
        raise ValueError('missing or duplicate Rust option case')
    controls = {}
    for (case, error), row in zip(plan, rows):
        fields = {'exit_code', 'stdout_sha256', 'stderr_sha256', 'assertion_ok', 'evidence_sha256'}
        hashes = ['stdout_sha256', 'stderr_sha256']
        if case['check'] == 'version':
            fields.add('version')
        if case['check'] == 'help':
            fields.add('control_sha256')
            hashes.append('control_sha256')
        if (not isinstance(row, dict) or row.keys() != fields | case.keys()
                or any(row[k] != v for k, v in case.items()) or type(row['exit_code']) is not int
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k]) for k in hashes)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('invalid option evidence: ' + case['case_id'])
        if case['check'] == 'version':
            v = row['version']
            if (not isinstance(v, str) or not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+[a-zA-Z0-9.+-]*', v)
                    or sha(f'rust-paseo {v}\n'.encode()) != root_hash):
                raise ValueError('subcommand version control does not match the candidate')
        if case['check'] == 'help':
            control = row['control_sha256']
            if control == EMPTY or controls.setdefault(case['behavior_id'], control) != control:
                raise ValueError('inconsistent subcommand help control')
        if row['assertion_ok'] is not valid(row, error):
            raise ValueError('incorrect option verdict: ' + case['case_id'])
    if len(set(controls.values())) != len(controls):
        raise ValueError('subcommand help reused across paths')
    return next(row['version'] for row in rows if row['check'] == 'version')
