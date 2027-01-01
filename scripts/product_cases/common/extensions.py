"""Rust-only CLI contracts. No extension contributes a Node match."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from oracle import isolated_env


# The command name is fixed even when the candidate was staged under another name.
# In particular, never follow a new command discovered in the help output.
def invoke(binary, args, *, inspect=None, clap_help=False):
    with tempfile.TemporaryDirectory(prefix='rp13b-reverse-') as tmp:
        home = Path(tmp) / 'home'
        home.mkdir(mode=0o700)
        # The doctor fixture has an empty executable search path. A provider on
        # the host must not influence the report or be executed by the candidate.
        env = dict(isolated_env(home), PATH=str(home) if 'doctor' in args else '/usr/bin:/bin')
        if clap_help:
            env['RUST_PASEO_HELP_STYLE'] = 'clap'
        proc = subprocess.run(['rust-paseo', '--home', './home', *args], executable=binary, cwd=tmp,
                              env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
        if (not home.is_dir() or home.is_symlink() or any(home.iterdir())
                or list(Path(tmp).iterdir()) != [home]):
            raise ValueError('unexpected reverse probe side effects')
        return inspect(proc, home) if inspect else proc


# Trailing --help is a guard against starting a daemon on accepted values.
# These checks cover parsing only and leave the restart action open.
PROBES = [
    ('root', 'version-alias', ['-V'], 'version'),
    ('doctor', 'offline', ['doctor', '--offline', '--json'], 'json'),
    ('doctor', 'unknown-option', ['doctor', '--offline', '--what'], "unexpected argument '--what'"),
    ('daemon.restart', 'missing-kill-timeout', ['daemon', 'restart', '--kill-timeout'],
     "a value is required for '--kill-timeout <KILL_TIMEOUT>'"),
    ('root', 'format-table', ['--format', 'table', 'doctor', '--offline'], 'table'),
    ('root', 'format-alias-cli', ['--format', 'cli', 'doctor', '--offline'], 'table'),
    ('root', 'format-alias-short', ['doctor', '--offline', '-o', 'cli'], 'table'),
    ('root', 'format-alias-inline', ['doctor', '--offline', '--format=cli'], 'table'),
    ('root', 'format-json-override', ['--format', 'cli', 'doctor', '--offline', '--json'], 'json'),
    ('root', 'format-uppercase', ['doctor', '--offline', '--format', 'CLI'],
     "invalid value 'CLI' for '--format <FORMAT>'"),
    *[('daemon.restart', 'kill-timeout-' + label, ['daemon', 'restart', '--kill-timeout', value, '--help'],
       expected if expected == 'help' else f"invalid value '{value}' for '--kill-timeout <KILL_TIMEOUT>': {expected}")
      for label, value, expected in [
        ('zero', '0', 'seconds must be finite and positive'),
        ('nan', 'NaN', 'seconds must be finite and positive'),
        ('invalid', 'not-a-duration', 'expected seconds'),
        ('fraction', '0.25', 'help'),
    ]],
]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(value):
    return sha(json.dumps(value, sort_keys=True, separators=(',', ':')).encode())


def identity(probe):
    path, name, _, expected = probe
    return {'case_id': f'rp13b.extensions.cli.{path}.{name}.r1', 'domain': 'extensions',
            'case_sha256': digest(probe),
            'kind': 'positive' if expected in ('json', 'table', 'version', 'help') else 'rejection',
            'behavior_id': 'rust:cli:' + path}


def doctor_output(home, available, total, low, fmt, *, online=None, peer=None, remote=False):
    message = (f'Low disk space: {available} bytes are available.' if low else
               f'Disk space is sufficient ({available} bytes available).')
    checks = [
        dict(name='home', status='ok', details={'path': home},
             message='Paseo home exists, is accessible, and its present core JSON files are valid.'),
        dict(name='processes', status='ok', message='No daemon instance record exists for this home.'),
        dict(name='disk', status='warning' if low else 'ok', message=message,
             details={'availableBytes': available, 'totalBytes': total}),
        dict(name='providers', status='warning', message='Provider CLI(s) not found on PATH: pi, claude, codex, opencode.',
             details={'found': [], 'missing': ['pi', 'claude', 'codex', 'opencode']}),
        dict(name='daemon', status='skipped', message='Online daemon checks were skipped (--offline).'),
        dict(name='relay', status='skipped', message='Relay state requires an online daemon check.'),
    ]
    if peer is not None:
        checks[1] = dict(name='processes', status='warning',
                         message='Daemon instance metadata is incomplete; its process identity cannot be verified.')
        checks[4:] = peer
    elif online == 'absent':
        checks[4:] = [
            dict(name='daemon', status='warning', message='No daemon is running for the selected target.',
                 details={'category': 'not_running'}),
            dict(name='relay', status='skipped',
                 message='Relay state is unavailable without a daemon status response.'),
        ]
    elif online is not None:
        checks[1]['message'] = 'The daemon instance recorded for this home is alive.'
        checks[4:] = [
            dict(name='daemon', status='ok',
                 message=f'Daemon is reachable; protocol 1 and status RPC are available (version {online}).',
                 details={'protocolVersion': 1, 'version': online, 'statusRpc': True}),
            dict(name='relay', status='ok', message='Relay is disabled in daemon configuration.',
                 details={'enabled': False, 'connected': None}),
        ]
    if remote:
        checks[:3] = [dict(name=name, status='skipped',
                           message=f'Local {label} checks are unavailable for a remote --host target.')
                      for name, label in [('home', 'home'), ('processes', 'process'), ('disk', 'disk')]]
    if fmt == 'json':
        # Preserve the Rust struct field order, including the optional details.
        ordered = [{k: check[k] for k in ('name', 'status', 'message', 'details') if k in check}
                   for check in checks]
        ok = all(c['status'] != 'error' for c in ordered)
        return (json.dumps(dict(ok=ok, checks=ordered), indent=2) + '\n').encode()
    status = {'ok': 'OK', 'warning': 'WARN', 'skipped': 'SKIP'}
    lines = ['Paseo doctor: healthy']
    for c in checks:
        lines.append(f"[{status[c['status']]:5}] {c['name']:10} {c['message']}")
    return ('\n'.join(lines) + '\n').encode()


def doctor_format(stdout, home, fmt, *, online=None, peer=None):
    # Free space may change between the CLI and this observation. Check the
    # exact reported integer, block alignment, capacity, threshold and wording.
    stats = os.statvfs(home)
    total = stats.f_blocks * stats.f_frsize
    match = re.search(rb'(?:sufficient \(|Low disk space: )([0-9]{1,20}) bytes', stdout)
    if not match:
        return 'other'
    available = int(match[1])
    if available > total or available % stats.f_frsize:
        return 'other'
    low = available < 1024 ** 3 or available * 100 < total * 5
    if stdout != doctor_output(str(home.resolve()), available, total, low, fmt, online=online, peer=peer):
        return 'other'
    return fmt + ('-low' if low else '-ok')


def observe(binary, probe):
    _, _, args, expected = probe
    meta = identity(probe)

    def capture(proc, home):
        out, err = proc.stdout, proc.stderr
        if expected in ('json', 'table'):
            observed = doctor_format(out, home, expected)
        elif expected == 'version':
            other = invoke(binary, ['--version'])
            same = (other.returncode == 0 and not other.stderr and out == other.stdout
                    and re.fullmatch(rb'rust-paseo \d+\.\d+\.\d+\S*\n', out))
            observed = 'version' if same else 'other'
        elif expected == 'help':
            other = invoke(binary, ['daemon', 'restart', '--help'])
            same = (other.returncode == 0 and not other.stderr and out == other.stdout
                    and out.startswith(b'Usage: rust-paseo daemon restart ') and b'--kill-timeout' in out)
            observed = 'help' if same else 'other'
        else:
            observed = 'rejected' if expected.encode() in err else 'other'
        row = dict(meta, exit_code=proc.returncode, stdout_sha256=sha(out), stderr_sha256=sha(err),
                   observation=observed, control_sha256=sha(other.stdout) if expected in ('version', 'help') else None)
        row['assertion_ok'] = valid(row, expected)
        row['evidence_sha256'] = digest(row)
        return row

    return invoke(binary, args, inspect=capture)


def valid(row, expected):
    empty = sha(b'')
    if row['kind'] == 'rejection':
        return (row['exit_code'] == 2 and row['stdout_sha256'] == empty
                and row['stderr_sha256'] != empty and row['observation'] == 'rejected')
    allowed = (expected + '-ok', expected + '-low') if expected in ('json', 'table') else (expected,)
    return (row['exit_code'] == 0 and row['stderr_sha256'] == empty
            and (expected not in ('version', 'help') or row['control_sha256'] == row['stdout_sha256'])
            and row['stdout_sha256'] != empty and row['observation'] in allowed)


def extension_cases(binary):
    return [observe(binary, probe) for probe in PROBES]


def check_probes(rows):
    ids = [identity(p)['case_id'] for p in PROBES]
    if len(ids) != len(set(ids)) or len(rows) != len(PROBES):
        raise ValueError('duplicate or missing extension evidence')
    fields = {'assertion_ok', 'observation', 'exit_code', 'stdout_sha256', 'stderr_sha256',
              'control_sha256', 'evidence_sha256'}
    for probe, row in zip(PROBES, rows):
        meta = identity(probe)
        hashes = ['stdout_sha256', 'stderr_sha256']
        if probe[3] in ('version', 'help'):
            hashes.append('control_sha256')
        if (not isinstance(row, dict) or row.keys() != fields | meta.keys()
                or any(row[k] != v for k, v in meta.items()) or type(row['exit_code']) is not int
                or ('control_sha256' not in hashes and row['control_sha256'] is not None)
                or row['observation'] not in ('other', 'rejected', 'version', 'help', 'json-ok', 'json-low',
                                               'table-ok', 'table-low')
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k]) for k in hashes)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})
                or row['assertion_ok'] is not valid(row, probe[3])):
            raise ValueError('invalid extension evidence: ' + meta['case_id'])
