"""Stage the exact local Cargo outputs. Never infer a binary from a target directory."""
from contextlib import contextmanager
import json
from pathlib import Path
import subprocess
import tempfile
import tomllib

from .profiles import HERE, ROOT, file_hash, unique
from candidate import build_env, candidate, revision
from scripts.parity.matrix import _verify_rust_build

CLI = 'rust-paseo'
HELPER = 'rp13l-registration'
DAEMON = 'paseo-daemon'
TUI = 'paseo_tui'
SDK = ROOT / 'sdk/rust'
STATUS = 'status'
SOURCES = {STATUS: (SDK, 'examples/status.rs'),
           CLI: (ROOT / 'crates/paseo-cli', 'src/main.rs'),
           DAEMON: (ROOT / 'crates/paseo-daemon', 'src/main.rs'),
           TUI: (ROOT / 'crates/paseo-cli', 'examples/paseo_tui/main.rs'),
           HELPER: (HERE / 'registration', 'registration.rs')}


def verify_packages(workspace, helper):
    def key(row):
        return tuple(row.get(k) for k in ('name', 'version', 'source', 'checksum'))

    trusted = {key(r) for r in workspace if r.get('source') and r.get('checksum')}
    external = [key(r) for r in helper if r.get('source')]
    local = [r.get('name') for r in helper if not r.get('source')]
    if (local != [HELPER] or not external or len(set(external)) != len(external)
            or set(external) - trusted):
        raise ValueError('unreviewed registration helper dependency')


def verify_lock():
    verify_packages(*(tomllib.loads((folder / 'Cargo.lock').read_text())['package']
                      for folder in (ROOT, HERE / 'registration')))


def artifact(name, lines, *, joint=False):
    expected = {DAEMON,TUI} if name in (DAEMON,TUI) else {name}
    if joint:
        expected = {CLI, DAEMON, TUI}
        if name not in expected:
            raise ValueError('unknown workspace product')
    paths = {}
    finished = False
    for line in lines:
        row = json.loads(line, object_pairs_hook=unique)
        if finished:
            raise ValueError('multiple Cargo streams')
        if row['reason'] == 'build-finished':
            if row['success'] is not True:
                raise ValueError('unsuccessful build')
            finished = True
        if row['reason'] != 'compiler-artifact' or not row.get('executable'):
            continue
        target = row['target']
        key = target['name']
        if key not in expected or key in paths:
            raise ValueError('unexpected or duplicate Cargo output')
        folder, source = SOURCES[key]
        if (target['kind'] != ['example' if key in (TUI, STATUS) else 'bin']
                or target['src_path'] != str(folder / source)
                or row['manifest_path'] != str(folder / 'Cargo.toml')):
            raise ValueError('unexpected worktree or target')
        path = paths[key] = Path(row['executable'])
        if not path.is_absolute() or path.name != key:
            raise ValueError('wrong Cargo executable')
    if not finished or paths.keys() != expected:
        raise ValueError('incomplete Cargo stream')
    return paths[name]


@contextmanager
def pin(name, log, *, joint=False):
    with log.open('rb') as stream:
        path = artifact(name, stream, joint=joint)
    if name in (CLI, DAEMON):
        rev = _verify_rust_build(path, log, ROOT, cli=name == CLI)
    else:
        rev = revision()
    folder, source = SOURCES[name]
    inputs = [folder / source, folder / 'Cargo.toml']
    if name in (CLI, HELPER):
        inputs.extend([ROOT / 'crates/paseo-cli/src/args.rs', ROOT / 'crates/paseo-cli/src/client.rs'])
    if name == HELPER:
        inputs.append(folder / 'sdk.rs')
    if name in (HELPER, STATUS):
        inputs.extend(SDK / 'src' / f'{module}.rs'
                      for module in ('lib', 'client', 'directory', 'transport', 'wire'))
    lock = (folder if name in (HELPER, STATUS) else ROOT) / 'Cargo.lock'
    if any(p.stat().st_mtime_ns > log.stat().st_mtime_ns for p in [*inputs, lock, path]):
        raise ValueError('stale Cargo artifact')
    deps = {Path(dep).resolve() for dep in path.with_suffix('.d').read_text().splitlines()[0].split()[1:]}
    if any(p not in deps for p in inputs if p.suffix == '.rs'):
        raise ValueError('Cargo dependencies refer to another worktree')
    with candidate(path) as (binary, identity):
        if file_hash(path) != identity['sha256']:
            raise ValueError('candidate replaced during staging')
        identity.update(source='queued', git_sha=rev, lock_sha256=file_hash(lock))
        yield binary, identity
        if file_hash(binary) != identity['sha256'] or revision() != rev:
            raise ValueError('candidate or source changed during audit')


def queued_env():
    # The PATH shim can offload CLI builds before the local Cargo queue sees
    # FORCE_LOCAL. pin() requires a Cargo stream from this exact worktree.
    return dict(build_env(), BUILD_FARM_ADMIN_LOCAL='1', RUST_PASEO_FORCE_LOCAL='1',
                RUST_PASEO_ISOLATE_HEAVY_WORKTREES='0')


@contextmanager
def queued_log(args):
    with tempfile.TemporaryDirectory(prefix='rp13l-build-') as tmp:
        log = Path(tmp) / 'cargo.jsonl'
        with log.open('xb') as out:
            subprocess.run(['cargo', 'build', '--offline', '--locked', *args,
                            '--message-format=json-render-diagnostics'], check=True,
                           cwd=ROOT, env=queued_env(), stdout=out)
        yield log


@contextmanager
def queued(name):
    if name == HELPER:
        verify_lock()
    args = {STATUS: ['--manifest-path', str(SDK / 'Cargo.toml'), '--example', STATUS],
            CLI: ['-p', 'paseo-cli', '--bin', CLI],
            HELPER: ['--manifest-path', str(HERE / 'registration/Cargo.toml')]}[name]
    with queued_log(args) as log, pin(name, log) as pinned:
        yield pinned


@contextmanager
def workspace():
    args = ['-p', 'paseo-cli', '-p', DAEMON, '--bin', CLI, '--bin', DAEMON, '--example', TUI]
    with (queued_log(args) as log, pin(CLI, log, joint=True) as cli,
          pin(DAEMON, log, joint=True) as daemon, pin(TUI, log, joint=True) as tui):
        yield {CLI: cli, DAEMON: daemon, TUI: tui}
