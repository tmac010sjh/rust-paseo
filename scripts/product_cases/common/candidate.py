"""Pin the exact candidate for the lifetime of a run, even with a shared target."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
SHARED = Path('/home/ubuntu/ws/project/rust-paseo/target/shared-dev')


def revision():
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=ROOT, stderr=subprocess.DEVNULL).strip()
    if git('status', '--porcelain', '--', 'Cargo.toml', 'Cargo.lock', 'crates', '.cargo', 'rust-toolchain*'):
        raise ValueError('dirty Cargo inputs: commit them or pass --binary explicitly')
    return git('rev-parse', '--verify', 'HEAD').decode('ascii')


def build_env():
    # Let the PATH queue apply its worktree cache policy to the shared default.
    # An explicit --target-dir would bypass that policy and can select stale
    # cross-branch crate artifacts. Never guess the output path.
    # Keep this build on the local queue. Its optional sccache wrapper can
    # reject rustc -vV even when the incremental opt-in is present.
    env = dict(os.environ, CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3', SCCACHE_ALLOW_INCREMENTAL='1',
               RUST_PASEO_OFFLOAD='0', RUST_PASEO_DISABLE_SCCACHE='1')
    if SHARED.is_dir() and ROOT.is_relative_to(SHARED.parent):
        env['CARGO_TARGET_DIR'] = str(SHARED)
    return env


def build():
    cmd = ['cargo', 'build', '--locked', '-p', 'paseo-cli', '--bin', 'rust-paseo',
           '--message-format=json-render-diagnostics']
    proc = subprocess.run(cmd, cwd=ROOT, env=build_env(), stdout=subprocess.PIPE)
    if proc.returncode:
        raise RuntimeError(f'queued cargo build failed ({proc.returncode})')
    for line in reversed(proc.stdout.splitlines()):
        if not line.startswith(b'{'):
            continue
        record = json.loads(line)
        if (record.get('reason') == 'compiler-artifact' and record['target']['name'] == 'rust-paseo'
                and record.get('executable')):
            return Path(record['executable'])
    raise RuntimeError('no executable artifact from queued build')


@contextmanager
def candidate(path):
    revision_id = None
    if path is None:
        revision_id = revision()
        path = build()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError('candidate must be an executable file')
    with tempfile.TemporaryDirectory(prefix='rp13b-binary-') as temp:
        private = Path(temp) / path.name
        with path.open('rb') as src, private.open('xb') as dst:
            before = os.fstat(src.fileno())
            shutil.copyfileobj(src, dst)
        after = path.stat()
        if not os.path.samestat(before, after) or before.st_mtime_ns != after.st_mtime_ns:
            raise RuntimeError('candidate changed while staging')
        if revision_id and revision_id != revision():
            raise RuntimeError('worktree changed during queued build')
        private.chmod(0o500)
        with private.open('rb') as stream:
            sha = hashlib.file_digest(stream, 'sha256').hexdigest()
        yield private, {'source': 'queued' if revision_id else 'explicit',
                        'git_sha': revision_id, 'sha256': sha}
