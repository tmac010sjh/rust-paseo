"""rp-13d: produce a native candidate locally, or audit a caller's release bundle."""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile

from supervise import check, file_deadline, invoke, SmokeError

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'scripts/release'))
import pipeline

TRIPLES = {spec['triple']: key for key, spec in pipeline.TARGETS.items()}
BINARY = pipeline.BINARY


def native():
    machine = platform.machine()
    check(sys.platform == 'linux' and machine in pipeline.TARGETS, 'unsupported_native_architecture')
    return pipeline.TARGETS[machine]['triple']


def sha256(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


@file_deadline()
def snapshot(archive, dest, expected=None):
    try:
        info = archive.lstat()
    except OSError as error:
        raise SmokeError('archive_unavailable') from error
    check(stat.S_ISREG(info.st_mode), 'archive_not_regular')
    check(0 < info.st_size <= pipeline.MAX_BINARY_SIZE + 4 * 1024 * 1024, 'archive_size')
    with os.fdopen(os.open(archive, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as src:
        check(os.path.samestat(info, os.fstat(src.fileno())), 'archive_changed')
        with dest.open('xb') as out:
            shutil.copyfileobj(src, out, 1024 * 1024)
        check(dest.stat().st_size == info.st_size and os.fstat(src.fileno()).st_mtime_ns == info.st_mtime_ns,
              'archive_changed')
    digest = sha256(dest)
    check(expected is None or digest == expected, 'archive_sha256_mismatch')
    return digest


@file_deadline()
def install(archive, digest, sha, triple, destination):
    """Only ever unpack the private snapshot, using a fixed allowlist, never tar paths."""
    check(re.fullmatch('[0-9a-f]{40}', sha), 'invalid_commit')
    check(triple in TRIPLES, 'unsupported_target')
    check(triple == native(), 'native_runner_required')
    artifact = dict(path=archive, target=TRIPLES[triple], triple=triple, sha256=digest)
    try:
        # Same ELF, BUILD, member, gzip trailer and full stream checks as release.
        details = pipeline.validate_artifact({'source_commit': sha}, artifact)
    except (pipeline.PipelineError, pipeline.deploy.DeployError) as error:
        raise SmokeError('archive_audit_failed') from error
    destination.mkdir(mode=0o700)
    with tarfile.open(archive, 'r|gz') as bundle:
        for item in bundle:
            check(item.name in pipeline.RELEASE_MEMBERS and item.type in (tarfile.REGTYPE, tarfile.AREGTYPE)
                  and not item.issparse(), 'unsafe_member')
            check(item.mode == (0o755 if item.name == BINARY else 0o644), 'unsafe_member_mode')
            path = destination / item.name
            with bundle.extractfile(item) as stream, path.open('xb') as out:
                shutil.copyfileobj(stream, out, 1024 * 1024)
            path.chmod(item.mode)
            info = path.lstat()
            check(stat.S_ISREG(info.st_mode) and info.st_size == item.size and
                  stat.S_IMODE(info.st_mode) == item.mode, 'member_stat')
            if item.name in ('LICENSE', 'NOTICE'):
                check(path.read_bytes() == (ROOT / item.name).read_bytes(), 'resource_mismatch')
    check({p.name for p in destination.iterdir()} == pipeline.RELEASE_MEMBERS, 'missing_member')
    check(sha256(destination / BINARY) == details['binary_sha256'], 'unpacked_digest')
    return details['binary_sha256']


@file_deadline()
def package(binary, output, sha, triple):
    """Match the release.yml layout including its optional Ref line."""
    check(binary.is_file() and not binary.is_symlink() and os.access(binary, os.X_OK), 'candidate_missing')
    build = f'Source commit: {sha}\nTarget: {triple}\nRef: local-verification\n'.encode()
    with tarfile.open(output, 'w:gz', compresslevel=1) as archive:
        meta = tarfile.TarInfo('BUILD.txt')
        meta.size = len(build)
        archive.addfile(meta, io.BytesIO(build))
        for name, path in [(BINARY, binary), ('LICENSE', ROOT / 'LICENSE'), ('NOTICE', ROOT / 'NOTICE')]:
            member = tarfile.TarInfo(name)
            member.mode = 0o755 if name == BINARY else 0o644
            member.size = path.stat().st_size
            with path.open('rb') as stream:
                archive.addfile(member, stream)


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True,
                                   stderr=subprocess.DEVNULL, timeout=10).strip()


def checkout():
    return Path(git('rev-parse', '--path-format=absolute', '--git-common-dir')).parent


def check_sources(sha):
    check(git('rev-parse', 'HEAD') == sha, 'source_changed_during_build')
    check(not git('status', '--porcelain', '--', 'Cargo.toml', 'Cargo.lock', 'crates', '.cargo',
                  'LICENSE', 'NOTICE'), 'dirty_candidate_sources')


def build_candidate(directory, sha):
    flags = ('RUST_PASEO_QUEUE_BYPASS', 'RUST_PASEO_QUEUE_ACTIVE')
    check(all(os.getenv(key, '').strip() != '1' for key in flags), 'top_level_queue_required')
    repo = checkout()
    queue = repo / 'scripts/cargo-queued'
    if not queue.is_file():
        shim = shutil.which('cargo')
        check(shim and 'build-queue' in Path(shim).parts, 'compile_queue_unavailable')
        queue = Path(shim)
    check_sources(sha)
    target = repo / 'target/shared-dev'
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3',
               RUST_PASEO_ISOLATE_HEAVY_WORKTREES='0', CARGO_NET_OFFLINE='true')
    command = [str(queue), 'build', '--offline', '--locked', '-p', 'paseo-cli', '--bin', BINARY,
               '--message-format=json']
    result = invoke(command, cwd=ROOT, env=env, timeout=1800, build=True)
    check(result.returncode == 0, 'queued_build_failed')
    binary = target / 'debug' / BINARY
    # Never fall back to an old shared build or a PATH lookup on an empty build result.
    artifacts = [json.loads(line) for line in result.stdout.splitlines() if line.startswith(b'{')]
    check(any(row.get('reason') == 'compiler-artifact' and row.get('executable') == str(binary)
              and row.get('manifest_path') == str(ROOT / 'crates/paseo-cli/Cargo.toml')
              for row in artifacts), 'queued_artifact_missing')
    pinned = directory / BINARY
    with os.fdopen(os.open(binary, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as src, pinned.open('xb') as dest:
        info = os.fstat(src.fileno())
        check(stat.S_ISREG(info.st_mode) and info.st_mode & 0o111 and
              0 < info.st_size <= pipeline.MAX_BINARY_SIZE, 'invalid_queued_artifact')
        shutil.copyfileobj(src, dest, 1024 * 1024)
        check(dest.tell() == info.st_size and os.fstat(src.fileno()).st_mtime_ns == info.st_mtime_ns,
              'queued_artifact_changed')
    pinned.chmod(0o500)
    check_sources(sha)
    return pinned
