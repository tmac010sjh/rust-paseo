"""Cross-check Cargo's package and target inventory against fresh build artifacts."""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

from common import HERE, PROFILE_PATTERN, ROOT, ROOT_PACKAGES, SDK, Invalid, disk, require, run


@dataclass
class Build:
    library: Path
    programs: dict
    tests: dict
    fixture_bins: dict
    source: Path
    manifest: Path
    command: list


def cargo_env(tmp, tools):
    env = dict(os.environ)
    require(not any(env.get(k) == '1' for k in ('RUST_PASEO_QUEUE_ACTIVE', 'RUST_PASEO_QUEUE_BYPASS')),
            'start coverage outside any cargo compile slot')
    for k in ('RUSTC_WRAPPER', 'RUSTC_WORKSPACE_WRAPPER', 'RUSTC_BOOTSTRAP', 'RUSTFLAGS',
              'CARGO_ENCODED_RUSTFLAGS', 'CARGO_BUILD_BUILD_DIR', 'LLVM_PROFILE_FILE'):
        env.pop(k, None)
    env.update(CARGO_TARGET_DIR=str(tmp / 'cargo'), CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3',
               CARGO_PROFILE_TEST_DEBUG='0', CARGO_PROFILE_DEV_DEBUG='0',
               RUSTC=str(tools.rustc), PYTHONDONTWRITEBYTECODE='1', CARGO_NET_OFFLINE='true')
    return env


def queue():
    common = Path(run('git', 'rev-parse', '--path-format=absolute', '--git-common-dir'))
    path = common.parent / 'scripts/cargo-queued'
    if not path.is_file():
        path = Path(shutil.which('cargo') or '')
        require(path.parent.name == 'build-queue', 'queued cargo is required')
    return path


def inventory(env):
    result = {}
    for root, names in ((ROOT, ROOT_PACKAGES), (ROOT / 'sdk/rust', (SDK,))):
        data = json.loads(run(queue(), 'metadata', '--locked', '--offline', '--no-deps',
                              '--format-version=1', '--manifest-path', root / 'Cargo.toml', env=env))
        require(Path(data['workspace_root']) == root, 'wrong workspace')
        members = set(data['workspace_members'])
        require(members == {p['id'] for p in data['packages']}, 'incomplete metadata')
        found = set()
        for p in data['packages']:
            name = p['name']
            manifest = Path(p['manifest_path'])
            if name == 'vt100' and manifest == ROOT / 'vendor/vt100/Cargo.toml':
                continue  # Local path dependency auto-enrolled by Cargo, not a Paseo crate.
            package = root if name == SDK else root / 'crates' / name
            require(name in names and name not in result and manifest == package / 'Cargo.toml',
                    'unexpected or duplicate workspace member: ' + name)
            found.add(name)
            result[name] = p
        require(found == set(names), 'missing package in ' + str(root.relative_to(ROOT)))
    return result


QUEUE_SECONDS = 7200
BUILD_SECONDS = 2400


def build_budget(status, pid, elapsed, confirmed=0):
    """Return phase, credited wait and remaining seconds for this wrapper only."""
    for group in ('active', 'waiters', 'pending'):
        for record in status.get(group, []):
            if record.get('pid') != pid:
                continue
            active = group == 'active'
            wait = record.get('waited_sec' if active else 'waiting_sec')
            if type(wait) not in (int, float) or not 0 <= wait <= elapsed + 1:
                continue
            wait = min(wait, elapsed)
            if not active or wait > QUEUE_SECONDS:
                return 'queue', wait, min(QUEUE_SECONDS, BUILD_SECONDS + wait) - elapsed
            return 'compile', wait, BUILD_SECONDS + wait - elapsed
    # A missing status cannot grant new time. Keep only observed queue time.
    return 'unknown', confirmed, BUILD_SECONDS + confirmed - elapsed


def queue_status(wrapper, env):
    if wrapper.name == 'cargo-queued':
        try:
            return json.loads(run(wrapper, '--status', '--json', env=env, timeout=10))
        except (Invalid, OSError, ValueError, subprocess.TimeoutExpired):
            pass
    return {}


def queued_build(cmd, env):
    started = time.monotonic()
    phase, wait, left = 'unknown', 0, BUILD_SECONDS
    with subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as proc:
        try:
            while left > 0:
                try:
                    out, err = proc.communicate(timeout=left if phase == 'compile' else min(60, left))
                    return subprocess.CompletedProcess(cmd, proc.returncode, out, err)
                except subprocess.TimeoutExpired:
                    if phase == 'compile':
                        break
                    status = queue_status(cmd[0], env)
                    elapsed = time.monotonic() - started
                    phase, wait, left = build_budget(status, proc.pid, elapsed, wait)
                    print(f'queued cargo: phase={phase}, wait={wait:.0f}s, elapsed={elapsed:.0f}s',
                          flush=True)
            raise Invalid(f'queued cargo timed out: phase={phase}, wait={wait:.0f}s, '
                          f'elapsed={time.monotonic() - started:.0f}s')
        except BaseException:
            # Let cargo-queued forward SIGTERM to its separate Cargo process group.
            proc.terminate()
            try:
                proc.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
            raise


def compile_json(env, *args):
    cmd = [queue(), *args, '--offline', '--locked', '--target-dir', env['CARGO_TARGET_DIR'],
           '--message-format=json-render-diagnostics']
    proc = queued_build(cmd, env)
    messages = [json.loads(line) for line in proc.stdout.splitlines()]
    if proc.returncode:
        # Keep error identifiers and locations, never arbitrary build script output.
        errors = re.findall(r'(?:error\[E\d+\]|[\w/-]+\.rs:\d+:\d+|error: failed to download `[\w .-]+`'
                            r'|\w+Error: [\w ,()]+|could not compile `[\w-]+`[^\n]{0,60})', proc.stderr)
        raise Invalid(f'queued cargo {args[0]} exited {proc.returncode}: {errors[:6]}')
    require(messages and messages[-1] == {'reason': 'build-finished', 'success': True},
            'missing cargo build completion')
    return [m for m in messages if m['reason'] == 'compiler-artifact']


def artifact_path(path, target, start):
    p = Path(path)
    require(p.resolve().is_relative_to(target) and p.is_file() and p.stat().st_size
            and p.stat().st_mtime_ns >= start, f'empty, old or external artifact: {p.name}')
    return p


def release_harnesses(tests, tmp):
    """Only retire this run's already-exported harnesses, never a shared target."""
    target = tmp / 'cargo'
    paths = list(tests.values())
    require(target.resolve() == target and len(set(paths)) == len(paths) and
            all(p.resolve() == p and p.is_relative_to(target) and p.is_file() for p in paths),
            'invalid harness cleanup scope')
    size = sum(p.stat().st_size for p in paths)
    for path in paths:
        path.unlink()
    # The next package uses a different workspace wrapper fingerprint; it
    # cannot benefit from this package's incremental codegen units.
    incremental = target / 'debug/incremental'
    if incremental.is_dir():
        require(incremental.resolve() == incremental, 'external incremental cache')
        shutil.rmtree(incremental)
    return size


# The pending password handshake and the 60-peer WebSocket broadcast have
# fixed deadlines. Only these uninstrumented dependencies get optimized.
OPTIMIZED_DEPENDENCIES = {
    'paseo-daemon': ('bcrypt', 'blowfish', 'serde_json', 'tungstenite'),
}


def package_test_command(name, manifest):
    args = ['test', '--no-run', '--tests', '-p', name]
    for dependency in OPTIMIZED_DEPENDENCIES.get(name, ()):
        args.extend(['--config', f'profile.test.package.{dependency}.opt-level=2'])
    return [*args, '--manifest-path', str(manifest)]


def build(package, directory, env):
    name = package['name']
    manifest = Path(package['manifest_path'])
    source = manifest.parent / 'src'
    disk(directory, 10 if name in (SDK, 'paseo-daemon', 'paseo-cli') else 3)
    # A different wrapper path per package also gives Cargo a separate fingerprint
    # for each workspace build. Registry crates stay reusable inside this run.
    wrapper = directory / 'rustc-cov'
    wrapper.symlink_to(HERE / 'instrument.py')
    raw = directory / 'raw'
    raw.mkdir()
    fallback = json.dumps(str(raw / PROFILE_PATTERN))
    run('cc', '-x', 'c', '-c', '-o', directory / 'filename.o', '-',
        stdin=f'const char cov_output[] = {fallback};\n', strict=True)
    env = dict(env, RUSTC_WORKSPACE_WRAPPER=str(wrapper), COVERAGE_PACKAGE=name,
               COVERAGE_DIR=str(directory))
    expected = set()
    for t in package['targets']:
        kind, = t['kind']
        src = Path(t['src_path'])
        if kind == 'example' and not t['test']:
            continue
        require(kind in ('lib', 'bin', 'test'), 'unknown target type ' + kind)
        if kind in ('lib', 'bin'):
            require(src.is_relative_to(source) or (name == 'paseo-relay' and
                    src == manifest.parent / 'tests/support/interop.rs'), 'unknown non-src target')
            expected.add((kind, t['name'], False, src))
        if t['test']:
            expected.add((kind, t['name'], True, src))
    # --tests includes library/bin harnesses plus each integration test. Cargo
    # builds the non-test lib and the binaries referenced by integrations too.
    cmd = package_test_command(name, manifest)
    start = time.time_ns()
    target = Path(env['CARGO_TARGET_DIR'])
    libs, programs, tests, fixture_bins = [], {}, {}, {}
    artifacts = compile_json(env, *cmd)
    for dep in OPTIMIZED_DEPENDENCIES.get(name, ()):
        levels = {a['profile']['opt_level'] for a in artifacts
                  if a['target']['name'] == dep and a['target']['kind'] == ['lib']}
        require(levels == {'2'}, f'unexpected test profile for {dep}')
    for a in artifacts:
        if a['package_id'] != package['id']:
            continue
        require(a['profile']['opt_level'] == '0', 'unexpected optimization on measured target')
        t = a['target']
        kind, = t['kind']
        src = Path(t['src_path'])
        key = (kind, t['name'], a['profile']['test'], src)
        require(not a['fresh'] and key in expected, 'old, repeated or unexpected target ' + str(key[:3]))
        expected.remove(key)
        if a['profile']['test']:
            tests[kind + ':' + t['name']] = artifact_path(a['executable'], target, start)
        elif kind == 'bin':
            dest = programs if src.is_relative_to(source) else fixture_bins
            dest[t['name']] = artifact_path(a['executable'], target, start)
        else:
            libs.extend(artifact_path(f, target, start) for f in a['filenames'] if f.endswith('.rlib'))
    require(not expected and len(libs) == 1 and tests, f'{name} missing targets: {sorted(expected)}')
    return Build(libs[0], programs, tests, fixture_bins, source, manifest, cmd)
