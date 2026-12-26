"""Run the exact Cargo artifacts off-slot and merge each package's raw counters."""

from contextlib import suppress
import importlib.util
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import stat
import subprocess
import tempfile
import time

from build import compile_json
from common import PROFILE_PATTERN, ROOT, Invalid, disk, require, run


def usable_runtime(path):
    """Offline peers are executables; never put their state in a shared directory."""
    try:
        info = path.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or
                stat.S_IMODE(info.st_mode) != 0o700 or path.resolve() != path):
            return False
        if info.st_dev == Path('/dev/shm').stat().st_dev:
            return False
        space = os.statvfs(path)
        return (not space.f_flag & (os.ST_RDONLY | os.ST_NOEXEC) and
                space.f_bavail * space.f_frsize >= 64 * 2**20)
    except OSError:
        return False


def fixture_parent(package, name):
    # Keep short RPC, handshake and supervisor deadlines independent of Cargo disk flushes.
    # This choice is made once before launch. Never rerun a failed test elsewhere.
    if (package, name) in {('paseo-cli', 'test:live'), ('paseo-cli', 'test:lifecycle'),
                           ('paseo-daemon', 'test:password_management'),
                           ('paseo-daemon', 'test:provider_startup')}:
        runtime = Path('/run/user') / str(os.getuid())
        if usable_runtime(runtime):
            return runtime
    return Path('/tmp')


def isolated_env(home, bindir):
    return {'HOME': str(home), 'PASEO_HOME': str(home / 'paseo'), 'TMPDIR': str(home),
            'PATH': f'{bindir}:/usr/bin:/bin', 'LANG': 'C.UTF-8', 'GIT_CONFIG_NOSYSTEM': '1',
            'GIT_CEILING_DIRECTORIES': str(home), 'PYTHONDONTWRITEBYTECODE': '1',
            'CARGO_NET_OFFLINE': 'true'}


# The lifecycle harness shares a single success() assertion across many CLI
# commands. Never print its stderr: even an RPC error code may be peer supplied.
LIFECYCLE_CODES = frozenset('''
    AGENT_NOT_FOUND AGENT_RUNNING AGENT_TURN_FAILED CONNECT_TIMEOUT DAEMON_BUSY
    DAEMON_CONNECTION_LOST DAEMON_CONNECTION_REFUSED DAEMON_FOREIGN_INSTANCE
    DAEMON_HOME_ERROR DAEMON_INSTANCE_READ_FAILED DAEMON_INVALID_INSTANCE
    DAEMON_NOT_READY DAEMON_NOT_RUNNING DAEMON_RECOVERING DAEMON_REPLACED
    DAEMON_REQUEST_FAILED DAEMON_REQUEST_TIMEOUT DAEMON_SIGNAL_FAILED
    DAEMON_START_FAILED DAEMON_UNREACHABLE PROTOCOL_ERROR STOP_NOT_CONFIRMED
'''.split())


def lifecycle_codes(out):
    codes = re.findall(rb'^CLI failed: \{\s*"error":\s*\{\s*"code":\s*"([A-Z_]{1,48})"', out, re.M)
    labels = (value.decode('ascii') for value in codes[:5])
    return [code if code in LIFECYCLE_CODES else 'unknown' for code in labels]


# check_failure prints a whole RPC response. Read only the failed exit case's
# payload.error and report a fixed label from failure_diagnostics::startup_summary.
EXIT_CASE = b'provider_startup_tests::startup_pre_handshake_exit_preserves_safe_stderr_and_code'
EXIT_RESPONSE = re.compile(
    rb"^thread '" + re.escape(EXIT_CASE) + rb"' [^\n]*panicked at [^\n]*provider_startup_tests\.rs:\d+:\d+:\n"
    rb'(?:pi|claude|codex|antigravity)/exit: (\{[^\n]{1,16384}\})$', re.M)
STARTUP_CATEGORIES = frozenset('''
    resource_exhausted spawn_failed exited killed terminated timeout protocol io stopped preparation
'''.split())


def startup_category(out):
    match = EXIT_RESPONSE.search(out)
    if match:
        try:
            error = json.loads(match[1])['payload']['error']
        except (KeyError, TypeError, ValueError, RecursionError):
            return 'unknown'
        if isinstance(error, str):
            label = re.match(r'Provider startup failed \[([a-z_]{1,32}); correlation_id=', error)
            if label and label[1] in STARTUP_CATEGORIES:
                return label[1]
    return 'unknown'


# Match only the exact assert_eq! label and expected value, never a peer log.
PROMPT_COUNT = re.compile(
    rb'^assertion `left == right` failed: two invalid runs get 3 attempts each; empty and timeout get one\n'
    rb'  left: ([0-9]{1,3})\n right: 8$', re.M)


# Only completed serial libtest rows count as progress, never arbitrary output.
COMPLETED = re.compile(rb'^test [A-Za-z0-9_:]+(?: - should panic)? \.\.\. '
                       rb'(?:ok|FAILED|ignored(?:, [^\n]*)?)\n', re.M)
SUITE_SECONDS = 360
DAEMON_LIB_SECONDS = 1200


def collect(proc, name, seconds, idle_seconds):
    started = last = reported = time.monotonic()
    hard = started + seconds
    out = bytearray()
    completed = offset = 0
    with selectors.DefaultSelector() as stream:
        stream.register(proc.stdout, selectors.EVENT_READ)
        while True:
            deadline = min(hard, last + idle_seconds)
            left = deadline - time.monotonic()
            if left <= 0 or not stream.select(left):
                break
            chunk = proc.stdout.read1(65536)
            if time.monotonic() >= deadline:
                break
            if not chunk:
                # Even a process that closes stdout early must finish in time.
                try:
                    proc.wait(timeout=deadline - time.monotonic())
                except subprocess.TimeoutExpired:
                    break
                return bytes(out)
            out.extend(chunk)
            end = out.rfind(b'\n', offset) + 1
            if end:
                count = len(COMPLETED.findall(out, offset, end))
                offset = end
                if count:
                    completed += count
                    last = time.monotonic()
                    if last - reported >= 60:
                        print(f'{name}: completed={completed}, elapsed={last - started:.0f}s', flush=True)
                        reported = last
    kind = 'total' if deadline == hard else 'no progress'
    raise Invalid(f'{name} timed out ({kind}): completed={completed}, '
                  f'elapsed={time.monotonic() - started:.1f}s, limit={seconds}s, idle={idle_seconds}s')


def suite(name, exe, env, seconds=None, *, idle_seconds=SUITE_SECONDS):
    if seconds is None:
        seconds = DAEMON_LIB_SECONDS if name == 'lib:paseo_daemon' else SUITE_SECONDS
    with subprocess.Popen([exe, '--test-threads=1', '--format=pretty'], cwd=env['HOME'], env=env,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          start_new_session=True) as proc:
        try:
            out = collect(proc, name, seconds, idle_seconds)
        except BaseException:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            raise
    # Never log assertion text: it can contain temporary credentials or fixture content.
    match = re.findall(rb'^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; '
                       rb'0 measured; 0 filtered out;', out, re.M)
    failures = re.findall(rb'^test ([a-zA-Z0-9_:]+) \.\.\. FAILED$', out, re.M)
    locations = re.findall(rb"^thread '[^\n]*?' [^\n]*?panicked at [^\n]*?([a-z_0-9]+\.rs:\d+:\d+)",
                           out, re.M)
    if proc.returncode or len(match) != 1 or failures:
        detail = f', cli_codes={lifecycle_codes(out)}' if name == 'test:lifecycle' else ''
        if name == 'test:live' and (count := PROMPT_COUNT.search(out)):
            detail = f', structured_prompts={int(count[1])}, expected=8'
        if name in ('test:provider_startup', 'lib:paseo_daemon') and EXIT_CASE in failures:
            detail = f', startup_category={startup_category(out)}'
        raise Invalid(f'{name} failed ({proc.returncode}); tests={failures[:5]}, '
                      f'locations={locations[:5]}{detail}')
    passed, ignored = map(int, match[0])
    # This explicit disk benchmark has only #[ignore] tests. Its harness must
    # still exist and run; like normal cargo test, do not opt into 1M-row I/O.
    manual_only = name == 'test:timeline_scale' and ignored > 0
    require(passed or manual_only or not name.startswith('test:'), f'{name} empty integration suite')
    return {'passed': passed, 'ignored': ignored}


def counterless_bin(name, exe, result, programs):
    # libtest replaces main. A bin with no unit tests can retain LLVM maps
    # without any live counters. Its real executable is checked separately.
    if (not name.startswith('bin:') or name[4:] not in programs or
            result != {'passed': 0, 'ignored': 0}):
        return False
    sections = run('readelf', '-SW', exe, strict=True).split()
    return ('__llvm_covmap' in sections and '__llvm_prf_cnts' not in sections and
            '__llvm_prf_data' not in sections)


def sdk_fixture(env, directory):
    """Use the SDK's own isolated daemon lifecycle and its required-test checks."""
    fixture = directory / 'fixture'
    fixture.mkdir()
    for name, args in [('status', ['--manifest-path', ROOT / 'sdk/rust/Cargo.toml', '--example', 'status']),
                       ('paseo-daemon', ['-p', 'paseo-daemon', '--bin', 'paseo-daemon'])]:
        built = compile_json(env, 'build', *args)
        exe, = [a['executable'] for a in built if a['target']['name'] == name and a['executable']]
        require(Path(exe).resolve().is_relative_to(env['CARGO_TARGET_DIR']), 'external fixture')
        os.link(exe, fixture / name)
    spec = importlib.util.spec_from_file_location('sdk_verify', ROOT / 'sdk/rust/verify.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def isolated_daemon(exe, test_env):
        os.link(exe, fixture / 'daemon')
        # sdk/rust/tests/daemon.rs checks $HOME/daemon/paseo.pid and the
        # temporary credential at that exact location, not $HOME/paseo.
        test_env['PASEO_HOME'] = str(Path(test_env['HOME']) / 'daemon')
        return {'passed': module.run_real(fixture, test_env), 'ignored': 0}

    return isolated_daemon


def test_package(tools, build, directory, progress, sdk_runner=None):
    if sdk_runner:
        require('test:daemon' in build.tests, 'missing SDK real daemon integration suite')
    raw = directory / 'raw'
    require(not list(raw.iterdir()), 'pre-existing profile data')
    bindir = directory / 'bin'
    bindir.mkdir()
    node = shutil.which('node')
    if node:
        (bindir / 'node').symlink_to(node)
    results, batches = {}, []
    for name, exe in sorted(build.tests.items()):
        progress(name)
        disk(directory, 1)
        start = time.time_ns()
        started = time.monotonic_ns()
        parent = fixture_parent(build.manifest.parent.name, name)
        home_kind = 'tmp' if parent == Path('/tmp') else 'user-runtime'
        if home_kind == 'user-runtime':
            print(f'{name}: fixture_home={home_kind}', flush=True)
        with tempfile.TemporaryDirectory(prefix='home-', dir=parent) as tmp:
            env = isolated_env(Path(tmp), bindir)
            env['LLVM_PROFILE_FILE'] = str(raw / PROFILE_PATTERN)
            if sdk_runner and name == 'test:daemon':
                result = dict(sdk_runner(exe, env), isolated_daemon=True, status_example=True)
            else:
                result = suite(name, exe, env)
        elapsed_ms = (time.monotonic_ns() - started) // 1_000_000
        profiles = sorted(raw.glob('*.profraw'))
        if not profiles and counterless_bin(name, exe, result, build.programs):
            results[name] = dict(result, raw_profiles=0, counterless_bin_harness=True,
                                 elapsed_ms=elapsed_ms)
            continue
        require(profiles and all(p.stat().st_mtime_ns >= start for p in profiles),
                f'{name}: stale or missing raw profile')
        merged = directory / f'part-{len(batches)}.profdata'
        tools.merge(profiles, merged)
        batches.append(merged)
        if build.manifest.parent.name == 'paseo-daemon' and name in (
                'test:password_management', 'test:provider_startup', 'test:transport_backpressure'):
            print(f"{name}: passed={result['passed']}, ignored={result['ignored']}, "
                  f"elapsed_ms={elapsed_ms}", flush=True)
        results[name] = dict(result, raw_profiles=len(profiles), elapsed_ms=elapsed_ms,
                             fixture_home=home_kind)
        for p in profiles:
            p.unlink()
    require(sum(t['passed'] for t in results.values()) > 0, 'no tests passed')
    require(not list(raw.iterdir()), 'unconsumed or late profile data')
    profile = directory / 'package.profdata'
    tools.merge(batches, profile)
    for part in batches:
        part.unlink()
    return results, profile
