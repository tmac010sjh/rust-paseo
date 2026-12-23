"""Run the exact Cargo artifacts off-slot and merge each package's raw counters."""

import importlib.util
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time

from build import compile_json
from common import PROFILE_PATTERN, ROOT, disk, require, run


def isolated_env(home, bindir):
    return {'HOME': str(home), 'PASEO_HOME': str(home / 'paseo'), 'TMPDIR': str(home),
            'PATH': f'{bindir}:/usr/bin:/bin', 'LANG': 'C.UTF-8', 'GIT_CONFIG_NOSYSTEM': '1',
            'GIT_CEILING_DIRECTORIES': str(home), 'PYTHONDONTWRITEBYTECODE': '1',
            'CARGO_NET_OFFLINE': 'true'}


def suite(name, exe, env, seconds=360):
    with subprocess.Popen([exe, '--test-threads=1', '--format=pretty'], cwd=env['HOME'], env=env,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          start_new_session=True) as proc:
        try:
            out, _ = proc.communicate(timeout=seconds)
        except BaseException:
            os.killpg(proc.pid, signal.SIGKILL)
            raise
    # Never log assertion text: it can contain temporary credentials or fixture content.
    match = re.findall(rb'^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; '
                       rb'0 measured; 0 filtered out;', out, re.M)
    failures = re.findall(rb'^test ([a-zA-Z0-9_:]+) \.\.\. FAILED$', out, re.M)
    locations = re.findall(rb'panicked at [^\n]*?([a-z_0-9]+\.rs:\d+:\d+)', out)
    require(proc.returncode == 0 and len(match) == 1 and not failures,
            f'{name} failed ({proc.returncode}); tests={failures[:5]}, locations={locations[:5]}')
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
        with tempfile.TemporaryDirectory(prefix='home-') as tmp:
            env = isolated_env(Path(tmp), bindir)
            env['LLVM_PROFILE_FILE'] = str(raw / PROFILE_PATTERN)
            if sdk_runner and name == 'test:daemon':
                result = dict(sdk_runner(exe, env), isolated_daemon=True, status_example=True)
            else:
                result = suite(name, exe, env)
        profiles = sorted(raw.glob('*.profraw'))
        if not profiles and counterless_bin(name, exe, result, build.programs):
            results[name] = dict(result, raw_profiles=0, counterless_bin_harness=True)
            continue
        require(profiles and all(p.stat().st_mtime_ns >= start for p in profiles),
                f'{name}: stale or missing raw profile')
        merged = directory / f'part-{len(batches)}.profdata'
        tools.merge(profiles, merged)
        batches.append(merged)
        results[name] = dict(result, raw_profiles=len(profiles))
        for p in profiles:
            p.unlink()
    require(sum(t['passed'] for t in results.values()) > 0, 'no tests passed')
    require(not list(raw.iterdir()), 'unconsumed or late profile data')
    profile = directory / 'package.profdata'
    tools.merge(batches, profile)
    for part in batches:
        part.unlink()
    return results, profile
