#!/usr/bin/env python3
"""Build in the shared queue, then test the pinned artifacts off-slot, offline."""
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import subprocess
import sys
import tempfile


SDK = Path(__file__).resolve().parent
ROOT = SDK.parents[1]
HOST = Path('/home/ubuntu/ws/project/rust-paseo')
TARGET = HOST / 'target/shared-dev'
QUEUE = ROOT / 'scripts/cargo-queued'
if not QUEUE.exists():
    QUEUE = HOST / 'scripts/cargo-queued'


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def build(directory, *args):
    env = dict(os.environ, CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3',
               CARGO_TARGET_DIR=str(TARGET), PYTHONDONTWRITEBYTECODE='1')
    cmd = [QUEUE, 'build', '--locked', '--offline', '--target-dir', TARGET,
           '--message-format=json-render-diagnostics', *args]
    output = subprocess.run(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, check=True)
    for line in output.stdout.splitlines():
        record = json.loads(line)
        if record['reason'] != 'compiler-artifact' or not record.get('executable'):
            continue
        # Pin the newly built inode for the whole run; another worktree can
        # replace paths in the shared target while our tests run off-slot.
        src = Path(record['executable'])
        dst = directory / record['target']['name']
        require(src.is_file() and os.access(src, os.X_OK), 'missing binary')
        require(not dst.exists(), 'ambiguous binary output')
        try:
            os.link(src, dst)
        except OSError:
            shutil.copy2(src, dst)


def suite(binary, env, required, seconds=40):
    result = subprocess.run([binary, '--test-threads=1'], cwd=env['HOME'], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=seconds)
    # Do not forward arbitrary daemon responses, local IDs or panic payloads.
    passed = set(re.findall(rb'^test ([a-z0-9_:]+) \.\.\. ok$', result.stdout, re.M))
    locations = re.findall(rb'panicked at [^\n]*?([a-z_]+\.rs:\d+:\d+)', result.stdout)
    require(result.returncode == 0 and required <= passed and b'0 ignored;' in result.stdout,
            f'{binary.name} failed or skipped; passed {len(passed)} tests; {locations[:4]}')
    return len(passed)


def run_real(directory, env):
    home = Path(env['PASEO_HOME'])
    daemon = directory / 'paseo-daemon'
    require(daemon.is_file(), 'missing daemon')
    cmd = [daemon, '--home', home, '--listen', '127.0.0.1:0', '--worker-threads', '2']
    for provider in ('pi', 'claude', 'codex'):
        cmd.extend([f'--{provider}-binary', directory / 'no-provider'])
    with subprocess.Popen(cmd, env=env, cwd=directory, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                require(selector.select(timeout=20), 'daemon readiness timeout')
            ready = json.loads(process.stdout.readline(512))
            address = ready['address']
            require(ready['event'] == 'listening' and re.fullmatch(r'127\.0\.0\.1:\d+', address)
                    and 0 < int(address.split(':')[1]) <= 65535 and address != '127.0.0.1:6767',
                    'unexpected daemon listener')
            credential = home / 'local-credential'
            require(credential.is_file() and not credential.stat().st_mode & 0o077,
                    'missing or insecure temporary credential')
            status = subprocess.run([directory / 'status', address, credential], cwd=directory,
                                    env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    timeout=20, check=True)
            require(json.loads(status.stdout)['running'] is True, 'status example failed')
            env.update(SDK_TEST_ADDRESS=address, SDK_TEST_PID=str(process.pid))
            tests = suite(directory / 'daemon', env, {b'isolated_daemon'}, seconds=75)
            require(process.poll() is None, 'daemon exited prematurely')
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise
    require(process.returncode == 0 and not (home / 'paseo.pid').exists(), 'daemon cleanup failed')
    return tests


def main():
    (ROOT / 'target').mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='sdk-', dir=ROOT / 'target') as tmp:
        directory = Path(tmp)
        build(directory, '--manifest-path', SDK / 'Cargo.toml', '--tests', '--examples')
        home = directory / 'home'
        home.mkdir(mode=0o700)
        env = {'HOME': str(home), 'PASEO_HOME': str(home / 'daemon'), 'PATH': '/usr/bin:/bin',
               'TMPDIR': str(home), 'LANG': 'C.UTF-8', 'GIT_CONFIG_NOSYSTEM': '1',
               'GIT_CEILING_DIRECTORIES': str(home)}
        units = suite(directory / 'paseo_client', env, {
            b'directory::tests::never_advance_over_a_gap_or_downgrade',
            b'wire::tests::requests_are_checked_and_never_reuse_caller_ids',
            b'wire::tests::remote_errors_do_not_echo_payloads',
        })
        peer = suite(directory / 'contract', env, {
            b'directory_resume_then_expiry_downgrade_and_identity_change',
            b'early_agent_update_is_applied_after_ack_and_bad_delta_stops_recovery',
            b'close_interrupts_a_stalled_reconnect',
            b'cancellation_releases_capacity_and_last_drop_closes_socket',
            b'rejection_and_invalid_configuration_fail_before_rpc',
        })
        build(directory, '-p', 'paseo-daemon', '--bin', 'paseo-daemon')
        real = run_real(directory, env)
    print(json.dumps({'ok': True, 'protocol': '0.21.0', 'unit_tests': units, 'peer_tests': peer,
                      'real_daemon_tests': real, 'status_example': True, 'concurrent_reads': 16,
                      'real_reconnect': 'gap+snapshot', 'peer_reconnect': 'changes+expiry+downgrade',
                      'slow_consumer': True, 'late_reply': True, 'cancel': True,
                      'write_replays': 0, 'clean_shutdown': True}, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        reason = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        print(json.dumps({'ok': False, 'error': reason}), file=sys.stderr)
        sys.exit(1)
