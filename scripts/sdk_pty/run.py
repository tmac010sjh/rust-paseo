"""Private, deadline-bound Linux supervisor for the official SDK and PTY host."""
import ctypes
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
CLI = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo'
MODULES = Path('/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules')
sys.path.insert(0, str(HERE.parent / 'artifact_pin'))
from pin import pinned_cli

interrupted = False


def interrupt(*_):
    # Do not raise between fork/exec and recording the owned Popen handle.
    global interrupted
    interrupted = True


def timeout(*_):
    raise TimeoutError


def check():
    if interrupted:
        raise InterruptedError


def record(proc, seconds, daemon=None):
    """One bounded JSON record. The CLI can pretty print its ready event."""
    end = time.monotonic() + seconds
    data = b''
    while time.monotonic() < end:
        check()
        if daemon and daemon.poll() is not None:
            raise RuntimeError
        if not select.select([proc.stdout], [], [], 0.05)[0]:
            continue
        block = os.read(proc.stdout.fileno(), 65536)
        if not block:
            if daemon:
                return json.loads(data)
            raise RuntimeError
        data += block
        if len(data) > 65536:
            raise ValueError
        if not daemon and data.rstrip().endswith(b'}'):
            try:
                return json.loads(data)
            except json.JSONDecodeError:
                pass
    raise TimeoutError


def stop(proc):
    if proc is None:
        return True
    try:
        if proc.poll() is None:
            proc.terminate()
        try:
            return proc.wait(timeout=3) == 0
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2)
            return False
    finally:
        proc.stdout.close()


def reap():
    # Called only after joining both direct jobs. PTY sessions need not share
    # the daemon's PGID. Never signal PIDs obtained from a fixture file.
    start = time.monotonic()
    clean = True
    while time.monotonic() - start < 3:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return clean
        if pid:
            continue
        elapsed = time.monotonic() - start
        if elapsed > 0.3:
            clean = False
            children = Path(f'/proc/self/task/{os.getpid()}/children').read_text().split()
            for pid in map(int, children):
                if os.waitpid(pid, os.WNOHANG)[0] == 0:
                    os.kill(pid, signal.SIGKILL if elapsed > 1 else signal.SIGTERM)
        time.sleep(0.02)
    return False


def exercise(root, cli, report):
    home = root / 'daemon'
    for path in (home, root / 'L', root / 'R'):
        path.mkdir(mode=0o700)
    env = dict(HOME=str(root), PASEO_HOME=str(home), TMPDIR=str(root), LANG='C.UTF-8',
               PATH='/usr/bin:/bin', GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL='/dev/null',
               GIT_ALLOW_PROTOCOL='', GIT_CEILING_DIRECTORIES=str(root))
    opts = dict(cwd=root, env=env, start_new_session=True, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    daemon = sdk = None
    try:
        check()
        report['phase'] = 'startup'
        daemon = subprocess.Popen([cli.path, '--home', home, 'daemon', 'start', '--foreground',
                                   '--listen', '127.0.0.1:0', '--json'], **opts)
        ready = record(daemon, 12)
        listen = ready['listen']
        m = re.fullmatch(r'127\.0\.0\.1:([1-9]\d{0,4})', listen)
        if (not m or int(m[1]) > 65535 or int(m[1]) == 6767 or ready['action'] != 'started'
                or ready['pid'] != daemon.pid or ready['home'] != str(home)):
            raise ValueError
        report['phase'] = 'sdk'
        modules = MODULES.resolve(strict=True)
        sdk = subprocess.Popen([sys.argv[1], '--permission', '--allow-net',
                                f'--allow-fs-read={modules}', f'--allow-fs-read={HERE}',
                                f'--allow-fs-read={root}', HERE / 'scenario.mjs', listen, modules], **opts)
        result = record(sdk, 35, daemon)
        if sdk.wait(timeout=2) != 0 or daemon.poll() is not None:
            raise RuntimeError
        report.update(result)
        check()
    finally:
        try:
            stop(sdk)
        finally:
            try:
                report['cleanShutdown'] = stop(daemon)
            finally:
                report['reaped'] = reap()
    if not report['cleanShutdown'] or not report['reaped']:
        raise RuntimeError


def main():
    report = dict(phase='arguments', compatible=False, verification_complete=False, validSamples=0)
    try:
        if sys.argv[2:] != [CLI]:
            raise ValueError
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, interrupt)
        if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
            raise RuntimeError
        report['phase'] = 'pin'
        signal.signal(signal.SIGALRM, timeout)
        with tempfile.TemporaryDirectory(prefix='rp-10i-pty-', dir='/tmp') as directory:
            root = Path(directory)
            signal.alarm(15)
            with pinned_cli(CLI, parent=root) as cli:
                signal.alarm(0)
                report['cli_sha256'] = cli.sha256
                exercise(root, cli, report)
        check()
    except Exception as exc:
        signal.alarm(0)
        reason = ('interrupted' if interrupted else 'timeout' if isinstance(
            exc, (TimeoutError, subprocess.TimeoutExpired)) else 'fixture')
        report.update(compatible=False, verification_complete=False, failure=reason, verdict=reason)
    print(json.dumps(report, separators=(',', ':')))
    return 0 if report['compatible'] and report['verification_complete'] and report['validSamples'] == 4 else 1


if __name__ == '__main__':
    sys.exit(main())
