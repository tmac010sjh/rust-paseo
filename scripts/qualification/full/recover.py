#!/usr/bin/env python3
"""Inspect a local run or recover its inputs and optionally start fresh drivers."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time

from runtime import ROOT, SmokeError, check, git, pristine


DRIVERS = {
    'package': ('driver.sh', 'package'),
    'verify': ('driver.sh', 'verify'),
    'compare': ('compare.sh',),
    'post': ('post.sh',),
}

# Wait inside the post session, without blocking the launcher or duplicating
# the marker parser in Bash. A failed helper must not start post.sh.
_WAIT_FOR_PACKAGE = shlex.join([sys.executable, '-B', str(Path(__file__).resolve()),
                               '--wait-for-package']) + ' "${1%/*}" || exit $?\n'

# Keep the command's own return code even when a later step has a
# different name (e.g. full). Readers should never see an empty exit file.
_RECORD_EXIT = r'''
umask 077
rc=0
bash "$@" || rc=$?
printf '%s\n' "$rc" > "$0.exit.tmp" && mv "$0.exit.tmp" "$0.exit"
exit "$rc"
'''


def _status_files(previous):
    """Yield only run-owned status markers, without following links."""
    files = set(previous.glob('*.pid')) | set(previous.glob('*.exit'))
    final = previous / 'final'
    check(not final.is_symlink(), 'invalid_status_marker')
    files.update(final.glob('*.pid'))
    files.update(final.glob('*.exit'))
    for folder in previous.glob('diagnostic-*'):
        if folder.is_dir() and not folder.is_symlink():
            files.update(folder.glob('*.pid'))
            files.update(folder.glob('*.exit'))
    return sorted(files)


def _open_marker(path, flags):
    # A checked path can be replaced with a link or FIFO before open().
    return os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)


def _marker_value(path, base):
    # Older drivers mirrored the build exit in final/. A link to a retry or
    # to another step must never supply a missing result for this run.
    if path.is_symlink():
        check(path.absolute() == base / 'final/package.exit'
              and path.readlink() in (Path('../package.exit'), base / 'package.exit'),
              'invalid_status_marker')
        path = base / 'package.exit'
        check(not path.is_symlink(), 'invalid_status_marker')
    resolved = path.resolve(strict=True)
    check(resolved.is_file() and resolved.is_relative_to(base), 'invalid_status_marker')
    pid = path.suffix == '.pid'
    strict = pid or path.name.endswith('.driver.exit')
    with open(path, 'rb', opener=_open_marker) as stream:
        check(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), 'invalid_status_marker')
        raw = stream.read(12) if strict else stream.read()
    if strict:
        # Ten digits and one optional LF. Read one extra byte to catch overflow.
        low, high = (1, 2**31 - 1) if pid else (0, 255)
        check(re.fullmatch(rb'(0|[1-9][0-9]{0,9})\n?', raw) and low <= int(raw) <= high,
              'invalid_pid' if pid else 'invalid_exit_code')
        return int(raw)

    # Historical step reports may include signed subprocess statuses.
    value = raw.decode('ascii').strip()
    check(re.fullmatch(r'-?[0-9]+', value) is not None, 'invalid_exit_code')
    try:
        return int(value)
    except ValueError as error:
        raise SmokeError('invalid_exit_code') from error


def _wait_for_package(run):
    while True:
        for name in ('package.pid', 'package.driver.exit'):
            try:
                _marker_value(run / name, run)
            except (OSError, RuntimeError, SmokeError):
                continue
            return
        time.sleep(0.05)


def _markers(previous):
    """Keep observed exits available even when another driver is running."""
    exits = {}
    pids = {}
    active, interrupted = set(), set()
    base = previous.resolve()
    for path in _status_files(previous):
        records = pids if path.suffix == '.pid' else exits
        try:
            records[path] = _marker_value(path, base)
        except (OSError, RuntimeError, UnicodeError) as error:
            raise SmokeError('invalid_status_marker') from error

    for pid_path, pid in pids.items():
        marker = pid_path.with_suffix('.exit')
        # driver.sh package keeps the same PID while running full and balance.
        # package.exit=0 only completes the build, even on older runs where
        # there is no separate package.driver.pid to check.
        if marker == previous / 'package.exit' and exits.get(marker) == 0:
            marker = previous / 'package.driver.exit'
        if marker not in exits:
            step = str(marker.relative_to(previous).with_suffix(''))
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                interrupted.add(step)
                continue
            except PermissionError:
                pass  # An inaccessible process may still be running.
            active.add(step)
    return dict(exits={str(path.relative_to(previous)): code for path, code in exits.items()},
                active=sorted(active), interrupted=sorted(interrupted - active))


def inspect_status(previous):
    """Allow a fresh run after interruption, but never race a live driver."""
    status = _markers(previous)
    check(not status['active'], 'run_active')
    return status['exits']


def _directory(previous, root):
    parent = root / 'target/check'
    previous = previous.absolute()
    check(previous.parent == parent and previous.is_dir() and previous.resolve() == previous,
          'invalid_run_directory')
    return previous


def _matches_sha(path, sha):
    with path.open('rb') as stream:
        return stream.read(len(sha) + 2) in (sha.encode(), (sha + '\n').encode())


def _revision(previous, root):
    sha = git(root, 'rev-parse', 'HEAD')
    path = previous / 'sha'
    check(not path.is_symlink() and path.is_file(), 'invalid_run_input')
    check(_matches_sha(path, sha), 'sha_mismatch')
    return sha


def run_status(previous, *, root=ROOT):
    """Report only process evidence. Query success grants no qualification."""
    previous = _directory(previous, root)
    sha = _revision(previous, root)
    status = _markers(previous)
    exits = status['exits']
    required = ('package.driver', 'verify.driver', 'compare.driver', 'post.driver',
                'package', 'verify', 'final/full', 'final/balance', 'final/manifest',
                'final/native-ids', 'final/review', 'final/compare-ids', 'final/reconcile', 'post')
    missing = [name + '.exit' for name in required if name + '.exit' not in exits]
    sources = {'verify': 'verify.exit', 'post': 'post.exit', 'compare': 'final/reconcile.exit'}
    # driver.sh returns immediately on a build or balance failure. Otherwise
    # it returns the saved full exit, including a nonzero product verdict.
    if exits.get('package.exit') != 0:
        sources['package'] = 'package.exit'
    elif 'final/balance.exit' in exits:
        sources['package'] = 'final/balance.exit' if exits['final/balance.exit'] else 'final/full.exit'
    driver_exits = {name + '.driver.exit': exits.get(name + '.driver.exit')
                    for name in DRIVERS}
    step_exits = {path: code for path, code in exits.items() if not path.endswith('.driver.exit')}
    conflicts = {}
    for name, step in sources.items():
        driver = name + '.driver.exit'
        if driver in exits and step in exits and exits[driver] != exits[step]:
            conflicts[driver] = step
    return dict(sha=sha, scope='diagnostic', release_evidence=False,
                driver_exits=driver_exits, step_exits=step_exits,
                returning_steps={name: sources.get(name) for name in DRIVERS},
                missing_exits=missing, conflicting_exits=conflicts, **status)


def fresh_run(previous, *, root=ROOT, start=False):
    previous = _directory(previous, root)
    launch = previous / 'launch'
    check(not launch.is_symlink() and launch.is_dir(), 'missing_launch')
    python, shell = list(previous.glob('*.py')), list(previous.glob('*.sh'))
    inputs = [*python, *shell]
    check(python and shell and all(not p.is_symlink() and p.is_file() for p in inputs), 'invalid_run_input')
    if start:
        check(all(previous / script in shell for script, *_ in DRIVERS.values()), 'missing_driver')
    launchers = list(launch.rglob('*'))
    check(all(not p.is_symlink() and (p.is_file() or p.is_dir()) for p in launchers)
          and any(p.is_file() for p in launchers), 'invalid_launcher')
    inspect_status(previous)
    sha = _revision(previous, root)
    pristine(root, sha)
    if not start:
        return _copy_inputs(previous, inputs)

    # Two callers can name different stopped runs. Hold the checkout's
    # directory lock until every detached driver has a visible PID.
    lock = os.open(previous.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise SmokeError('run_active') from error
        for other in previous.parent.glob('full-*'):
            if other == previous or other.is_symlink() or not other.is_dir():
                continue
            marker = other / 'sha'
            if not marker.is_symlink() and marker.is_file() and _matches_sha(marker, sha):
                inspect_status(other)
        run = _copy_inputs(previous, inputs)
        # Preserve even a partially started run for inspection.
        _start_drivers(run, root)
        return run
    finally:
        os.close(lock)


def _copy_inputs(previous, inputs):
    # Never resume in place. Reports, process markers and artifact digests
    # must come from the new invocation, even after another interruption.
    run = Path(tempfile.mkdtemp(prefix='full-', dir=previous.parent))
    try:
        for name in ('final', 'anchors'):
            (run / name).mkdir(mode=0o700)
        for path in [previous / 'sha', *inputs]:
            shutil.copy2(path, run)
        shutil.copytree(previous / 'launch', run / 'launch')
    except BaseException:
        shutil.rmtree(run)
        raise
    return run


def _start_drivers(run, root):
    env = os.environ.copy()
    for key in ('GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GITHUB_ACTIONS'):
        env.pop(key, None)
    for name, (script, *args) in DRIVERS.items():
        stem = run / (name + '.driver')
        command = (_WAIT_FOR_PACKAGE if name == 'post' else '') + _RECORD_EXIT
        with (run / (name + '.driver.log')).open('xb') as log:
            proc = subprocess.Popen(
                ['bash', '-c', command, stem, run / script, *args],
                cwd=root, env=env, start_new_session=True,
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        (run / (name + '.driver.pid')).write_text(f'{proc.pid}\n', encoding='ascii')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--status', action='store_true',
                      help='only inspect process markers from the current checkout root')
    mode.add_argument('--start', action='store_true',
                      help='start all four drivers from trusted local inputs in a fresh directory')
    mode.add_argument('--wait-for-package', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('previous', type=Path, help='previous run under target/check')
    args = parser.parse_args()
    try:
        root = Path.cwd()
        if args.wait_for_package:
            _wait_for_package(_directory(args.previous, root))
        elif args.status:
            print(json.dumps(run_status(args.previous, root=root), sort_keys=True))
        else:
            run = fresh_run(args.previous, root=root, start=args.start)
            print(run.relative_to(root))
    except SmokeError as error:
        parser.exit(1, f'{error}\n')
    except (OSError, subprocess.SubprocessError):
        parser.exit(1, 'run_setup_failed\n')
