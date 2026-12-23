"""Bound an isolated Linux smoke invocation, including grandchildren that setsid()."""
from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import signal
import subprocess
import time


class SmokeError(Exception):
    """Only use constant check identifiers, never subprocess output or user input."""


def check(condition, code):
    if not condition:
        raise SmokeError(code)


@contextmanager
def file_deadline(seconds=90):
    """Protect synchronous archive work (including gzip expansion) in the CLI thread."""
    def expired(*_):
        raise SmokeError('archive_deadline')

    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def children():
    # The Python verifier is single-threaded and never launches two trials together.
    return {int(pid) for pid in Path('/proc/thread-self/children').read_text().split()}


def descriptors():
    result = {}
    for fd in Path('/proc/self/fd').iterdir():
        try:
            result[fd.name] = os.readlink(fd)
        except FileNotFoundError:  # transient descriptor of the proc directory itself
            pass
    return result


def reap_orphans(*, build=False):
    """After the direct child exits, reparenting exposes even detached descendants.

    Never signal based on a PID file, port, process name or a global process scan.
    Unreaped direct children cannot have their PIDs reused until our waitpid.
    """
    # A compiler/linker helper may finish independently of Cargo. Only for
    # the build, allow a bounded drain of helpers that actually exit cleanly.
    grace = time.monotonic() + (2 if build else 0)
    deadline = grace + 3
    leaked = False
    while pending := children():
        check(time.monotonic() < deadline, 'descendant_cleanup_timeout')
        for pid in pending:
            done, status = os.waitpid(pid, os.WNOHANG)
            if not build or time.monotonic() >= grace or (done and status != 0):
                leaked = True
                if not done:
                    os.kill(pid, signal.SIGKILL)
        if children():
            time.sleep(0.01)
    return leaked


def invoke(command, *, cwd, env, timeout, build=False):
    check(not children(), 'unexpected_existing_child')
    before = descriptors()
    libc = ctypes.CDLL(None, use_errno=True)
    original = ctypes.c_int()
    # PR_GET_CHILD_SUBREAPER / PR_SET_CHILD_SUBREAPER. A process group alone
    # would miss the daemon's provider guardian and separately grouped workers.
    check(libc.prctl(37, ctypes.byref(original), 0, 0, 0) == 0 and
          libc.prctl(36, 1, 0, 0, 0) == 0, 'subreaper_unavailable')
    try:
        with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              start_new_session=True) as proc:
            try:
                stdout, _ = proc.communicate(timeout=timeout)
                return subprocess.CompletedProcess(command, proc.returncode, stdout)
            except BaseException as error:
                # Let the queue forward TERM and release its slot before escalating.
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                if isinstance(error, subprocess.TimeoutExpired):
                    raise SmokeError('process_deadline') from error
                raise
    finally:
        try:
            leaked = reap_orphans(build=build)
            check(descriptors() == before, 'verifier_fd_leak')
            check(not leaked, 'orphaned_descendant')
        finally:
            check(libc.prctl(36, original.value, 0, 0, 0) == 0, 'subreaper_restore')
