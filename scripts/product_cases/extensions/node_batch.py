"""Reserve a single Node launcher for a batch of serial, isolated probes."""
from contextlib import contextmanager
import os
from pathlib import Path
import select
import shutil
import signal
import subprocess
import tempfile
import time


def _stop_launcher(launcher):
    # Only the launcher and its descendants belong to this private session.
    try:
        os.killpg(launcher.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _executable(launcher, timeout):
    # Readiness of a pipe only guarantees one byte, not a complete line.
    deadline = time.monotonic() + timeout
    line = bytearray()
    while len(line) < 4096:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([launcher.stdout], [], [], remaining)[0]:
            raise TimeoutError('timed out waiting for the Node launcher')
        chunk = launcher.stdout.read1(4096 - len(line))
        if not chunk:
            break
        line.extend(chunk)
        if b'\n' in line:
            path, _, extra = line.partition(b'\n')
            node = Path(os.fsdecode(bytes(path)))
            if not extra and node.is_absolute() and node.is_file() and os.access(node, os.X_OK):
                return node
            break
    raise RuntimeError('Node launcher did not report its executable')


@contextmanager
def admitted_node(program='node', *, timeout=900):
    """Reserve the selected launcher without changing the caller's PATH."""
    ready = 'console.log(process.execPath); process.stdin.resume()'
    stalled = False
    with subprocess.Popen([program, '-e', ready, __file__], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, start_new_session=True) as launcher:
        try:
            node = _executable(launcher, timeout)
        except BaseException:
            # This session does not receive the caller's interrupt while queued.
            _stop_launcher(launcher)
            raise
        try:
            yield node
            if launcher.poll() is not None:
                raise RuntimeError('Node launcher exited during the batch')
        finally:
            # The wrapper releases its slot on EOF. Popen.__exit__ alone
            # would wait forever if it failed to exit after the last export.
            launcher.stdin.close()
            try:
                launcher.wait(timeout=min(timeout, 10))
            except subprocess.TimeoutExpired:
                stalled = True
                _stop_launcher(launcher)
    # An earlier export exception must survive a second failure on release.
    if stalled:
        raise TimeoutError('timed out releasing the Node launcher')
    if launcher.returncode:
        raise RuntimeError(f'Node launcher failed on release (exit {launcher.returncode})')


@contextmanager
def node_batch(*, timeout=900):
    """Wait up to timeout for admission and at most 10 seconds for release.

    Each export keeps its own deadline, separate from the launcher's waits.
    """
    with admitted_node(timeout=timeout) as node:
        # Only expose node. Exporters copy PATH to isolated processes, while
        # changing shutil.which would affect unrelated lookups in this process.
        with tempfile.TemporaryDirectory(prefix='rp13l-node-') as folder:
            (Path(folder) / 'node').symlink_to(node)
            original = os.environ['PATH']
            os.environ['PATH'] = folder + os.pathsep + original
            try:
                selected = shutil.which('node')
                if not selected or not node.samefile(selected):
                    raise RuntimeError('Node executable changed inside the batch')
                yield node
            finally:
                os.environ['PATH'] = original


def load_in_batch(loader):
    """Load the catalog in one slot, then return the caller's durable launcher."""
    launcher = shutil.which('node')
    with node_batch() as node:
        result = loader()
        try:
            oracle, plan = result
            selected, base = oracle
            selected = Path(selected)
            base = Path(base)
        except (TypeError, ValueError):
            raise ValueError('catalog loader returned an invalid result') from None
        if not isinstance(plan, list) or not base.is_dir():
            raise ValueError('catalog loader returned an invalid result')
        try:
            same_node = node.samefile(selected)
        except (OSError, TypeError, ValueError):
            same_node = False
        if not same_node:
            raise RuntimeError('catalog used a different Node executable')
    return (launcher, base), plan
