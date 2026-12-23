"""Linux pipe barriers and owned subprocess for the offline Pi regression."""
from contextlib import contextmanager
import fcntl
import json
import os
import select
import signal
import struct
import subprocess
import sys
import termios
import time

from peer_turns.transcript import check, same


PAGE = os.sysconf('SC_PAGE_SIZE')


def pending(fd):
    return struct.unpack('I', fcntl.ioctl(fd, termios.FIONREAD, bytes(4)))[0]


def group_gone(pid):
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return True
    return False


class Pipe:
    """One synchronous reader: no StreamReader transport or buffered prefetch."""

    def __init__(self, reader, child, report):
        self.fd = reader.fileno()
        self.child = child
        self.report = report
        self.capacity = report['capacity_bytes']
        self.buf = bytearray()
        self.read_bytes = 0
        os.set_blocking(child.stdin.fileno(), False)
        self.stage('startup')

    def stage(self, name, seconds=5):
        self.report['stage'] = name
        self.deadline = time.monotonic() + seconds

    def remaining(self):
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(self.report['stage'])
        return left

    def send(self, kind, key, **fields):
        line = json.dumps(dict(type=kind, id=key, **fields)).encode() + b'\n'
        check(os.write(self.child.stdin.fileno(), line) == len(line), 'short RPC write')
        return {'type': 'response', 'command': kind, 'id': key, 'success': True}

    def receive(self, size):
        if not select.select([self.fd], [], [], self.remaining())[0]:
            raise TimeoutError(self.report['stage'])
        block = os.read(self.fd, size)
        self.buf.extend(block)
        self.read_bytes += len(block)
        return bool(block)

    def frame(self, slow=False):
        while b'\n' not in self.buf:
            if slow:
                time.sleep(0.002)
            if not self.receive(32 if slow else 65536):
                check(not self.buf, 'truncated JSONL at EOF')
                return None
        end = self.buf.index(b'\n') + 1
        line = self.buf[:end]
        del self.buf[:end]
        value = json.loads(line)
        check(isinstance(value, dict), 'not an RPC object')
        return value

    def expect(self, expected, slow=False):
        check(same(self.frame(slow), expected), f"unexpected frame, wanted {expected['type']}")

    def pause(self, full, payload):
        """Stop inside a delta. Align past any partially used head page.

        Linux can block a large write with all pipe page slots occupied but
        fewer than capacity bytes queued. Consume just the short prefix, not
        a whole frame, so the writer can fill the freed slot with a full page.
        """
        while True:
            self.remaining()
            n = pending(self.fd)
            if full and n == self.capacity:
                check(len(self.buf) + n < payload, 'no longer mid-write')
                break
            if not full and n >= payload:
                check(n < self.capacity, 'missed before-full boundary')
                break
            if full and n % PAGE:
                check(self.receive(n % PAGE), 'EOF during slow read')
            check(self.child.poll() is None, 'peer exited before abort')
            time.sleep(0.002)
        check(b'\n' not in self.buf, 'already read the in-flight update')
        self.report.update(unread_at_abort=n, buffered_prefix=len(self.buf))

    def hold(self, seconds):
        # No stdout reads (not even readline) between the abort and resume.
        self.stage('consumer_paused', seconds + 2)
        start = time.monotonic()
        # Give the RPC thread time to take the abort before holding across
        # join(2). If stdin is also blocked, still resume; this is not a
        # deadline for the peer to reply or even to read our request.
        stdin = self.child.stdin.fileno()
        while pending(stdin) and time.monotonic() - start < 0.5:
            time.sleep(0.001)
        time.sleep(seconds)
        n = pending(self.fd)
        self.report.update(unread_at_resume=n, stdin_pending=pending(stdin),
                           pause_ms=round((time.monotonic() - start) * 1000, 2))
        before = self.report['unread_at_abort']
        check(self.child.poll() is None, 'peer exited while paused')
        check(n >= before and (n == self.capacity) == (before == self.capacity),
              'pipe crossed the selected boundary during pause')
        self.remaining()

    @contextmanager
    def draining(self):
        # Give all in-flight bytes, the reply and both events ONE fresh budget.
        self.stage('drain_after_resume')
        start, prior = time.monotonic(), self.read_bytes
        try:
            yield
            self.remaining()
        except TimeoutError:
            n = pending(self.fd)
            self.report.update(unread_at_timeout=n, drain_status=(
                'backlog_at_deadline' if n else 'stalled_after_resume'))
            raise
        else:
            self.report['drain_status'] = 'settled'
        finally:
            self.report.update(drain_ms=round((time.monotonic() - start) * 1000, 2),
                               drain_bytes=self.read_bytes - prior)

    def finish(self):
        self.stage('eof_and_exit')
        self.child.stdin.close()
        check(self.frame() is None, 'unexpected tail after follow-up')
        self.report['exit'] = self.child.wait(timeout=self.remaining())
        os.set_blocking(self.child.stderr.fileno(), False)
        check(self.report['exit'] == 0 and self.child.stderr.read(1) == b'',
              'nonzero exit or unexpected stderr')
        check(group_gone(self.child.pid), 'peer group still alive after exit')
        self.report['reaped'] = True


def run_peer(root, env, session, report, drive, small_pipe):
    """Size the payload from this exact stdout pipe before starting the fixture."""
    r, w = os.pipe()
    with os.fdopen(r, 'rb', buffering=0) as reader, os.fdopen(w, 'wb', buffering=0) as writer:
        if small_pipe:
            fcntl.fcntl(r, fcntl.F_SETPIPE_SZ, PAGE)
        capacity = fcntl.fcntl(r, fcntl.F_GETPIPE_SZ)
        report['capacity_bytes'] = capacity
        before = report['case'] == 'before_full'
        payload = 128 if report['case'] == 'next' else (capacity * 3 // 4 if before else capacity * 3)
        report['payload_bytes'] = payload
        # Leave ample headroom until the second tick in the before-full case.
        (root / 'stream-config.json').write_text(json.dumps({
            'agents': 2, 'stream_hz': 0.1 if before else 25, 'payload_bytes': payload}))
        cmd = [sys.executable, '-I', '-B', str(root / 'bench_pi_peer.py'),
               '--mode', 'rpc', '--session', str(session)]
        child = subprocess.Popen(cmd, cwd=root / 'work', env=env, start_new_session=True,
                                 stdin=subprocess.PIPE, stdout=writer, stderr=subprocess.PIPE,
                                 bufsize=0)
        try:
            writer.close()  # otherwise EOF cannot be observed
            pipe = Pipe(reader, child, report)
            drive(pipe)
            pipe.finish()
            return child.pid
        finally:
            if not report.get('reaped'):
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                child.wait(timeout=2)
                report['reaped'] = group_gone(child.pid)
                check(report['reaped'], 'failed to reclaim peer group')
            child.stdin.close()
            child.stderr.close()
