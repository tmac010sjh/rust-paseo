"""Linux task-clock for a benchmark-owned daemon and all inherited tasks.

The launcher installs the counter on *itself*, before exec or any threads.
The driver holds the descriptor, not a PID to reopen at the window boundary.
Unlike procfs polling this includes children born and reaped between reads.
"""

from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import socket
import struct
import sys
import time


COVERAGE = 'kernel_inherited_task_clock'
_COUNTER = struct.Struct('=QQQ')  # value, time_enabled, time_running
_FIELDS = ('task_clock_ns', 'enabled_ns', 'running_ns', 'wall_ns')


def _open_self_clock():
    # Linux UAPI asm/unistd.h and linux/perf_event.h, 64-bit supported hosts.
    nr = {'aarch64': 241, 'x86_64': 298}.get(os.uname().machine)
    if (not sys.platform.startswith('linux') or not nr or sys.byteorder != 'little'
            or ctypes.sizeof(ctypes.c_long) != 8):
        return -1
    # PERF_TYPE_SOFTWARE, PERF_ATTR_SIZE_VER0, PERF_COUNT_SW_TASK_CLOCK,
    # no sampling, read_format=TOTAL_TIME_ENABLED|TOTAL_TIME_RUNNING,
    # flags=inherit. No group or per-CPU binding; do not exclude kernel time.
    attr = ctypes.create_string_buffer(struct.pack('=IIQQQQQ', 1, 64, 1, 0, 0, 3, 2), 64)
    return ctypes.CDLL(None).syscall(nr, ctypes.byref(attr), 0, -1, -1, 8)  # FD_CLOEXEC


def _launch():
    with socket.socket(fileno=int(sys.argv[1])) as channel:
        fd = _open_self_clock()
        if fd < 0:
            channel.send(b'!')
        else:
            try:
                socket.send_fds(channel, [b'C'], [fd])
            finally:
                os.close(fd)
    os.execvp(sys.argv[2], sys.argv[2:])


class OwnedTreeClock:
    def __init__(self):
        self.channel = None
        self.fd = None

    @contextmanager
    def launch(self, argv):
        """Only the pre-exec launcher inherits the private handoff socket."""
        if self.channel is not None or self.fd is not None:
            raise RuntimeError('tree_clock_already_open')
        self.channel, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.channel.setblocking(False)
        try:
            with child:
                fd = child.fileno()
                yield ([sys.executable, '-I', '-B', '-S', str(Path(__file__).resolve()),
                        str(fd), *argv], (fd,))
        except BaseException:
            self.close()
            raise

    def _receive(self):
        # The daemon's ready line is necessarily later than the FD send. Never
        # block an offered request if the launcher failed or sent no counter.
        channel, self.channel = self.channel, None
        with channel:
            marker, fds, flags, _ = socket.recv_fds(channel, 1, 1)
        if marker != b'C' or flags or len(fds) != 1:
            for fd in fds:
                os.close(fd)
            return
        self.fd = fds[0]
        os.set_inheritable(self.fd, False)

    def snapshot(self):
        try:
            if self.channel is not None:
                self._receive()
            if self.fd is None:
                return None
            values = _COUNTER.unpack(os.read(self.fd, _COUNTER.size))
            return dict(zip(_FIELDS, (*values, time.monotonic_ns())))
        except (OSError, struct.error):
            return None

    def close(self):
        if self.channel is not None:
            self.channel.close()
            self.channel = None
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


def clock_report(before, after):
    """Recompute, rather than scale, two non-multiplexed nanosecond counters."""
    def validated(row):
        if isinstance(row, dict) and all(type(row.get(k)) is int and 0 <= row[k] < 2**64
                                         for k in _FIELDS):
            return {k: row[k] for k in _FIELDS}
        return None

    before, after = validated(before), validated(after)
    samples = int(before is not None) + int(after is not None)
    report = {'coverage': COVERAGE, 'before': before, 'after': after,
              'samples': samples, 'missing_samples': 2 - samples,
              'complete': False, 'window_seconds': None, 'observed_cpu_seconds': None,
              'cpu_mean_pct': None, 'issues': []}
    if samples != 2:
        report['issues'].append('tree_clock_unavailable')
    elif any(row['enabled_ns'] != row['running_ns'] for row in (before, after)):
        report['issues'].append('tree_clock_multiplexed')
    elif any(after[k] <= before[k] for k in _FIELDS):
        report['issues'].append('tree_clock_stalled_or_reversed')
    else:
        wall = after['wall_ns'] - before['wall_ns']
        cpu = after['task_clock_ns'] - before['task_clock_ns']
        report.update(complete=True, window_seconds=wall / 1e9,
                      observed_cpu_seconds=cpu / 1e9, cpu_mean_pct=100 * cpu / wall)
    return report


def verified_clock(source):
    """Only trust complete, reproducible measurements; strip non-numeric data."""
    if not isinstance(source, dict) or source.get('coverage') != COVERAGE:
        return None
    result = clock_report(source.get('before'), source.get('after'))
    if result['complete'] and (source.get('complete') is not True or any(
            type(source.get(key)) is not type(result[key]) or source[key] != result[key]
            for key in ('samples', 'missing_samples', 'cpu_mean_pct',
                        'observed_cpu_seconds', 'window_seconds'))):
        result.update(complete=False, cpu_mean_pct=None, issues=['tree_clock_inconsistent'])
    return result


if __name__ == '__main__':
    if sys.argv[1:] == ['--check']:
        counter = _open_self_clock()
        if counter < 0:
            sys.exit(1)
        os.close(counter)
    else:
        _launch()
