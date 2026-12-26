"""Offline DWARF stack diagnostics for a ReleaseTarget owned by this run."""

import asyncio
from collections import Counter
import math
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import time

from . import profile
from .process import resource_summary, sample_proc


RATE = 99
# Exact demangled frames present in the pinned releases. parse_row has no
# separate symbol in the candidate. Keep these counts outside the top-24 cut.
_TIMELINE = {
    'writer_append': {'<paseo_storage::timeline_writer::WriterFiles>::append'},
    'known_append': {'paseo_storage::timeline_index::update_known_append'},
    'index_scan': {'paseo_storage::timeline_index::scan_batches',
                   'paseo_storage::timeline_index::scan_into'},
    'row_decode': {'serde_json::de::from_trait::<serde_json::read::SliceRead, '
                   'paseo_storage::timeline::TimelineRow>'},
    'append_batches': {'paseo_storage::timeline_index::append_batches'},
    'mark_history_verified': {'paseo_storage::timeline::mark_history_verified'},
    'write_file_atomic': {'paseo_storage::atomic::write_file_atomic'},
}

# The original ade234e has no timeline index. Keep this set separate so
# historical reports made with the index-only decoder remain auditable.
_PROJECTION = 'paseo_storage::timeline_reduce::Projection'
_STATE = '<paseo_daemon::durable_timeline::State>'
_CAPSULE = '<paseo_daemon::stream_capsule::StreamCapsule>'
_PATHS = {
    'publish': {f'{_STATE}::publish'},
    'append_candidate': {f'{_STATE}::append_candidate'},
    'projection_clone': {f'<{_PROJECTION} as core::clone::Clone>::clone'},
    'projection_append': {f'<{_PROJECTION}>::append', f'<{_PROJECTION}>::append_entry'},
    'projection_select': {f'<{_PROJECTION}>::{name}' for name in ('select', 'select_content', 'select_raw')},
    'append_inner': {'<paseo_storage::timeline::TimelineStore>::append_inner'},
    'write_row': {'paseo_storage::timeline::write_row'},
    'read_tail': {'paseo_storage::timeline::read_tail'},
    'snapshot_locked': {'paseo_storage::timeline_retirement::snapshot_locked'},
    'transaction_lock': {'paseo_storage::timeline_control::transaction_lock'},
    'fanout': {f'{_STATE}::fanout'},
    'stream_capsule': {f'{_CAPSULE}::from_wire', f'{_CAPSULE}::with_retirement_count'},
    'tcp_connection': {'paseo_daemon::transport::connection::<tokio::net::tcp::stream::TcpStream>'},
}
_OVERLAPS = {'candidate_clone': ('append_candidate', 'projection_clone'),
             'snapshot_read_tail': ('snapshot_locked', 'read_tail')}
_FRAME_PATH = {symbol: key for key, group in _PATHS.items() for symbol in group}
_CLOSURES = re.compile(r'(?:::\{closure#\d+\})+$')
_HEADER = re.compile(r'^\s*(\d+)\s+(\d+)\s*$')
_TIMED_HEADER = re.compile(r'^\s*(\d+)\s+(\d+)\.(\d{9}):\s+\d+\s*$')
_FRAME = re.compile(r'^\s*[a-fA-F0-9]+\s+(.+?)\s+\((.*)\)\s*$')
_SAMPLES = re.compile(r'^\s*(\d+)\s+\[.\]\s+')
_LOST = re.compile(r'^#\s*Total Lost Samples:\s*0\s*$')


def _label(symbol, dso):
    # Only retain code symbols from this release or known system libraries.
    # Discard addresses, filenames, mappings, and arbitrary foreign labels.
    obj = Path(dso).name
    if obj != 'paseo-daemon' and not re.fullmatch(r'(?:libc|libgcc_s|ld-linux[-\w]*)\.so[.\d]*', obj):
        return '[kernel]' if dso.startswith('[kernel') else '[unknown]'
    if (not symbol or symbol.startswith(('0x', '[')) or '/' in symbol or '\\' in symbol
            or not symbol.isprintable()):
        return '[unknown]'
    return re.sub(r'::h[0-9a-f]{16}$', '', symbol)[:240]


class ProfileIntervals:
    """Match CLOCK_MONOTONIC samples to the driver's half-open workload window."""

    def __init__(self, start, duration):
        self.start = start
        self.start_ns = round(start * 1_000_000_000)
        self.end_ns = round((start + duration) * 1_000_000_000)
        self.events = [0] * math.ceil(duration / 30)

    def delivered(self, now):
        # Called only for validated records inside the existing deadline.
        self.events[int((now - self.start) // 30)] += 1

    def bucket(self, timestamp_ns):
        if timestamp_ns < self.start_ns:
            return 0
        if timestamp_ns >= self.end_ns:
            return len(self.events) + 1
        return 1 + (timestamp_ns - self.start_ns) // 30_000_000_000


def aggregate(script, report, pid, intervals=None):
    """Count samples, not rounded overhead percentages or perf header suffixes."""
    total = sum(int(m[1]) for line in report.splitlines() if (m := _SAMPLES.match(line)))
    loss = [line for line in report.splitlines() if 'Total Lost Samples:' in line]
    clean = len(loss) == 1 and bool(_LOST.fullmatch(loss[0]))
    leaf, inclusive, application = Counter(), Counter(), Counter()
    timeline = dict.fromkeys((*_TIMELINE, 'known_append_scan', 'known_append_row_decode'), 0)
    paths = dict.fromkeys((*_PATHS, *_OVERLAPS), 0)
    if intervals is not None:
        rows = [dict.fromkeys(('daemon_samples', *timeline, *paths), 0)
                for _ in range(len(intervals.events) + 2)]
    seen = root_samples = stacks = malformed = 0
    frames = []
    current = None

    def finish():
        nonlocal root_samples, stacks, malformed
        if current is None:
            return
        if not frames:
            malformed += 1
        elif current == pid:
            root_samples += 1
            leaf[frames[0]] += 1
            symbols = set(frames)
            inclusive.update(symbols)
            hits = {name for name, group in _TIMELINE.items() if not symbols.isdisjoint(group)}
            if 'known_append' in hits:
                if 'index_scan' in hits:
                    hits.add('known_append_scan')
                if 'row_decode' in hits:
                    hits.add('known_append_row_decode')
            for name in hits:
                timeline[name] += 1
            visible = {_FRAME_PATH.get(_CLOSURES.sub('', name)) for name in symbols if 'paseo_' in name}
            visible.discard(None)
            for name, (first, second) in _OVERLAPS.items():
                if first in visible and second in visible:
                    visible.add(name)
            for name in visible:
                paths[name] += 1
            if intervals is not None:
                row = rows[bucket]
                row['daemon_samples'] += 1
                for name in hits | visible:
                    row[name] += 1
            if sum(not name.startswith('[') for name in frames) > 1:
                stacks += 1
            nearest = next((name for name in frames if 'paseo_' in name), None)
            if nearest:
                application[nearest] += 1

    for raw in script:
        line = raw.rstrip('\n')
        if not line.strip():
            continue
        header = (_TIMED_HEADER if intervals is not None else _HEADER).fullmatch(line)
        if header:
            finish()
            current = int(header[1])
            if intervals is not None:
                bucket = intervals.bucket(int(header[2]) * 1_000_000_000 + int(header[3]))
            seen += 1
            frames.clear()
            continue
        frame = _FRAME.fullmatch(line)
        if not frame or current is None:
            malformed += 1
            continue
        frames.append(_label(frame[1], frame[2]))
    finish()

    def ranked(counter):
        return [{'symbol': key, 'samples': value, 'pct': round(100 * value / root_samples, 3)}
                for key, value in sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))[:24]]

    usable = bool(clean and seen == total and not malformed and stacks and application)
    segments = {}
    if usable and intervals is not None:
        segments['intervals'] = {'before': rows[0], 'after': rows[-1], 'window': [
            dict(row, events=n) for row, n in zip(rows[1:-1], intervals.events, strict=True)]}
    return {**segments, 'report_samples': total, 'script_samples': seen, 'zero_lost_samples': clean,
            'timeline_stack_counts': timeline if usable else None,
            'path_stack_counts': paths if usable else None,
            'daemon_samples': root_samples, 'excluded_samples': seen - root_samples,
            'stacks_with_named_callers': stacks, 'malformed_records': malformed,
            'leaf': ranked(leaf), 'inclusive': ranked(inclusive),
            'nearest_paseo_frame': ranked(application),
            'usable': usable}


class DaemonProfile:
    """Attach only after the target has completed the isolated peer warmup."""

    def __init__(self, target, root):
        self.target = target
        self.root = root
        for directory in ('perf-home', 'perf-tmp'):
            (root / directory).mkdir(mode=0o700)
        self.env = profile.isolated_perf_env(root)
        self.tool = profile.discover()['selected']
        if not self.tool:
            raise RuntimeError('perf_not_available')
        self.data = root / 'perf.data'
        self.stderr = root / 'record.err'
        self.record = None
        self.channel = None
        self.intervals = None
        self.result = {'rate_hz': RATE, 'event': 'cpu-clock', 'call_graph': 'dwarf,8192',
                       'perf_version': self.tool['version'], 'profile_usable': False}

    def start_workload(self, start, duration):
        self.intervals = ProfileIntervals(start, duration)
        return self.intervals

    def _same_daemon(self):
        target = self.target
        return (target.process.returncode is None and target.process.pid == self.pid
                and profile.identity_matches(self.pid, self.start_ticks)
                and os.path.samefile(f'/proc/{self.pid}/exe', target.rust_binary('paseo-daemon')))

    async def _control(self, operation):
        loop = asyncio.get_running_loop()
        async with asyncio.timeout(5):
            await loop.sock_sendall(self.channel, operation + b'\n')
            data = b''
            while b'\n' not in data:
                part = await loop.sock_recv(self.channel, 32)
                if not part or len(data) + len(part) > 32:
                    raise RuntimeError('perf_control_failed')
                data += part
            if data.strip(b'\0') != b'ack\n':
                raise RuntimeError('perf_control_failed')

    async def __aenter__(self):
        self.pid = self.target.pid
        identity = sample_proc(self.pid)
        if identity is None:
            raise RuntimeError('owned_daemon_missing')
        self.start_ticks = identity.start_ticks
        if self.target.backend != 'rust' or not self._same_daemon():
            raise RuntimeError('owned_daemon_changed')
        self.channel, other = socket.socketpair()
        self.channel.setblocking(False)
        try:
            with other, self.stderr.open('wb') as error:
                fd = other.fileno()
                self.record = await asyncio.create_subprocess_exec(
                    self.tool['path'], 'record', '--no-buildid-cache', '-o', str(self.data),
                    '-e', 'cpu-clock', '-F', str(RATE), '--call-graph', 'dwarf,8192', '-k', 'mono',
                    '-D', '-1', '--control', f'fd:{fd},{fd}', '-p', str(self.pid),
                    pass_fds=(fd,), env=self.env, cwd=self.root, start_new_session=True,
                    stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL, stderr=error)
            await self._control(b'enable')
            self.result['enable_ack'] = True
            self.begin = time.monotonic()
            self.first = sample_proc(self.record.pid)
        except BaseException:
            await self._stop()
            raise
        return self

    async def _stop(self):
        sent = forced = False
        try:
            if self.record is not None:
                if self.record.returncode is None:
                    try:
                        self.record.send_signal(signal.SIGINT)
                        sent = True
                    except ProcessLookupError:
                        pass
                try:
                    await asyncio.wait_for(self.record.wait(), 15)
                except asyncio.TimeoutError:
                    forced = True
                    self.record.kill()
                    await self.record.wait()
                self.result.update(exit_code=self.record.returncode, sent_sigint=sent, forced=forced)
        finally:
            self.channel.close()

    async def __aexit__(self, *_):
        try:
            last = sample_proc(self.record.pid)
            samples = [item for item in (self.first, last) if item is not None]
            self.result['perf_process'] = resource_summary(samples, 2 - len(samples))
            await self._control(b'disable')
            self.result.update(disable_ack=True, duration_seconds=time.monotonic() - self.begin,
                               identity_unchanged=self._same_daemon())
        finally:
            await self._stop()

    def summarize(self):
        """Called after daemon cleanup; symbolization cannot starve the workload."""
        r = self.result
        if (not r.get('identity_unchanged') or not r.get('enable_ack') or not r.get('disable_ack')
                or not r.get('sent_sigint') or r.get('forced') or r.get('exit_code') not in (0, -signal.SIGINT)
                or not self.data.is_file() or not self.data.stat().st_size):
            return r
        with self.stderr.open('ab') as err, tempfile.TemporaryFile(dir=self.root, mode='w+t',
                                                                 errors='replace') as stacks:
            def run(args, output):
                return subprocess.run([self.tool['path'], *args, '-i', str(self.data), '--no-inline'],
                                      stdin=subprocess.DEVNULL, stdout=output, stderr=err,
                                      cwd=self.root, env=self.env, timeout=180, check=True)
            report = run(['report', '--stdio', '--no-children', '-g', 'none',
                          '-F', 'sample,symbol,dso', '--percent-limit', '0'], subprocess.PIPE)
            fields = 'pid,time,period,ip,sym,dso' if self.intervals else 'pid,period,ip,sym,dso'
            run(['script', '--show-lost-events', '--ns', '-F', fields], stacks)
            stacks.seek(0)
            r['stacks'] = aggregate(stacks, report.stdout.decode(errors='replace'), self.pid,
                                    self.intervals)
        with self.stderr.open('rb') as err:
            r['diagnostics'] = profile.stderr_diagnostics(err.read(profile.MAX_TEXT).decode(errors='replace'))
        r['profile_usable'] = r['stacks']['usable']
        return r
