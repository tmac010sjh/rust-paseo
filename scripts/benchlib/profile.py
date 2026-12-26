"""Reproducible perf call-stack capture and offline report parsing.

PRD rp-4g-daemon-cpu §4: hotspot sampling must be reproducible and must not
silently degrade to "complete call stacks" when the kernel denies symbols.
This module never scans the host for processes, never kills anything and never
attaches to a PID whose ``(pid, start_ticks)`` identity the caller did not freeze
first. All text parsing is pure so it can be regression-tested without perf.
"""

import math
import os
from pathlib import Path
import re
import subprocess
import tempfile

MAX_TEXT = 4 * 1024 * 1024
MAX_ROWS = 20_000
OVERHEAD_SUM_TOLERANCE = 0.05
TOOLS_ROOT = Path('/usr/lib/linux-tools')
SYSTEM_ENTRY = Path('/usr/bin/perf')

_VERSION = re.compile(r'perf version (\d+(?:\.\d+)*)')
# perf abbreviates large sample counts (e.g. "1K"), so the header count is a
# display value only; the exact figure is read from Event count when present.
_SAMPLES = re.compile(r"^#\s*Samples:\s*(\d+(?:\.\d+)?)([KMG]?)\s+of event '([^']*)'\s*$")
_SUFFIX = {'': 1, 'K': 1024, 'M': 1024 ** 2, 'G': 1024 ** 3}
_LOST = re.compile(r'^#\s*Total Lost Samples:\s*(\d+(?:\.\d+)?)([KMG]?)\s*$')
_EVENT_COUNT = re.compile(r'^#\s*Event count \(approx\.\):\s*(\d+)\s*$')
_ROW = re.compile(r'^\s*(\d+(?:\.\d+)?)%\s+\[(.)\]\s+(\S+)\s+(\S+)\s*$')
_OVERHEAD_HEADER = re.compile(r'^#\s*Overhead\b')

KALLSYMS_RESTRICTED = 'kernel address maps'
KALLSYMS_HINT = 'kptr_restrict'


def parse_version(text):
    """Return the perf version tuple, or None when the tool printed none."""
    if not isinstance(text, str):
        raise ValueError('invalid_perf_version_input')
    match = _VERSION.search(text)
    if not match:
        return None
    parts = match.group(1).split('.')
    if len(parts) > 4:
        return None
    return tuple(int(part) for part in parts)


def discover(release=None, tools_root=TOOLS_ROOT, system_entry=SYSTEM_ENTRY,
             version_of=None):
    """Find perf binaries without relying on PATH lookup order.

    ``version_of`` lets callers inject a probe for tests; it must return a dict
    ``{'version': tuple|None, 'executable': bool}`` for one path.
    """
    if version_of is None:
        version_of = _probe_version
    running = release if release is not None else os.uname().release
    candidates = []
    try:
        entries = sorted(Path(tools_root).iterdir(), key=lambda item: item.name)
    except OSError:
        entries = []
    for entry in entries:
        if not entry.is_dir():
            continue
        binary = entry / 'perf'
        if not binary.exists():
            continue
        probe = version_of(binary)
        candidates.append({'path': str(binary), 'release': entry.name,
                           'version': probe['version'],
                           'executable': probe['executable'],
                           'source': 'tools_root'})
    if Path(system_entry).exists():
        probe = version_of(Path(system_entry))
        candidates.append({'path': str(system_entry), 'release': None,
                           'version': probe['version'],
                           'executable': probe['executable'],
                           'source': 'system_entry'})
    usable = [row for row in candidates if row['executable']]
    exact = [row for row in usable if row['release'] == running]
    ranked = sorted(
        (row for row in usable if row['version']),
        key=lambda row: (row['version'], row['release'] == running,
                         row['source'] == 'tools_root'),
        reverse=True)
    if exact:
        selected, reason = exact[0], 'running_release'
    elif ranked:
        selected, reason = ranked[0], 'other_release_fallback'
    elif usable:
        selected, reason = usable[0], 'system_entry_without_version'
    else:
        selected, reason = None, 'no_usable_perf'
    return {'kernel_release': running, 'candidates': candidates,
            'selected': selected, 'selection_reason': reason,
            'system_entry_is_wrapper': bool(
                Path(system_entry).exists()
                and not any(row['path'] == str(system_entry)
                            and row['release'] is None and row['version']
                            for row in usable))}


def _probe_version(path):
    """Read ``perf --version``; a kernel-lookup wrapper usually exits nonzero."""
    try:
        done = subprocess.run([str(path), '--version'], capture_output=True,
                              text=True, timeout=30, env=isolated_perf_env(), check=False)
    except (OSError, subprocess.SubprocessError):
        return {'version': None, 'executable': False}
    version = parse_version(done.stdout or '') or parse_version(done.stderr or '')
    return {'version': version, 'executable': version is not None}


def isolated_perf_env(root=None):
    """Allowlist only runtime essentials; never inherit credentials or proxies."""
    env = {'PATH': '/usr/bin:/bin:/usr/sbin:/sbin', 'LC_ALL': 'C', 'LANG': 'C'}
    if root is not None:
        env.update({'HOME': str(Path(root) / 'perf-home'),
                    'TMPDIR': str(Path(root) / 'perf-tmp')})
    return env


def stderr_diagnostics(text):
    """Classify perf stderr without treating a warning as a symbolization success."""
    if not isinstance(text, str):
        raise ValueError('invalid_perf_stderr')
    lowered = text.lower()
    restricted = (KALLSYMS_RESTRICTED in lowered
                  or KALLSYMS_HINT in lowered)
    codes = []
    if restricted:
        codes.append('kernel_kallsyms_restricted')
    if 'kernel modules' in lowered:
        codes.append('kernel_modules_unresolved')
    return {'kernel_symbolization_possible': not restricted,
            'codes': sorted(set(codes)),
            'stderr_bytes': len(text)}


def parse_report(text):
    """Parse ``perf report --stdio -g none`` output into numeric rows."""
    if not isinstance(text, str) or len(text) > MAX_TEXT:
        raise ValueError('invalid_perf_report_text')
    samples = event = None
    samples_scaled = False
    lost = 0
    event_count = None
    rows = []
    after_header = False
    for line in text.splitlines():
        if samples is None:
            match = _SAMPLES.match(line)
            if match:
                samples = int(round(float(match.group(1)) * _SUFFIX[match.group(2)]))
                samples_scaled = bool(match.group(2))
                event = match.group(3)
                continue
        lost_match = _LOST.match(line)
        if lost_match:
            lost = int(round(float(lost_match.group(1)) * _SUFFIX[lost_match.group(2)]))
            continue
        count = _EVENT_COUNT.match(line)
        if count:
            event_count = int(count.group(1))
            continue
        if _OVERHEAD_HEADER.match(line):
            after_header = True
            continue
        if not after_header:
            continue
        match = _ROW.match(line)
        if match:
            rows.append({'overhead_pct': round(float(match.group(1)), 6),
                         'space': match.group(2),
                         'symbol': match.group(3),
                         'object': match.group(4)})
            if len(rows) > MAX_ROWS:
                raise ValueError('perf_report_row_limit')
    if samples is None:
        raise ValueError('perf_report_missing_samples')
    if not rows:
        raise ValueError('perf_report_missing_rows')
    for row in rows:
        value = row['overhead_pct']
        if not math.isfinite(value) or value < 0 or value > 100:
            raise ValueError('perf_report_invalid_overhead')
    total = round(math.fsum(row['overhead_pct'] for row in rows), 6)
    userspace = round(math.fsum(r['overhead_pct'] for r in rows if r['space'] == '.'), 6)
    kernel = round(math.fsum(r['overhead_pct'] for r in rows if r['space'] == 'k'), 6)
    if total > 100 + OVERHEAD_SUM_TOLERANCE:
        raise ValueError('perf_report_overhead_sum')
    unresolved = sum(1 for r in rows if r['space'] == 'k'
                     and (r['symbol'].startswith('0x') or r['symbol'] == '[unknown]'))
    top = sorted((r for r in rows if r['space'] == '.'),
                 key=lambda r: (-r['overhead_pct'], r['symbol']))[:10]
    return {'samples': samples, 'samples_scaled': samples_scaled,
            'event': event, 'lost_samples': lost,
            'event_count': event_count, 'row_count': len(rows),
            'overhead_sum_pct': total, 'userspace_pct': userspace,
            'kernel_pct': kernel, 'unresolved_kernel_rows': unresolved,
            'rows': rows,
            'top_userspace': [{'symbol': r['symbol'], 'object': r['object'],
                               'overhead_pct': r['overhead_pct']} for r in top]}


def userspace_symbolized(report):
    """True only when real named user-space symbols were resolved."""
    if not isinstance(report, dict):
        raise ValueError('invalid_perf_report')
    if report.get('samples', 0) <= 0 or report.get('userspace_pct', 0) <= 0:
        return False
    return any(not row['symbol'].startswith('0x') and row['symbol'] != '[unknown]'
               for row in report['top_userspace'])


def summarize(tool, record, report=None, stderr_text='', error=None):
    """Desensitized capture summary; never claims performance acceptance."""
    if not isinstance(record, dict):
        raise ValueError('invalid_perf_record')
    diagnostics = stderr_diagnostics(stderr_text)
    reasons = []
    parsed = None
    if error is not None:
        reasons.append('report_unavailable')
    else:
        try:
            parsed = parse_report(report or '')
        except ValueError as exc:
            reasons.append(str(exc))
    symbolization = bool(parsed is not None and userspace_symbolized(parsed))
    record_complete = record.get('exit_code') == 0 and not record.get('timed_out')
    if 'still_attached' in record:
        import signal
        record_complete = bool(
            record.get('still_attached')
            and record.get('stopped_by_our_sigint')
            and not record.get('attach_stopped_early')
            and not record.get('timed_out')
            and record.get('exit_code') in (0, -int(signal.SIGINT)))
    sample_loss_free = parsed is not None and parsed.get('lost_samples') == 0
    if parsed is not None and not sample_loss_free:
        reasons.append('perf_samples_lost')
    if not record_complete:
        reasons.append('perf_record_incomplete')
    if not symbolization and 'no_named_userspace_symbols' not in reasons:
        reasons.append('no_named_userspace_symbols')
    if not diagnostics['kernel_symbolization_possible']:
        reasons.append('kernel_symbols_restricted')
    return {
        'schema_version': 1,
        'measurement_kind': 'perf_callstack_capture',
        'tool': {'path': tool['path'], 'release': tool['release'],
                 'version': list(tool['version']) if tool.get('version') else None,
                 'source': tool['source']},
        'record': {'exit_code': record['exit_code'],
                   'timed_out': bool(record['timed_out']),
                   'wall_seconds': record['wall_seconds']},
        'attach': (None if 'still_attached' not in record else {
            'still_attached_at_stop': bool(record['still_attached']),
            'stopped_early': bool(record.get('attach_stopped_early')),
            'stopped_by_our_sigint': bool(record.get('stopped_by_our_sigint')),
        }),
        'report': parsed,
        'sample_count_note': ('display_rounded by perf header' if parsed and
                              parsed.get('samples_scaled') else 'exact'),
        'diagnostics': diagnostics,
        'acceptance': {'eligible': False,
                       'userspace_symbolized': symbolization,
                       'profile_usable': bool(symbolization and sample_loss_free
                                               and record_complete),
                       'kernel_symbolized': False if not diagnostics['kernel_symbolization_possible']
                       else 'unverified',
                       'reasons': sorted(set(reasons))},
    }


def identity_matches(pid, start_ticks, proc_root=Path('/proc')):
    """Guard before attaching: a recycled PID must never be profiled silently."""
    if type(pid) is not int or pid < 1 or type(start_ticks) is not int or start_ticks < 0:
        raise ValueError('invalid_perf_pid_identity')
    raw = Path(proc_root, str(pid), 'stat')
    try:
        text = raw.read_text()
    except OSError:
        return False
    try:
        fields = text.rsplit(')', 1)[1].split()
        return int(fields[19]) == start_ticks
    except (IndexError, ValueError):
        return False


def run_record(argv, data_path, *, tool, timeout=300, root=None, rate=199,
               event=None):
    """Record an owned command or an already-frozen ``-p`` target."""
    command = [tool['path'], 'record', '-o', str(data_path), '-F', str(rate),
               '-g', '--call-graph', 'fp']
    if event:
        command += ['-e', event]
    command += ['--'] + [str(item) for item in argv]
    return _run(command, timeout=timeout, root=root)


def run_report(data_path, *, tool, timeout=300, root=None, percent_limit=0):
    command = [tool['path'], 'report', '-i', str(data_path), '--stdio',
               '--no-children', '-F', 'overhead,symbol,dso', '-g', 'none',
               '--percent-limit', str(percent_limit)]
    return _run(command, timeout=timeout, root=root)


def run_attach(pid, start_ticks, data_path, *, tool, seconds, root=None,
               rate=199, event=None, proc_root=Path('/proc'), settle=30.0):
    """Attach only to a caller-frozen identity, then stop on our own SIGINT.

    The target is never scoped by name or host scan; a recycled PID is refused
    before any arm and reported again after capture so a mid-run reuse cannot
    be presented as one process.
    """
    import signal
    import time
    if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('invalid_perf_attach_seconds')
    if not identity_matches(pid, start_ticks, proc_root=proc_root):
        raise ValueError('perf_identity_mismatch')
    command = [tool['path'], 'record', '-o', str(data_path), '-F', str(rate),
               '-g', '--call-graph', 'fp']
    if event:
        command += ['-e', event]
    command += ['-p', str(pid)]
    started = time.monotonic()
    stdout_file = tempfile.TemporaryFile()
    stderr_file = tempfile.TemporaryFile()
    try:
        child = subprocess.Popen(command, stdout=stdout_file, stderr=stderr_file,
                                 env=isolated_perf_env(root),
                                 start_new_session=True)
    except OSError:
        stdout_file.close()
        stderr_file.close()
        return {'exit_code': None, 'timed_out': True,
                'wall_seconds': round(time.monotonic() - started, 3),
                'stdout': '', 'stderr': '', 'attach_stopped_early': False,
                'still_attached': False, 'stopped_by_our_sigint': False}
    deadline = started + seconds
    stopped_early = False
    while time.monotonic() < deadline:
        if child.poll() is not None:
            stopped_early = True
            break
        time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
    still_attached = child.poll() is None
    stopped_by_our_sigint = False
    if still_attached:
        try:
            child.send_signal(signal.SIGINT)
            stopped_by_our_sigint = True
        except OSError:
            pass
    timed_out = False
    try:
        child.wait(timeout=settle)
    except subprocess.TimeoutExpired:
        timed_out = True
        # We started perf in its own session, so the whole group is ours to stop.
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except OSError:
            child.kill()
        child.wait(timeout=settle + 10)
    stdout_file.seek(0, os.SEEK_END)
    stderr_file.seek(0, os.SEEK_END)
    stdout_file.seek(max(0, stdout_file.tell() - MAX_TEXT))
    stderr_file.seek(max(0, stderr_file.tell() - MAX_TEXT))
    stdout = stdout_file.read(MAX_TEXT).decode('utf-8', errors='replace')
    stderr = stderr_file.read(MAX_TEXT).decode('utf-8', errors='replace')
    stdout_file.close()
    stderr_file.close()
    return {'exit_code': child.returncode, 'timed_out': timed_out,
            'wall_seconds': round(time.monotonic() - started, 3),
            'stdout': stdout, 'stderr': stderr,
            'attach_stopped_early': stopped_early,
            'still_attached': still_attached,
            'stopped_by_our_sigint': stopped_by_our_sigint}


def capture_succeeded(record, data_path):
    """Accept a recording only when a nonempty, complete capture was produced."""
    if not isinstance(record, dict):
        raise ValueError('invalid_perf_record')
    if not Path(data_path).exists() or Path(data_path).stat().st_size <= 0:
        return False
    if record.get('timed_out'):
        return False
    if 'still_attached' in record:
        import signal
        return bool(record['still_attached']
                    and record.get('stopped_by_our_sigint')
                    and not record.get('attach_stopped_early')
                    and record['exit_code'] in (0, -int(signal.SIGINT)))
    return record['exit_code'] == 0


def _run(command, *, timeout, root):
    import time
    started = time.monotonic()
    try:
        done = subprocess.run(command, capture_output=True, text=True,
                              timeout=timeout, env=isolated_perf_env(root),
                              check=False)
    except subprocess.TimeoutExpired:
        return {'exit_code': None, 'timed_out': True,
                'wall_seconds': round(time.monotonic() - started, 3),
                'stdout': '', 'stderr': ''}
    return {'exit_code': done.returncode, 'timed_out': False,
            'wall_seconds': round(time.monotonic() - started, 3),
            'stdout': done.stdout[-MAX_TEXT:], 'stderr': done.stderr[-MAX_TEXT:]}
