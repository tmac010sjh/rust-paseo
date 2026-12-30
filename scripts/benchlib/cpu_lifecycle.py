"""Linux exit-time CPU accounting; see rp-4g-daemon-cpu PRD §7.

wait4 rusage includes descendants already waited by that child. Each reap here
therefore covers a disjoint subtree, NOT just one process's own CPU. Only a fresh,
single-purpose helper may become a subreaper or call wait4(-1).
"""

from dataclasses import dataclass
import base64
import ctypes
import json
import math
import os
from pathlib import Path
import resource
import select
import signal
import subprocess
import sys
import time

REAP_TIMEOUT_SECONDS = 5.0
MAX_RECORDS = 4096
MAX_OUTPUT_BYTES = 1024 * 1024
MAX_INTEGER = 2**53 - 1
COLLECTION_ISSUES = frozenset({'exit_record_limit', 'collector_error',
                               'reap_deadline_exceeded', 'stdout_read_error'})


def _integer(value, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_INTEGER:
        raise ValueError('invalid_lifecycle_integer')
    return value


def _usage(usage):
    return {'user_us': round(usage.ru_utime * 1_000_000),
            'system_us': round(usage.ru_stime * 1_000_000)}


def account_lifecycle(trace):
    """Aggregate numeric disjoint wait4 subtrees and verify the kernel total."""
    if (not isinstance(trace, dict) or type(trace.get('schema_version')) is not int
            or trace['schema_version'] != 1 or trace.get('measurement_kind') not in
            ('cpu_lifecycle_fixture', 'cpu_wait4_lifecycle_trace')):
        raise ValueError('invalid_lifecycle_trace')
    window = trace.get('window_seconds')
    if type(window) not in (int, float) or not math.isfinite(window) or window <= 0:
        raise ValueError('invalid_lifecycle_window')
    for key in ('all_children_reaped', 'timed_out', 'stdout_truncated'):
        if type(trace.get(key)) is not bool:
            raise ValueError('invalid_lifecycle_flag')
    cancelled = trace.get('cancelled', False)
    if type(cancelled) is not bool:
        raise ValueError('invalid_lifecycle_flag')
    records = trace.get('records')
    if not isinstance(records, list) or len(records) > MAX_RECORDS:
        raise ValueError('invalid_lifecycle_records')
    roots = []
    for index, row in enumerate(records):
        if not isinstance(row, dict) or type(row.get('is_root')) is not bool:
            raise ValueError('invalid_lifecycle_record')
        if _integer(row.get('record_id'), 1) != index + 1:
            raise ValueError('invalid_lifecycle_record_id')
        for key in ('user_us', 'system_us', 'maxrss_kib'):
            _integer(row.get(key))
        if not -255 <= _integer(row.get('exit_code'), -255) <= 255:
            raise ValueError('invalid_lifecycle_exit_code')
        if row['is_root']:
            roots.append(row)
    if len(roots) > 1:
        raise ValueError('duplicate_lifecycle_root')
    issues = trace.get('collection_issues', [])
    if not isinstance(issues, list) or any(type(s) is not str or s not in COLLECTION_ISSUES for s in issues):
        raise ValueError('invalid_lifecycle_issues')
    issues = set(issues)
    if not roots:
        issues.add('root_exit_record_missing')
    if not trace['all_children_reaped']:
        issues.add('children_not_fully_reaped')
    totals = {key: sum(row[key] for row in records) for key in ('user_us', 'system_us')}
    kernel_delta = None
    usage_points = [trace.get(f'children_usage_{point}') for point in ('before', 'after')]
    if any(point is None for point in usage_points):
        issues.add('kernel_usage_missing')
        usage_matches = False
    else:
        for point in usage_points:
            if not isinstance(point, dict):
                raise ValueError('invalid_lifecycle_kernel_usage')
            for key in totals:
                _integer(point.get(key))
        kernel_delta = {key: usage_points[1][key] - usage_points[0][key] for key in totals}
        if any(value < 0 for value in kernel_delta.values()):
            issues.add('kernel_usage_regressed')
        # Each wait4 row and the aggregate kernel counter are rounded to a
        # microsecond separately, so their sum may differ by <= one us per row.
        tolerance = len(records)
        usage_matches = all(abs(kernel_delta[key] - totals[key]) <= tolerance
                            for key in totals)
        if not usage_matches:
            issues.add('kernel_usage_mismatch')
    complete = not issues

    def scope(rows):
        user = sum(row['user_us'] for row in rows) / 1_000_000
        system = sum(row['system_us'] for row in rows) / 1_000_000
        cpu = user + system
        return {'reaped_subtrees': len(rows), 'user_seconds': user, 'system_seconds': system,
                'observed_cpu_seconds': cpu, 'observed_cpu_pct': 100 * cpu / window,
                'cpu_mean_pct': 100 * cpu / window if complete else None}

    return {
        'schema_version': 1, 'measurement_kind': trace['measurement_kind'],
        'cpu_convention': 'one logical core = 100%', 'window_seconds': window,
        'coverage': 'disjoint_waited_subtrees_of_isolated_subreaper', 'precision_us': 1,
        'complete': complete, 'issues': sorted(issues), 'total': scope(records),
        'root_wait4_inclusive': scope(roots) if roots else None,
        'adopted_wait4_subtrees': scope([row for row in records if not row['is_root']]),
        'kernel_usage_delta': kernel_delta,
        'kernel_usage_matches': usage_matches,
        'root_exit_code': roots[0]['exit_code'] if roots else None,
        'timed_out': trace['timed_out'], 'stdout_truncated': trace['stdout_truncated'],
        **({'cancelled': True} if cancelled else {}),
        'workload_successful': (complete and not cancelled and bool(roots) and roots[0]['exit_code'] == 0
                                and not trace['timed_out'] and not trace['stdout_truncated']),
        'rss_peak_bytes': None,
        'max_reaped_ru_maxrss_kib': max((row['maxrss_kib'] for row in records), default=None),
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['lifecycle_accounting_not_performance_acceptance']},
    }


def _direct_children():
    # Single-threaded helper; these are ONLY its own direct/adopted children.
    text = Path(f'/proc/self/task/{os.getpid()}/children').read_text()
    return [_integer(int(pid), 1) for pid in text.split()]


def _enable_child_subreaper():
    if len(list(Path('/proc/self/task').iterdir())) != 1 or _direct_children():
        raise RuntimeError('lifecycle_helper_not_fresh_and_single_threaded')
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise RuntimeError('lifecycle_subreaper_unavailable')
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)


@dataclass
class OwnedTreeResult:
    trace: dict
    report: dict
    stdout: bytes  # Private result for the caller; never emitted as metric/log text.
    collector_usage: dict | None = None  # Worker CPU, kept outside CLI/driver scopes.


def run_owned_tree(argv, *, isolated_helper=False, timeout_seconds=10.0,
                   kill_grace_seconds=0.1, max_output_bytes=MAX_OUTPUT_BYTES,
                   cwd=None, env=None, cancel_requested=None):
    """Run one command from a dedicated helper, not the benchmark event loop.

    All subreaper/wait/signal state is confined to that short-lived helper. No
    asyncio/Popen watcher may compete to reap its children. wait4(-1) is safe
    ONLY because the helper initially has no other children or threads.
    """
    if isolated_helper is not True:
        raise ValueError('lifecycle_requires_isolated_helper')
    if (not isinstance(argv, (list, tuple)) or not argv
            or any(not isinstance(arg, str) or '\0' in arg for arg in argv)):
        raise ValueError('invalid_owned_argv')
    for value in (timeout_seconds, kill_grace_seconds):
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError('invalid_lifecycle_deadline')
    if type(max_output_bytes) is not int or not 0 <= max_output_bytes <= MAX_OUTPUT_BYTES:
        raise ValueError('invalid_lifecycle_output_limit')
    _enable_child_subreaper()
    before = _usage(resource.getrusage(resource.RUSAGE_CHILDREN))
    started = time.monotonic()
    child = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                             start_new_session=True, close_fds=True)
    records, captured, issues = [], bytearray(), set()
    timed_out = all_reaped = cancelled = False
    observed_output = 0
    stdout_eof = False
    root_recorded = False
    os.set_blocking(child.stdout.fileno(), False)

    def drain():
        nonlocal observed_output, stdout_eof
        # Bound per-pass work: output floods cannot starve reaping or deadlines.
        for _ in range(16):
            try:
                chunk = os.read(child.stdout.fileno(), 65536)
            except BlockingIOError:
                break
            if not chunk:
                stdout_eof = True
                break
            observed_output += len(chunk)
            captured.extend(chunk[:max(0, max_output_bytes - len(captured))])

    def reap():
        nonlocal all_reaped, root_recorded
        while True:
            try:
                # On Linux an exit can become waitable before the dying task
                # finishes its last scheduler tick. Reaping in that interval
                # can give wait4 and RUSAGE_CHILDREN different CPU totals.
                # Leave the zombie owned by this single-threaded subreaper,
                # yield once, then collect the very same PID and its usage.
                pending = os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                if pending is None:
                    return
                time.sleep(0)
                pid, status, usage = os.wait4(pending.si_pid, os.WNOHANG)
            except InterruptedError:
                continue
            except ChildProcessError:
                all_reaped = True
                return
            if pid == 0:
                return
            is_root = pid == child.pid and not root_recorded
            code = os.waitstatus_to_exitcode(status)
            if is_root:
                root_recorded = True
                child.returncode = code
            if len(records) < MAX_RECORDS:
                records.append({'record_id': len(records) + 1, 'is_root': is_root,
                                'exit_code': code, **_usage(usage),
                                'maxrss_kib': usage.ru_maxrss})
            else:
                issues.add('exit_record_limit')

    def signal_owned(signum):
        # A listed child cannot have its PID recycled before THIS helper reaps
        # it. No other reaper/thread is permitted, and no wait runs in this loop.
        for pid in _direct_children():
            try:
                os.kill(pid, signum)
            except ProcessLookupError:
                pass

    def finish_remaining():
        deadline = time.monotonic() + REAP_TIMEOUT_SECONDS
        while not all_reaped and time.monotonic() < deadline:
            signal_owned(signal.SIGKILL)
            reap()
            try:
                drain()
            except OSError:
                issues.add('stdout_read_error')
            if not all_reaped:
                time.sleep(0.005)
        if not all_reaped:
            issues.add('reap_deadline_exceeded')

    try:
        term_at = None
        while not all_reaped:
            drain()
            reap()
            if all_reaped:
                break
            now = time.monotonic()
            if term_at is None:
                if cancel_requested is not None and cancel_requested():
                    # The caller abandoned this collection, not necessarily due
                    # to a CLI timeout. Keep reaping, including adopted children.
                    cancelled = True
                    term_at = now
                elif now - started >= timeout_seconds:
                    timed_out, term_at = True, now
            if term_at is not None:
                signal_owned(signal.SIGTERM if now - term_at < kill_grace_seconds else signal.SIGKILL)
                if now - term_at > kill_grace_seconds + REAP_TIMEOUT_SECONDS:
                    issues.add('reap_deadline_exceeded')
                    break
            # Wake on the CLI's output/EOF, not a fixed sleep per request.
            # A closed pipe is always readable: back off while reaping instead.
            if stdout_eof:
                time.sleep(0.005 if root_recorded else 0.0005)
            else:
                select.select([child.stdout], [], [], 0.005)
    except Exception:
        # No exception text, command output or environment is put in a report.
        issues.add('collector_error')
    finally:
        try:
            if not all_reaped:
                finish_remaining()
            drain()
        finally:
            child.stdout.close()

    if all_reaped and not stdout_eof:
        issues.add('collector_error')
    trace = {
        'schema_version': 1, 'measurement_kind': 'cpu_wait4_lifecycle_trace',
        'window_seconds': time.monotonic() - started,
        'all_children_reaped': all_reaped, 'timed_out': timed_out, 'cancelled': cancelled,
        'stdout_truncated': observed_output > max_output_bytes,
        'records': records, 'collection_issues': sorted(issues),
        'children_usage_before': before,
        'children_usage_after': _usage(resource.getrusage(resource.RUSAGE_CHILDREN)),
    }
    return OwnedTreeResult(trace, account_lifecycle(trace), bytes(captured))


WORKER = Path(__file__).with_name('cpu_lifecycle_worker.py')
MAX_WORKER_RESPONSE_BYTES = 8 * 1024 * 1024


# The synchronous subreaper imports this module too. Only the parent driver
# needs asyncio, including when a busy pool must spawn a new worker.
async def _spawn_worker(cwd, env, *, persistent):
    import asyncio

    return await asyncio.create_subprocess_exec(
        sys.executable, '-B', str(WORKER), *(['--persistent'] if persistent else []),
        cwd=str(cwd), env=env, start_new_session=True, stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        limit=MAX_WORKER_RESPONSE_BYTES)


async def _exchange(worker, request):
    worker.stdin.write(request)
    await worker.stdin.drain()
    return await worker.stdout.readline(), None


class LifecycleWorkers:
    """Reuse idle collectors only; never queue arrivals behind a busy worker."""

    def __init__(self, cwd, env):
        self.cwd = Path(cwd)
        self.env = dict(env)
        self.idle = []
        self.closed = False
        self.cancelled_during_acquire = 0

    async def acquire(self, cwd, env):
        import asyncio

        if self.closed or Path(cwd) != self.cwd or env != self.env:
            raise RuntimeError('lifecycle_worker_scope_changed')
        if self.idle:
            return self.idle.pop()
        try:
            return await self._start_collector()
        except asyncio.CancelledError:
            self.cancelled_during_acquire += 1
            raise

    async def _start_collector(self):
        import asyncio

        worker = await _spawn_worker(self.cwd, self.env, persistent=True)
        try:
            if await asyncio.wait_for(worker.stdout.readline(), 10) != b'ready\n':
                raise RuntimeError('lifecycle_worker_not_ready')
            return worker
        except BaseException:
            # No request was sent; the worker has no CLI or adopted children.
            if worker.returncode is None:
                try:
                    worker.kill()
                except ProcessLookupError:
                    pass
            await worker.wait()
            raise

    async def prepare(self):
        self.idle.append(await self.acquire(self.cwd, self.env))

    async def close(self):
        import asyncio

        # offer_load has already drained or cancelled every in-flight call.
        self.closed = True
        workers, self.idle = self.idle, []
        for worker in workers:
            worker.stdin.close()
        await asyncio.gather(*(worker.wait() for worker in workers))


async def _stop_worker(worker, communication, kill_grace_seconds):
    import asyncio

    # The CLI starts a separate session. Killing the subreaper first would
    # orphan that entire tree. Let it finish both reap passes while still
    # draining its response, even if the caller no longer needs the result.
    worker.stdin.close()  # Also unblock a reusable worker between requests.
    try:
        worker.terminate()
    except ProcessLookupError:
        pass
    try:
        await asyncio.wait_for(worker.wait(), kill_grace_seconds + 2 * REAP_TIMEOUT_SECONDS + 1)
    except asyncio.TimeoutError:
        try:
            worker.kill()
        except ProcessLookupError:
            pass
        await worker.wait()
    reply, = await asyncio.gather(communication, return_exceptions=True)
    if worker.returncode == 0 and not isinstance(reply, BaseException):
        return reply[0]


def _cancelled_ledger(response, max_output_bytes):
    """Recover only verified numbers. Never return a cancelled CLI's output."""
    if not response or len(response) > MAX_WORKER_RESPONSE_BYTES:
        return None
    try:
        result = _decode_response(response, max_output_bytes)
        report = account_lifecycle(result.trace)
        if (report['measurement_kind'] != 'cpu_wait4_lifecycle_trace'
                or not report['complete'] or not report['kernel_usage_matches']
                or report != result.report):
            return None
    except (ValueError, TypeError, KeyError, RuntimeError, OverflowError, RecursionError):
        return None
    # The worker could already have written a successful exit when the
    # deadline fired in the driver. The request still failed in that race.
    return dict(report, cancelled=True, workload_successful=False), result.collector_usage


async def run_owned_tree_async(argv, *, cwd, env, timeout_seconds=10.0,
                               kill_grace_seconds=0.1,
                               max_output_bytes=MAX_OUTPUT_BYTES, workers=None,
                               on_cancelled_ledger=None):
    """Collect one short-lived CLI from an exclusive subreaper child process.

    The asyncio benchmark process never calls wait4(-1) and never becomes a
    subreaper. The worker owns at most one live CLI tree and receives only
    the already allowlisted environment.
    """
    import asyncio

    if (not isinstance(argv, (list, tuple)) or not argv
            or any(not isinstance(arg, str) or '\0' in arg for arg in argv)):
        raise ValueError('invalid_owned_argv')
    for value in (timeout_seconds, kill_grace_seconds):
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError('invalid_lifecycle_deadline')
    if type(max_output_bytes) is not int or not 0 <= max_output_bytes <= MAX_OUTPUT_BYTES:
        raise ValueError('invalid_lifecycle_output_limit')
    if not isinstance(cwd, (str, os.PathLike)):
        raise ValueError('invalid_lifecycle_cwd')
    if env is not None and not isinstance(env, dict):
        raise ValueError('invalid_lifecycle_env')
    request = json.dumps({
        'argv': list(argv), 'timeout_seconds': timeout_seconds,
        'kill_grace_seconds': kill_grace_seconds, 'max_output_bytes': max_output_bytes,
    }, separators=(',', ':'), allow_nan=False).encode() + b'\n'
    if len(request) > 1 * 1024 * 1024:
        raise ValueError('lifecycle_worker_request_too_large')
    if workers is None:
        worker = await _spawn_worker(cwd, env, persistent=False)
        communication = asyncio.create_task(worker.communicate(request))
    else:
        worker = await workers.acquire(cwd, env)
        communication = asyncio.create_task(_exchange(worker, request))
    try:
        response, _ = await asyncio.wait_for(
            asyncio.shield(communication), timeout_seconds + kill_grace_seconds + 7.0)
        if worker.returncode not in (None, 0) or len(response) > MAX_WORKER_RESPONSE_BYTES:
            raise RuntimeError('lifecycle_worker_failed')
        result = _decode_response(response, max_output_bytes)
        if workers is not None:
            if (not workers.closed and worker.returncode is None
                    and result.report.get('workload_successful') is True):
                workers.idle.append(worker)
            else:
                worker.stdin.close()
                await worker.wait()
    except BaseException as error:
        reply = await _stop_worker(worker, communication, kill_grace_seconds)
        if isinstance(error, asyncio.CancelledError) and on_cancelled_ledger is not None:
            ledger = _cancelled_ledger(reply, max_output_bytes)
            if ledger is not None:
                on_cancelled_ledger(*ledger)
        raise
    return result


def _decode_response(response, max_output_bytes):
    try:
        payload = json.loads(response)
        if (not isinstance(payload, dict) or payload.get('schema_version') != 1
                or not isinstance(payload.get('trace'), dict)
                or not isinstance(payload.get('report'), dict)
                or not isinstance(payload.get('collector_usage'), dict)
                or not isinstance(payload.get('stdout_b64'), str)):
            raise ValueError
        stdout = base64.b64decode(payload['stdout_b64'], validate=True)
        if len(stdout) > max_output_bytes:
            raise ValueError
        usage = payload['collector_usage']
        if (type(usage.get('user_us')) is not int or usage['user_us'] < 0
                or type(usage.get('system_us')) is not int or usage['system_us'] < 0):
            raise ValueError
    except (ValueError, TypeError, KeyError, json.JSONDecodeError,
            base64.binascii.Error, OverflowError):
        raise RuntimeError('lifecycle_worker_failed') from None
    return OwnedTreeResult(payload['trace'], payload['report'], stdout, usage)


def summarize_lifecycle_reports(reports, window_seconds, collection_errors=0):
    """Aggregate disjoint CLI wait4 reports over the full load window."""
    if (type(window_seconds) not in (int, float) or not math.isfinite(window_seconds)
            or window_seconds <= 0):
        raise ValueError('invalid_lifecycle_summary_window')
    if not isinstance(reports, list):
        raise ValueError('invalid_lifecycle_summary_reports')
    issues = set()
    user = system = 0.0
    rss = []
    successful = failed = timed_out = cancelled = 0
    complete = collection_errors == 0 and bool(reports)
    kernel_matches = True
    for row in reports:
        if not isinstance(row, dict):
            raise ValueError('invalid_lifecycle_summary_report')
        total = row.get('total')
        if not isinstance(total, dict):
            complete = False
            issues.add('invalid_total_scope')
            continue
        values = {}
        for key in ('user_seconds', 'system_seconds'):
            value = total.get(key)
            if (type(value) not in (int, float) or not math.isfinite(value) or value < 0):
                complete = False
                issues.add('invalid_total_scope')
                value = 0
            values[key] = value
        user += values['user_seconds']
        system += values['system_seconds']
        if row.get('complete') is not True:
            complete = False
            issues.add('incomplete_invocation')
        for issue in row.get('issues', []):
            if isinstance(issue, str):
                issues.add(issue)
        kernel_matches = kernel_matches and row.get('kernel_usage_matches') is True
        peak = row.get('max_reaped_ru_maxrss_kib')
        if type(peak) is int and peak >= 0:
            rss.append(peak)
        if row.get('timed_out') is True:
            timed_out += 1
        if row.get('cancelled') is True:
            cancelled += 1
        if row.get('workload_successful') is True and not row.get('cancelled'):
            successful += 1
        else:
            failed += 1
    if collection_errors:
        complete = False
        issues.add('collector_error')
    cpu = user + system
    return {
        'scope': 'short_lived_cli_children_wait4_disjoint_subtrees',
        'coverage': 'each_reaped_cli_exit_subtree',
        'invocations': len(reports) + collection_errors,
        'accounted_invocations': len(reports),
        'successful_invocations': successful,
        'failed_invocations': failed + collection_errors,
        'timed_out_invocations': timed_out,
        'cancelled_invocations': cancelled,
        'collection_errors': collection_errors,
        'complete': complete,
        'issues': sorted(issues),
        'kernel_usage_matches': kernel_matches if reports else False,
        'user_seconds': user,
        'system_seconds': system,
        'observed_cpu_seconds': cpu,
        'observed_cpu_pct': 100 * cpu / window_seconds,
        'cpu_mean_pct': 100 * cpu / window_seconds if complete else None,
        'user_cpu_mean_pct': 100 * user / window_seconds if complete else None,
        'system_cpu_mean_pct': 100 * system / window_seconds if complete else None,
        'rss_max_mib': max(rss, default=None) / 1024 if rss else None,
        'rss_is_per_invocation_max': True,
        'workload_successful': bool(reports) and collection_errors == 0 and failed == 0,
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['cli_lifecycle_accounting_not_performance_acceptance']},
    }


def summarize_collector_usage(usages, window_seconds, collection_errors=0):
    """Keep lifecycle helper CPU separate from driver and CLI CPU."""
    if (type(window_seconds) not in (int, float) or not math.isfinite(window_seconds)
            or window_seconds <= 0 or not isinstance(usages, list)):
        raise ValueError('invalid_collector_summary')
    valid_rows = [row for row in usages if isinstance(row, dict)
                  and type(row.get('user_us')) is int and row['user_us'] >= 0
                  and type(row.get('system_us')) is int and row['system_us'] >= 0]
    user = sum(row['user_us'] for row in valid_rows) / 1_000_000
    system = sum(row['system_us'] for row in valid_rows) / 1_000_000
    complete = (collection_errors == 0 and len(valid_rows) == len(usages)
                and bool(usages))
    if collection_errors:
        complete = False
    cpu = user + system
    return {
        'scope': 'isolated_lifecycle_collector_processes',
        'invocations': len(usages) + collection_errors,
        'complete': complete,
        'issues': [] if complete else ['collector_error'],
        'user_seconds': user, 'system_seconds': system,
        'observed_cpu_seconds': cpu, 'observed_cpu_pct': 100 * cpu / window_seconds,
        'cpu_mean_pct': 100 * cpu / window_seconds if complete else None,
        'user_cpu_mean_pct': 100 * user / window_seconds if complete else None,
        'system_cpu_mean_pct': 100 * system / window_seconds if complete else None,
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['lifecycle_collector_overhead_not_benchmark_scope']},
    }
