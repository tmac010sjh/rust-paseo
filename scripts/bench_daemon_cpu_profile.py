#!/usr/bin/env python3
"""Reproducible call-stack probe for rp-4g. PRD: docs/prd/rp-4g-daemon-cpu.md §4.

Only owned, freshly spawned synthetic workloads are recorded. There is no
arbitrary-PID attach, no host process scan and no production daemon access.
"""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from benchlib import profile  # noqa: E402

C_SOURCE = r"""
volatile unsigned long rp4g_sink;
__attribute__((noinline)) static void rp4g_hot_loop(unsigned long n) {
    for (unsigned long i = 0; i < n; i++) {
        rp4g_sink += (i * 2654435761u) ^ (rp4g_sink >> 3);
    }
}
int main(void) {
    for (int k = 0; k < 600; k++) rp4g_hot_loop(1000000);
    return 0;
}
"""

PY_LOOP = "x=0\nfor i in range(20000000): x=(x+(i*2654435761))&0xffffffff\n"
LONG_C_SOURCE = r"""
#include <signal.h>
#include <stdio.h>
volatile unsigned long long rp4g_sink;
static volatile sig_atomic_t rp4g_stop;
static void rp4g_on_signal(int signal) { (void)signal; rp4g_stop = 1; }
__attribute__((noinline)) static void rp4g_spin(unsigned long long budget) {
    for (unsigned long long i = 0; i < budget; i++)
        rp4g_sink += (i * 2654435761u) ^ (rp4g_sink >> 3);
}
int main(void) {
    struct sigaction action;
    action.sa_handler = rp4g_on_signal;
    sigemptyset(&action.sa_mask);
    action.sa_flags = 0;
    sigaction(SIGTERM, &action, 0);
    sigaction(SIGINT, &action, 0);
    printf("ready\n");
    fflush(stdout);
    while (!rp4g_stop) rp4g_spin(4000000);
    return 0;
}
"""
MIN_TARGET_SECONDS = 0.2


def fail(code, message):
    print(json.dumps({'schema_version': 1, 'error': code,
                      'detail': message}, ensure_ascii=False, sort_keys=True))
    return 2


def cmd_discover(args):
    report = profile.discover()
    if args.output:
        Path(args.output).write_text(json.dumps(report, ensure_ascii=False,
                                                indent=1, sort_keys=True) + '\n')
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0


def cmd_report(args):
    text = Path(args.input).read_text()
    try:
        parsed = profile.parse_report(text)
    except ValueError as exc:
        return fail('perf_report_invalid', str(exc))
    parsed['userspace_symbolized'] = profile.userspace_symbolized(parsed)
    out = json.dumps(parsed, ensure_ascii=False, sort_keys=True)
    if args.output:
        Path(args.output).write_text(out + '\n')
    print(out)
    return 0


def build_workload(root):
    """Compile the owned synthetic CPU workload when a C compiler exists."""
    compiler = shutil.which('cc') or shutil.which('gcc') or shutil.which('clang')
    if not compiler:
        return None, 'no_c_compiler'
    source = Path(root) / 'workload.c'
    binary = Path(root) / 'workload'
    source.write_text(C_SOURCE)
    built = subprocess.run([compiler, '-O1', '-g', '-fno-omit-frame-pointer',
                            '-o', str(binary), str(source)],
                           capture_output=True, text=True, timeout=120)
    if built.returncode != 0 or not binary.exists():
        return None, 'c_compile_failed'
    return [str(binary)], 'c_workload'


def build_attach_target(root):
    """Compile a ready-handshake CPU target that only stops on SIGTERM/SIGINT."""
    compiler = shutil.which('cc') or shutil.which('gcc') or shutil.which('clang')
    if not compiler:
        return None, 'no_c_compiler'
    source = Path(root) / 'target.c'
    binary = Path(root) / 'target'
    source.write_text(LONG_C_SOURCE)
    built = subprocess.run([compiler, '-O1', '-g', '-fno-omit-frame-pointer',
                            '-o', str(binary), str(source)],
                           capture_output=True, text=True, timeout=120)
    if built.returncode != 0 or not binary.exists():
        return None, 'c_compile_failed'
    return str(binary), 'c_attach_target'


def start_owned_target(binary, cwd=None):
    """Spawn only our own binary, freeze its identity, then wait for 'ready'."""
    import signal
    process = subprocess.Popen([str(binary)], stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL, text=True,
                               start_new_session=True, cwd=str(cwd) if cwd else None)
    try:
        identity = read_identity(process.pid)
    except OSError:
        _stop_owned(process)
        return None, None, 'target_identity_unavailable'
    try:
        banner = process.stdout.readline().strip() if process.stdout else ''
    except OSError:
        _stop_owned(process)
        return None, None, 'target_not_ready'
    finally:
        if process.stdout:
            process.stdout.close()
    if banner != 'ready':
        _stop_owned(process)
        return None, None, 'target_not_ready'
    return process, identity, None


def read_identity(pid, proc_root=Path('/proc')):
    """Read starttime from field 22 (index 19 after splitting on ')')."""
    raw = Path(proc_root, str(pid), 'stat').read_text()
    fields = raw.rsplit(')', 1)[1].split()
    if int(raw.split('(', 1)[0].strip()) != pid:
        raise ValueError('target_pid_changed')
    return {'pid': pid, 'start_ticks': int(fields[19])}


def _stop_owned(process, timeout_ms=3000):
    import signal
    import time
    deadline = time.monotonic() + timeout_ms / 1000
    for signal_number in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, signal_number)
        except OSError:
            pass
        while time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.02)
        if process.poll() is not None:
            break
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass
    return process.returncode


def run_attach_probe(root, tool, seconds, timeout, rate, event, args):
    """Owned synthetic target: spawn, freeze identity, attach, then stop."""
    binary, kind = build_attach_target(root)
    if binary is None:
        return None, kind, 1
    process, identity, failure = start_owned_target(binary, cwd=root)
    if process is None:
        return None, failure, 1
    data = root / 'perf.data'
    data.unlink(missing_ok=True)
    try:
        record = profile.run_attach(identity['pid'], identity['start_ticks'], data,
                                    tool=tool, seconds=seconds, root=root,
                                    rate=rate, event=event)
        identity_after = profile.identity_matches(identity['pid'],
                                                  identity['start_ticks'])
        target_stop_code = _stop_owned(process)
    finally:
        if process.poll() is None:
            _stop_owned(process)
    report = None
    report_run = None
    error = None
    if not identity_after:
        error = 'target_identity_changed'
    elif profile.capture_succeeded(record, data):
        report_run = profile.run_report(data, tool=tool, timeout=timeout, root=root)
        if report_run['exit_code'] == 0:
            report = report_run['stdout']
        else:
            error = 'report_exit_nonzero'
    else:
        error = 'record_failed'
    stderr_text = (record['stderr'] or '') + ((report_run or {}).get('stderr') or '')
    summary = profile.summarize(tool, record, report=report,
                                stderr_text=stderr_text, error=error)
    summary['workload'] = {'kind': kind, 'attach_seconds': seconds,
                           'duration_seconds': record['wall_seconds']}
    summary['target'] = {
        'identity_frozen': True,
        'identity_unchanged_after_capture': identity_after,
        'exit_code': target_stop_code,
        'capture_before_target_exit': not record.get('attach_stopped_early', False),
    }
    if not identity_after:
        summary['acceptance']['reasons'] = sorted(
            set(summary['acceptance']['reasons']) | {'target_identity_changed'})
        summary['acceptance']['userspace_symbolized'] = False
    if report_run is not None:
        summary['report_exit'] = report_run['exit_code']
    return summary, kind, 0


def cmd_probe(args):
    if args.mode == 'attach' and not MIN_TARGET_SECONDS <= args.seconds <= 3600:
        return fail('invalid_attach_seconds', 'attach seconds must be 0.2..3600')
    root = Path(args.work_root).resolve()
    (root / 'perf-home').mkdir(parents=True, exist_ok=True)
    (root / 'perf-tmp').mkdir(parents=True, exist_ok=True)
    discovery = profile.discover()
    tool = discovery['selected']
    if not tool or not tool.get('executable'):
        summary = profile.summarize(
            {'path': '/usr/bin/perf', 'release': None, 'version': None,
             'source': 'system_entry'},
            {'exit_code': None, 'timed_out': False, 'wall_seconds': 0.0},
            report=None, stderr_text='', error='no_usable_perf')
        summary['discovery'] = discovery
        _emit(summary, args.output)
        return 1
    if args.mode == 'attach':
        try:
            summary, kind, status = run_attach_probe(
                root, tool, args.seconds, args.timeout, args.rate, args.event, args)
        except ValueError as exc:
            return fail('perf_summary_invalid', str(exc))
        if summary is None:
            payload = {'schema_version': 1, 'error': kind,
                       'measurement_kind': 'perf_callstack_capture'}
            _emit(payload, args.output)
            return 1
        data = root / 'perf.data'
    else:
        argv, kind = build_workload(root)
        if argv is None:
            argv = [sys.executable, '-c', PY_LOOP]
            kind = 'python_workload'
        data = root / 'perf.data'
        if data.exists():
            data.unlink()
        started = time.monotonic()
        record = profile.run_record(argv, data, tool=tool, timeout=args.timeout,
                                    root=root, rate=args.rate, event=args.event)
        error = None
        report = None
        report_run = None
        if record['exit_code'] == 0 and data.exists():
            report_run = profile.run_report(data, tool=tool, timeout=args.timeout,
                                            root=root)
            if report_run['exit_code'] == 0:
                report = report_run['stdout']
            else:
                error = 'report_exit_nonzero'
        else:
            error = 'record_failed'
        stderr_text = (record['stderr'] or '') + ((report_run or {}).get('stderr') or '')
        try:
            summary = profile.summarize(tool, record, report=report,
                                        stderr_text=stderr_text, error=error)
        except ValueError as exc:
            return fail('perf_summary_invalid', str(exc))
        summary['workload'] = {'kind': kind, 'duration_seconds': round(
            time.monotonic() - started, 3)}
        if report_run is not None:
            summary['report_exit'] = report_run['exit_code']
    summary['discovery'] = {'kernel_release': discovery['kernel_release'],
                            'selection_reason': discovery['selection_reason'],
                            'system_entry_is_wrapper': discovery['system_entry_is_wrapper'],
                            'candidates': [
                                {'path': row['path'], 'release': row['release'],
                                 'version': list(row['version']) if row['version'] else None,
                                 'executable': row['executable'],
                                 'source': row['source']}
                                for row in discovery['candidates']]}
    if not args.keep:
        data.unlink(missing_ok=True)
        for name in ('workload', 'workload.c', 'target', 'target.c'):
            Path(root, name).unlink(missing_ok=True)
    _emit(summary, args.output)
    ok = summary['acceptance']['userspace_symbolized']
    return 0 if ok else 1


def _emit(payload, output):
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=1)
    if output:
        Path(output).write_text(text + '\n')
    print(text)


def main(argv=None):
    parser = argparse.ArgumentParser(description='rp-4g reproducible call-stack probe')
    sub = parser.add_subparsers(dest='command', required=True)

    discover = sub.add_parser('discover')
    discover.add_argument('--output')
    discover.set_defaults(func=cmd_discover)

    report = sub.add_parser('report')
    report.add_argument('--input', required=True)
    report.add_argument('--output')
    report.set_defaults(func=cmd_report)

    probe = sub.add_parser('probe')
    probe.add_argument('--work-root', required=True)
    probe.add_argument('--output')
    probe.add_argument('--mode', choices=('record', 'attach'), default='record')
    probe.add_argument('--seconds', type=float, default=8.0,
                       help='attach window for --mode attach')
    probe.add_argument('--timeout', type=int, default=300)
    probe.add_argument('--rate', type=int, default=199)
    probe.add_argument('--event')
    probe.add_argument('--keep', action='store_true')
    probe.set_defaults(func=cmd_probe)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (OSError, ValueError) as exc:
        return fail('perf_cli_error', str(exc))


if __name__ == '__main__':
    sys.exit(main())
