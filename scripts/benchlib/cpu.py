"""Numeric-only CPU accounting prototype. PRD: rp-4g-daemon-cpu.

Process counters already include all threads. Never add child-time counters or
thread counters to them. A sampled tree cannot cover wholly unobserved children.
"""

from collections import Counter
import math
import os
from pathlib import Path
import time

MAX_PROCESSES = 4096
MAX_SNAPSHOTS = 100_000
MAX_INTEGER = 2**53 - 1
FIELDS = ('pid', 'ppid', 'start_ticks', 'user_ticks', 'system_ticks', 'rss_bytes')


def integer(value, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_INTEGER:
        raise ValueError('invalid_cpu_integer')
    return value


def parse_stat(raw, page_size):
    """Read one process stat, including comm with embedded spaces/parentheses."""
    integer(page_size, 1)
    try:
        pid = int(raw.split('(', 1)[0].strip())
        fields = raw.rsplit(')', 1)[1].split()
        if fields[0] in ('Z', 'X', 'x'):
            raise ValueError('process_not_live')
        row = dict(zip(FIELDS, (pid, int(fields[1]), int(fields[19]),
                                int(fields[11]), int(fields[12]),
                                int(fields[21]) * page_size)))
        for key, value in row.items():
            integer(value, 1 if key == 'pid' else 0)
        return row
    except (IndexError, ValueError) as exc:
        raise ValueError('invalid_proc_stat') from exc


def identity(row):
    return row['pid'], row['start_ticks']


def validate_trace(trace):
    if (not isinstance(trace, dict) or type(trace.get('schema_version')) is not int
            or trace['schema_version'] != 1
            or trace.get('measurement_kind') not in ('cpu_accounting_fixture', 'cpu_procfs_trace')):
        raise ValueError('invalid_cpu_trace')
    integer(trace.get('ticks_per_second'), 1)
    root = trace.get('root')
    if not isinstance(root, dict):
        raise ValueError('invalid_cpu_root')
    integer(root.get('pid'), 1)
    integer(root.get('start_ticks'))
    snapshots = trace.get('snapshots')
    if not isinstance(snapshots, list) or not 2 <= len(snapshots) <= MAX_SNAPSHOTS:
        raise ValueError('invalid_cpu_snapshots')
    previous = None
    for snapshot in snapshots:
        if not isinstance(snapshot, dict) or type(snapshot.get('complete')) is not bool:
            raise ValueError('invalid_cpu_snapshot')
        wall = snapshot.get('wall_seconds')
        if (type(wall) not in (int, float) or not math.isfinite(wall) or wall < 0
                or (previous is not None and wall <= previous)):
            raise ValueError('invalid_cpu_clock')
        previous = wall
        rows = snapshot.get('processes')
        if not isinstance(rows, list) or len(rows) > MAX_PROCESSES:
            raise ValueError('invalid_cpu_processes')
        by_pid = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError('invalid_cpu_process')
            for key in FIELDS:
                integer(row.get(key), 1 if key == 'pid' else 0)
            if row['pid'] in by_pid:
                raise ValueError('duplicate_cpu_pid')
            by_pid[row['pid']] = row
        # Empty snapshots are valid diagnostics for an unavailable owned root.
        if by_pid and root['pid'] not in by_pid:
            raise ValueError('foreign_cpu_process')
        for pid in by_pid:
            visited = set()
            while pid != root['pid']:
                if pid in visited or pid not in by_pid:
                    raise ValueError('foreign_cpu_process')
                visited.add(pid)
                pid = by_pid[pid]['ppid']
    return trace


def account_trace(trace):
    validate_trace(trace)
    snapshots = trace['snapshots']
    root = identity(trace['root'])
    window = snapshots[-1]['wall_seconds'] - snapshots[0]['wall_seconds']
    ticks = trace['ticks_per_second']
    scopes = {}
    for name in ('daemon', 'descendants', 'daemon_tree'):
        scopes[name] = {'user': 0, 'system': 0, 'issues': Counter(), 'rss': []}

    def members(snapshot, scope):
        return {identity(row): row for row in snapshot['processes']
                if (scope == 'daemon_tree' or (identity(row) == root) == (scope == 'daemon'))}

    for name, scope in scopes.items():
        for snapshot in snapshots:
            if any(identity(row) == root for row in snapshot['processes']):
                scope['rss'].append(sum(row['rss_bytes'] for row in members(snapshot, name).values()))
        for before, after in zip(snapshots, snapshots[1:]):
            if not before['complete'] or not after['complete']:
                scope['issues']['incomplete_snapshot'] += 1
                continue
            if any(not any(identity(row) == root for row in s['processes']) for s in (before, after)):
                scope['issues']['root_identity_missing'] += 1
                continue
            old, new = members(before, name), members(after, name)
            scope['issues']['process_appeared'] += len(new.keys() - old.keys())
            scope['issues']['process_disappeared'] += len(old.keys() - new.keys())
            for key in old.keys() & new.keys():
                user = new[key]['user_ticks'] - old[key]['user_ticks']
                system = new[key]['system_ticks'] - old[key]['system_ticks']
                if user < 0 or system < 0:
                    scope['issues']['counter_regressed'] += 1
                    continue
                scope['user'] += user
                scope['system'] += system

    report = {
        'schema_version': 1, 'measurement_kind': trace['measurement_kind'],
        'cpu_convention': 'one logical core = 100%', 'window_seconds': window,
        'sample_count': len(snapshots),
        'acceptance': {'eligible': False, 'passed': False,
                       'reasons': ['accounting_prototype_not_performance_acceptance']},
    }
    for name, scope in scopes.items():
        issues = {key: value for key, value in sorted(scope['issues'].items()) if value}
        cpu = (scope['user'] + scope['system']) / ticks
        pct = 100 * cpu / window
        report[name] = {
            'coverage': 'root_process' if name == 'daemon' else 'sampled_processes_only',
            'complete': not issues, 'issues': issues,
            'user_seconds': scope['user'] / ticks, 'system_seconds': scope['system'] / ticks,
            'observed_cpu_seconds': cpu, 'observed_cpu_pct': pct,
            'cpu_mean_pct': pct if not issues else None,
            'rss_peak_bytes': max(scope['rss'], default=None),
        }
    return report


class OwnedTreeSampler:
    """Caller must supply the identity of its own freshly spawned process.

    No process-name matching, host process scanning, arbitrary-PID CLI or kills.
    Reads all task children files because workers can fork outside the main TID.
    """

    def __init__(self, root_pid, root_start_ticks, *, proc_root=Path('/proc')):
        self.root = {'pid': integer(root_pid, 1), 'start_ticks': integer(root_start_ticks)}
        self.proc_root = Path(proc_root)
        self.page_size = os.sysconf('SC_PAGE_SIZE')
        self.ticks = os.sysconf('SC_CLK_TCK')
        self.snapshots = []

    def _row(self, pid):
        row = parse_stat((self.proc_root / str(pid) / 'stat').read_text(), self.page_size)
        if row['pid'] != pid:
            raise ValueError('proc_pid_changed')
        return row

    def sample(self):
        if len(self.snapshots) >= MAX_SNAPSHOTS:
            raise ValueError('cpu_snapshot_limit')
        rows = {}
        complete = True
        pending = [(self.root['pid'], None)]
        try:
            while pending:
                pid, parent = pending.pop()
                if pid in rows:
                    # Duplicate discovery is harmless; a conflicting parent isn't.
                    if parent is not None and rows[pid]['ppid'] != parent:
                        raise ValueError('proc_parent_changed')
                    continue
                if len(rows) >= MAX_PROCESSES:
                    raise ValueError('proc_tree_limit')
                row = self._row(pid)
                if ((parent is None and identity(row) != identity(self.root))
                        or (parent is not None and row['ppid'] != parent)):
                    raise ValueError('proc_identity_changed')
                rows[pid] = row
                task_root = self.proc_root / str(pid) / 'task'
                tasks = list(task_root.iterdir())
                if not tasks:
                    raise ValueError('proc_tasks_missing')
                for task in tasks:
                    if task.name.isdecimal():
                        for child in (task / 'children').read_text().split():
                            pending.append((integer(int(child), 1), pid))
            # A PID recycled during traversal cannot silently change the scope.
            for pid, row in rows.items():
                check = self._row(pid)
                if identity(check) != identity(row) or check['ppid'] != row['ppid']:
                    raise ValueError('proc_identity_changed')
        except (OSError, ValueError):
            complete = False
        snapshot = {'wall_seconds': time.monotonic(), 'complete': complete,
                    'processes': [rows[pid] for pid in sorted(rows)]}
        self.snapshots.append(snapshot)
        return snapshot

    def trace(self):
        return {'schema_version': 1, 'measurement_kind': 'cpu_procfs_trace',
                'ticks_per_second': self.ticks, 'root': dict(self.root),
                'snapshots': list(self.snapshots)}
