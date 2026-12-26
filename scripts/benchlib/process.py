"""Owned process lifecycle and Linux resource sampling. No global process kills."""

import asyncio
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
import os
from pathlib import Path
import signal
import time

from .cpu_lifecycle import run_owned_tree_async


async def stop_child(process):
    """Stop the owned group, even if its leader has already exited.

    Only use with owned start_new_session=True processes, whose PID is also PGID.
    A leader's returncode/wait() cannot tell whether its peers still run or hold
    inherited pipes open. Give the whole group the grace period before SIGKILL.
    """
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    else:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 1.0
        while True:
            try:
                os.killpg(process.pid, 0)
            except ProcessLookupError:
                break
            remaining = deadline - loop.time()
            if remaining <= 0:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                break
            await asyncio.sleep(min(0.02, remaining))
    await process.wait()


def isolated_env(root):
    """Allowlist runtime essentials, deliberately exclude credentials and proxies."""
    result = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "SYSTEMROOT")
              if key in os.environ}
    result.update({
        "HOME": str(root / "user"),
        "PASEO_HOME": str(root / "paseo"),
        "XDG_CONFIG_HOME": str(root / "config"),
        "XDG_CACHE_HOME": str(root / "cache"),
        "XDG_DATA_HOME": str(root / "data"),
        "TMPDIR": str(root / "tmp"),
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    for name in ("user", "paseo", "config", "cache", "data", "tmp"):
        (root / name).mkdir(mode=0o700, exist_ok=True)
    return result


async def spawn_owned(argv, root, env, *, stdin=asyncio.subprocess.DEVNULL,
                      stderr=asyncio.subprocess.DEVNULL, tree_clock=None):
    launcher = tree_clock.launch(argv) if tree_clock is not None else nullcontext((argv, ()))
    with launcher as (command, fds):
        return await asyncio.create_subprocess_exec(
            *command, cwd=root, env=env, start_new_session=True, pass_fds=fds,
            stdin=stdin, stdout=asyncio.subprocess.PIPE, stderr=stderr,
        )


async def run_owned(argv, root, env):
    child = await spawn_owned(argv, root, env)
    try:
        stdout, _ = await child.communicate()
        if child.returncode != 0:
            raise RuntimeError("child_failed")
        return stdout
    finally:
        # Also runs when the request's deadline cancels communicate().
        await stop_child(child)


@dataclass(frozen=True)
class ProcSample:
    wall: float
    cpu_seconds: float
    rss_mib: float
    start_ticks: int
    hwm_mib: float | None = None
    user_seconds: float | None = field(default=None, compare=False)
    system_seconds: float | None = field(default=None, compare=False)


def parse_proc(stat, statm, wall, ticks, page_size):
    # comm may contain spaces and parentheses; fields after the final ')' start at 3.
    fields = stat.rsplit(")", 1)[1].split()
    user = int(fields[11]) / ticks
    system = int(fields[12]) / ticks
    cpu = user + system
    resident = int(statm.split()[1]) * page_size / (1024 * 1024)
    if fields[0] in ("Z", "X", "x") or resident <= 0:
        raise ValueError("process_not_live")
    return ProcSample(wall, cpu, resident, int(fields[19]),
                      user_seconds=user, system_seconds=system)


def sample_proc(pid):
    try:
        directory = Path("/proc") / str(pid)
        sample = parse_proc(
            (directory / "stat").read_text(), (directory / "statm").read_text(),
            time.monotonic(), os.sysconf("SC_CLK_TCK"), os.sysconf("SC_PAGE_SIZE"),
        )
        hwm = next(float(line.split()[1]) / 1024
                   for line in (directory / "status").read_text().splitlines()
                   if line.startswith("VmHWM:"))
        return replace(sample, hwm_mib=hwm)
    except (OSError, ValueError, IndexError, StopIteration):
        return None


def resource_summary(samples, missing):
    cpu = []
    user = []
    system = []
    for before, after in zip(samples, samples[1:]):
        if after.start_ticks != before.start_ticks or after.wall <= before.wall:
            missing += 1
            continue
        total_delta = after.cpu_seconds - before.cpu_seconds
        if total_delta < 0:
            missing += 1
            continue
        cpu.append(100 * total_delta / (after.wall - before.wall))
        if (before.user_seconds is not None and after.user_seconds is not None
                and before.system_seconds is not None and after.system_seconds is not None):
            user_delta = after.user_seconds - before.user_seconds
            system_delta = after.system_seconds - before.system_seconds
            if user_delta < 0 or system_delta < 0:
                missing += 1
                cpu.pop()
                continue
            user.append(user_delta)
            system.append(system_delta)
    rss = [sample.rss_mib for sample in samples]
    elapsed = samples[-1].wall - samples[0].wall if len(samples) > 1 else None
    split_complete = (len(samples) > 1 and not missing and len(user) == len(samples) - 1)
    user_seconds = sum(user) if split_complete else None
    system_seconds = sum(system) if split_complete else None
    return {
        "samples": len(samples), "missing_samples": missing,
        "complete": len(samples) >= 2 and missing == 0,
        "rss_mean_mib": sum(rss) / len(rss) if rss else None,
        "rss_max_mib": max(rss) if rss else None,
        "vmhwm_mib": max((s.hwm_mib for s in samples if s.hwm_mib is not None), default=None),
        "cpu_mean_pct": (100 * (samples[-1].cpu_seconds - samples[0].cpu_seconds) / elapsed
                         if elapsed is not None and not missing else None),
        "cpu_peak_pct": max(cpu) if cpu else None,
        "user_cpu_seconds": user_seconds,
        "system_cpu_seconds": system_seconds,
        "user_cpu_mean_pct": (100 * user_seconds / elapsed
                               if user_seconds is not None and elapsed else None),
        "system_cpu_mean_pct": (100 * system_seconds / elapsed
                                 if system_seconds is not None and elapsed else None),
    }


def daemon_intervals(samples, missing):
    """Use existing procfs samples only, sharing each boundary across adjacent spans."""
    summary = resource_summary(samples, missing)
    if not summary['complete'] or summary['user_cpu_seconds'] is None:
        return None
    start = samples[0].wall
    rows = []
    first = 0
    for i in range(1, len(samples)):
        if i < len(samples) - 1 and samples[i].wall - samples[first].wall < 30:
            continue
        part = resource_summary(samples[first:i + 1], 0)
        rows.append({'start_s': samples[first].wall - start, 'end_s': samples[i].wall - start,
                     **{key: part[key] for key in ('samples', 'cpu_mean_pct', 'user_cpu_mean_pct',
                                                   'system_cpu_mean_pct', 'rss_mean_mib',
                                                   'rss_max_mib', 'vmhwm_mib')}})
        first = i
    return rows


class ResourceGroupMonitor:
    """Sample a fixed set of owned PIDs as one simultaneous resource scope."""

    def __init__(self, pids, interval=0.05):
        self.pids = tuple(pids)
        self.interval = interval
        self.samples = []
        self.missing = 0
        self.identities = None
        self.task = None

    def sample(self):
        if not self.pids:
            self.missing += 1
            return
        rows = [sample_proc(pid) for pid in self.pids]
        if any(row is None for row in rows):
            self.missing += 1
            return
        identities = tuple(row.start_ticks for row in rows)
        if self.identities is None:
            self.identities = identities
        elif identities != self.identities:
            self.missing += 1
            return
        user = [row.user_seconds for row in rows]
        system = [row.system_seconds for row in rows]
        if any(value is None for value in (*user, *system)):
            self.missing += 1
            return
        self.samples.append(ProcSample(
            max(row.wall for row in rows), sum(row.cpu_seconds for row in rows),
            sum(row.rss_mib for row in rows), 0,
            hwm_mib=sum(row.hwm_mib for row in rows
                        if row.hwm_mib is not None) if all(row.hwm_mib is not None for row in rows) else None,
            user_seconds=sum(user), system_seconds=sum(system)))

    async def _run(self):
        while True:
            await asyncio.sleep(self.interval)
            self.sample()

    async def __aenter__(self):
        self.sample()
        self.task = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *_):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.sample()

    def report(self):
        report = resource_summary(self.samples, self.missing)
        report['scope'] = 'owned_provider_pid_set' if self.pids else 'provider_pid_set_unavailable'
        return report


async def run_owned_with_lifecycle(owner, argv, root, env, *, timeout_seconds=10.0,
                                   kind='load'):
    """Run a CLI through the isolated wait4 worker and retain its ledger."""
    if kind not in ('load', 'cold'):
        raise ValueError('invalid_lifecycle_kind')
    if getattr(owner, 'collect_cli_lifecycle', True) is False:
        return await run_owned(argv, root, env)
    report_attr = 'cli_lifecycle_reports' if kind == 'load' else 'cold_lifecycle_reports'
    usage_attr = 'cli_collector_usages' if kind == 'load' else 'cold_collector_usages'
    error_attr = 'cli_lifecycle_errors' if kind == 'load' else 'cold_lifecycle_errors'
    recorded = False

    def record(report, usage):
        nonlocal recorded
        reports = getattr(owner, report_attr, [])
        usages = getattr(owner, usage_attr, [])
        reports.append(report)
        if usage is not None:
            usages.append(usage)
        setattr(owner, report_attr, reports)
        setattr(owner, usage_attr, usages)
        recorded = True

    try:
        result = await run_owned_tree_async(
            argv, cwd=root, env=env, timeout_seconds=timeout_seconds,
            workers=getattr(owner, 'lifecycle_workers', None), on_cancelled_ledger=record)
    except (Exception, asyncio.CancelledError):
        # Propagate the original deadline even if cleanup recovered the ledger.
        if not recorded:
            setattr(owner, error_attr, getattr(owner, error_attr, 0) + 1)
        raise
    record(result.report, result.collector_usage)
    if result.report.get('workload_successful') is not True:
        raise RuntimeError('child_failed')
    return result.stdout


class ResourceMonitor:
    def __init__(self, pid, interval=0.05):
        self.pid = pid
        self.interval = interval
        self.samples = []
        self.missing = 0
        self.task = None

    def sample(self):
        sample = sample_proc(self.pid)
        if sample is None:
            self.missing += 1
        else:
            self.samples.append(sample)

    async def _run(self):
        while True:
            await asyncio.sleep(self.interval)
            self.sample()

    async def __aenter__(self):
        self.sample()
        self.task = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *_):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.sample()

    def report(self):
        return resource_summary(self.samples, self.missing)
