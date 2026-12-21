"""Owned process lifecycle and Linux resource sampling. No global process kills."""

import asyncio
from dataclasses import dataclass, replace
import os
from pathlib import Path
import signal
import time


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
                      stderr=asyncio.subprocess.DEVNULL):
    return await asyncio.create_subprocess_exec(
        *argv, cwd=root, env=env, start_new_session=True,
        stdin=stdin, stdout=asyncio.subprocess.PIPE,
        stderr=stderr,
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


def parse_proc(stat, statm, wall, ticks, page_size):
    # comm may contain spaces and parentheses; fields after the final ')' start at 3.
    fields = stat.rsplit(")", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / ticks
    resident = int(statm.split()[1]) * page_size / (1024 * 1024)
    if fields[0] in ("Z", "X", "x") or resident <= 0:
        raise ValueError("process_not_live")
    return ProcSample(wall, cpu, resident, int(fields[19]))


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
    for before, after in zip(samples, samples[1:]):
        if after.start_ticks != before.start_ticks or after.wall <= before.wall:
            missing += 1
            continue
        cpu.append(max(0.0, 100 * (after.cpu_seconds - before.cpu_seconds)
                       / (after.wall - before.wall)))
    rss = [sample.rss_mib for sample in samples]
    return {
        "samples": len(samples), "missing_samples": missing,
        "rss_mean_mib": sum(rss) / len(rss) if rss else None,
        "rss_max_mib": max(rss) if rss else None,
        "vmhwm_mib": max((s.hwm_mib for s in samples if s.hwm_mib is not None), default=None),
        "cpu_mean_pct": (100 * (samples[-1].cpu_seconds - samples[0].cpu_seconds)
                         / (samples[-1].wall - samples[0].wall)
                         if len(samples) > 1 and not missing else None),
        "cpu_peak_pct": max(cpu) if cpu else None,
    }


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
