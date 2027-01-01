"""Exercise one local RSS sample through the actual writer, reader and analysis CLI."""
import argparse
import asyncio
import json
from pathlib import Path
import sys
import tempfile

from local_daemon import HERE, SCRIPTS, foreground, private_env

from bench_daemon_rss import read_jsonl
from benchlib.rss import analyze_series
from benchlib.rss_live import RssSeriesWriter
from rss_evidence.series import read_phases

COUNTERS = tuple("timeline_durable_append_" + suffix for suffix in (
    "inflight", "committed", "failures", "wait_ms_total", "wait_ms_max"
))


async def collect(root, env, path):
    async with foreground(root, env) as (child, endpoint, credential):
        writer = RssSeriesWriter(child.pid, path, endpoint=endpoint, credential=credential)
        # One sample through the same worker as _run(), with no timer.
        with path.open("x", encoding="utf-8") as writer.file:
            row = await writer._sample()
        assert child.returncode is None and writer.health_samples == 1 and writer.missing == 0
        assert writer.rows == 1 and row["pid"] == child.pid and row["rss_mib"] > 0
        assert all(type(row[k]) is int and row[k] >= 0 for k in COUNTERS)
    assert read_jsonl(path) == [row]
    assert len(read_phases(path, (row["pid"], row["start_ticks"]))["idle"]) == 1
    return row


def verdict(row):
    try:
        report = analyze_series([row])
    except ValueError as error:
        if str(error) != "invalid_rss_sample":
            raise
        return "invalid_rss_sample"
    assert report["samples"] == 1 and report["assessment"]["complete"] is False
    assert report["acceptance"]["eligible"] is False
    for key in set(row).intersection(COUNTERS):
        observation = report["observations"]["idle"][key]
        assert observation["first"] == observation["last"] == row[key]
    return "readable"


async def cli(root, env, path):
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-B", SCRIPTS / "bench_daemon_rss.py", "analyze", "--input", path,
        cwd=root, env=env, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE)
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=10)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert not err
    result = json.loads(out)
    if proc.returncode == 0:
        assert result["samples"] == 1 and result["assessment"]["complete"] is False
        assert result["acceptance"]["eligible"] is False
    else:
        assert proc.returncode == 1 and result.get("error") == "rss_analysis_failed"
    return proc.returncode


async def observe(root):
    env = private_env(root)
    path = root / "actual.jsonl"
    row = await collect(root, env, path)
    control = {k: v for k, v in row.items() if k not in COUNTERS}
    reduced = root / "control.jsonl"
    reduced.write_text(json.dumps(control) + "\n")
    assert verdict(control) == "readable" and await cli(root, env, reduced) == 0
    assert verdict({**control, "unknown_counter": 0}) == "invalid_rss_sample"
    rejected = [k for k in COUNTERS if verdict({**control, k: row[k]}) != "readable"]
    code = await cli(root, env, path)
    full = verdict(row)
    assert (full == "readable") == (code == 0)
    return dict(samples=1, reaped=True, independent_reader=True, actual=full, cli_exit=code,
                control_exit=0, unknown_rejected=True, rejected_individually=rejected)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-compatible", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires normal Python assertions")
    with tempfile.TemporaryDirectory(dir=HERE, prefix=".rss-") as folder:
        data = asyncio.run(observe(Path(folder)))
    print(json.dumps(data, sort_keys=True), flush=True)
    if args.require_compatible and (data["cli_exit"] or data["rejected_individually"]):
        raise SystemExit("RSS writer and reader disagree")
