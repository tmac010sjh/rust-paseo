#!/usr/bin/env python3
"""No replay/smoke success path: always build, run and audit the frozen matrix."""
import fcntl
import json
import os
import platform
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from audit import PAIRS, TIMES, TOTALS, analyze, samples_sha256, schedule, validate
from build import BASE, BUILD, digest, pin_metadata, products, revision, source
from fixture import CASES, WIDTH, Failure, check
from measure import HERE, LOGS, LS, START, empty_probe, run
from recovery import audit_recovery, recovery_probe

LOCAL = HERE / ".local"
HEAVY_JOBS = ("mixed_soak", "release_load")
HEAVY_PATTERN = (r"^([^ ]*/)?python[0-9.]* +(-[^ ]+ +)*([^ ]*/)?scripts/"
                 r"({})/verify[.]py( |$)")
HEAVY_JOB = HEAVY_PATTERN.format("|".join(HEAVY_JOBS))


def process_count(match, pattern):
    # Only counts leave pgrep, including when matching a script's full path.
    result = subprocess.run(["pgrep", "-c", match, "-u", str(os.getuid()), pattern],
                            capture_output=True, text=True, timeout=5)
    check(result.stdout.strip().isdigit(), "process count failed")
    total = int(result.stdout)
    check(result.returncode == (0 if total else 1), "process count failed")
    return total


def check_heavy_count(total):
    check(total == 0, "mixed soak or release load scheduled; use a separate measurement window")


def require_window():
    # Keep a single combined check at each formal boundary.
    check_heavy_count(process_count("-f", HEAVY_JOB))


def cpu_ticks():
    with Path("/proc/stat").open() as stream:
        fields = stream.readline().split()
    check(len(fields) >= 9 and fields[0] == "cpu", "missing aggregate CPU counters")
    # Guest times are already counted in user/nice. Only plain idle is spare capacity.
    return tuple(map(int, fields[1:9]))


def idle_fraction(before, after):
    delta = [end - start for start, end in zip(before, after, strict=True)]
    check(len(delta) == 8 and min(delta) >= 0 and sum(delta) > 0, "invalid CPU interval")
    return delta[3] / sum(delta)


def quiet_window(history):
    return (2 <= len(history) <= 36 and all(type(v) is float and 0 <= v <= 1 for v in history)
            and min(history[-2:]) >= .75)


def compiler_count(name):
    return process_count("-x", name)


def compiler_total():
    return compiler_count("cargo") + compiler_count("rustc")


def eligible(idle, builds):
    # Two adjacent intervals have three boundaries. Do not bridge a busy one.
    return (quiet_window(idle) and isinstance(builds, list) and len(builds) == len(idle) + 1
            and all(type(n) is int and n >= 0 for n in builds) and not any(builds[-3:]))


def sampling_boundary(report):
    require_window()
    total = compiler_total()
    report["sampling_compilers"].append(total)
    check(total == 0, "compiler active during sampling")


def audit_window(report):
    check(eligible(report["preflight_idle_5s"], report.get("preflight_compilers")), "missing quiet window")
    counts = report.get("sampling_compilers")
    check(isinstance(counts, list) and len(counts) == PAIRS + 1
          and all(type(n) is int and n == 0 for n in counts), "invalid sampling window")


def wait_before_sampling(report):
    history = report["preflight_idle_5s"] = []
    builds = report["preflight_compilers"] = [compiler_total()]
    before = cpu_ticks()
    for _ in range(36):
        time.sleep(5)
        after = cpu_ticks()
        history.append(idle_fraction(before, after))
        require_window()
        builds.append(compiler_total())
        if eligible(history, builds):
            print(f"quiet window after {len(history) * 5}s", flush=True)
            return
        before = after
    raise Failure("busy host; no quiet window before sampling")


def save(path, data):
    stage = path.with_suffix(".part")
    stage.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n")
    stage.replace(path)


def audit(report, binaries):
    info = report["products"]
    check(info["base"] == BASE and info["head"] == revision() and info["build"] == BUILD, "wrong revision")
    check(report["planned"] == {key: info[key] for key in ("base", "head", "build")}, "build plan changed")
    check(info["inputs"] == {"A": source(BASE), "B": source(info["head"])}, "wrong input hashes")
    check(info["binary"] == {arm: digest(path) for arm, path in binaries.items()}, "executable changed")
    same_input = info["inputs"]["A"] == info["inputs"]["B"]
    check(info["comparison"] == ("A/A" if same_input else "A/B"), "wrong comparison label")
    check(not same_input or info["binary"]["A"] == info["binary"]["B"], "invalid noise control")
    if "pinned_release" in info:
        pin = pin_metadata(info["inputs"]["B"])
        check(same_input and info["pinned_release"] == pin and info["binary"]["B"] == pin["sha256"],
              "wrong pinned release")
    audit_window(report)
    audit_recovery(report.get("recovery"))
    check(report["empty_directory"] == ["A", "B"] and report["pairs"] == PAIRS, "probe coverage")
    check(report["schema"] == "rp-12e/v1.1" and report["width"] == WIDTH == 50
          and report["workloads"] == {k: list(v) for k, v in CASES.items()}, "workload drift")
    return analyze(report["samples"])


def run_probes(report, paths, directory):
    report["recovery"] = {}
    for arm in "AB":
        report["phase"] = "recovery_" + arm
        report["recovery"][arm] = recovery_probe(paths[arm], directory)
    audit_recovery(report["recovery"])
    for arm in "AB":
        report["phase"] = "empty_directory_" + arm
        empty_probe(paths[arm], directory)
        report["empty_directory"].append(arm)


def collect(report, directory, out):
    info, paths = products(directory)
    report["products"] = info
    print(info["comparison"], info["binary"], flush=True)
    report["phase"] = "window"
    require_window()
    wait_before_sampling(report)
    run_probes(report, paths, directory)
    report["phase"] = "sampling"
    report["sampling_compilers"] = []
    sampling_boundary(report)
    # Checkpoint the unsummarized, ordered samples separately from the verdict.
    for pair, case, arm in schedule():
        sample = {"pair": pair, "arm": arm, "case": case}
        report["samples"].append(sample)
        run(paths[arm], directory, sample)
        validate(sample)
        if len(report["samples"]) % (len(CASES) * 2) == 0:
            report["load1"].append(os.getloadavg()[0])
            sampling_boundary(report)
            save(out, report)
            print(f"pairs {pair + 1}/{PAIRS}", flush=True)
    report["phase"] = "auditing"
    save(out, report)
    encoded = out.read_bytes()
    check(encoded == (json.dumps(report, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode(),
          "checkpoint changed")
    raw = json.loads(encoded)
    summary, violations = audit(raw, paths)
    report.update(phase="complete", summary=summary, violations=violations,
                  samples_sha256=samples_sha256(raw["samples"]))
    for case, stats in summary.items():
        for name in [*TIMES, *TOTALS]:
            row = stats[name]
            fields = ["median", "p95", "iqr", "mad"]
            arms = ["/".join(f"{row[arm][field]:.3f}" for field in fields) for arm in "AB"]
            print(case, name, f"n={PAIRS} median/p95/IQR/MAD", "A", arms[0], "B", arms[1])
    for violation in violations:
        print(violation, file=sys.stderr)
    return not violations


def main():
    if len(sys.argv) != 1:
        sys.exit("usage: python3 -B scripts/restart_perf/verify.py")
    os.umask(0o077)
    LOCAL.mkdir(mode=0o700, exist_ok=True)
    out = LOCAL / f"report-{time.time_ns()}.json"
    print("Evidence:", out.relative_to(HERE.parent.parent), flush=True)
    report = dict(schema="rp-12e/v1.1", started=time.time(), machine=platform.machine(),
                  kernel=platform.release(), cpu_count=os.cpu_count(), hz=os.sysconf("SC_CLK_TCK"),
                  load1=[os.getloadavg()[0]], workloads=CASES, pairs=PAIRS, width=WIDTH,
                  commands={"prefix": ["rust-paseo", "--home", "<temporary>", "--json"],
                            "foreground": START, "list": LS, "logs": LOGS,
                            "ws": "fetch_agent_timeline_request"}, phase="window", samples=[],
                  empty_directory=[], passed=False)
    try:
        with (LOCAL / "sampling.lock").open("a") as lock, tempfile.TemporaryDirectory(dir=LOCAL) as tmp:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            report["planned"] = dict(base=BASE, head=revision(), build=BUILD)
            require_window()
            report["phase"] = "build"
            report["passed"] = collect(report, Path(tmp), out)
    except (Exception, KeyboardInterrupt) as error:
        # Never serialize endpoint data, exception arguments from peers, stdout or a subprocess environment.
        report["passed"] = False
        report["error"] = str(error) if isinstance(error, Failure) else type(error).__name__
        print(report["phase"], report["error"], file=sys.stderr)
    finally:
        report["finished"] = time.time()
        save(out, report)
    print("PASS" if report["passed"] else "FAIL", "(budget only, no speedup inferred)")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    sys.exit(main())
