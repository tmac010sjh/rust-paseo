"""Replay the audit probes against a reviewed Git revision without checking it out."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
FIX = "74550811b51ae252f20759bd48806eb68a8de0dc"
DAEMON = ROOT.parents[4] / "shared-dev/debug/paseo-daemon"
SOURCES = (
    "chaos/harness.py", "soak_audit/audit.py", "soak_audit/trends.py", "soak_audit/verify.py",
    "benchlib/__init__.py", "benchlib/cpu_lifecycle.py", "benchlib/process.py",
    "benchlib/integrity.py", "benchlib/model.py",
    "benchlib/rss.py", "benchlib/rss_live.py", "benchlib/websocket.py",
    "bench_daemon_rss.py", "bench_daemon_rss_oracle.py", "rss_evidence/series.py",
    "fixtures/daemon_rss_series.json", "tests/test_bench_daemon_rss.py", "tests/test_chaos_harness.py",
)
PROBES = (
    (("recheck.py", "child", "--require-worker-count"), "worker child was not counted"),
    (("rss_contract.py", "--require-compatible"), "RSS writer and reader disagree"),
    (("recheck.py", "checkpoint", "--require-complete"),
     "incomplete campaign was not distinguished from completed work"),
    (("duration_check.py", "--require-complete"),
     "time requirement was not met when the checkpoint became eligible"),
)


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def extract_sources(repo, commit):
    for name in SOURCES:
        target = repo / "scripts" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(git("show", f"{commit}:scripts/{name}"))


def legacy_file(repo, env):
    # Let the revision's own fixture builder and writer produce the bytes.
    source = """from pathlib import Path
from soak_audit import verify
verify.Files(Path.cwd()).write(verify.report([verify.row()]), Path("legacy.json"))
"""
    scripts = repo / "scripts"
    subprocess.run([sys.executable, "-B", "-c", source], cwd=scripts, env=env,
                   check=True, timeout=15)
    return (scripts / "legacy.json").read_bytes()


def verify_legacy(repo, env, original):
    path = repo / "parent.json"
    path.write_bytes(original)
    if json.loads(legacy_file(repo, env)) != json.loads(original):
        raise SystemExit("legacy fixture has changed")
    for args, expected in (([], 0), (["--expect-rounds", "2"], 1)):
        proc = subprocess.run([sys.executable, "-B", "scripts/soak_audit/audit.py", *args, path],
                              cwd=repo, env=env, capture_output=True, timeout=15)
        result = json.loads(proc.stdout)
        run, = result["runs"]
        if (proc.returncode != expected or proc.stderr or result["ok"] is not (expected == 0)
                or run["campaign_complete"] is not None or run["rounds"] != 1
                or run["missing_rounds"] != expected):
            raise SystemExit("legacy checkpoint compatibility failed")
        print("legacy v1", *args, "exit", proc.returncode, "missing_rounds", run["missing_rounds"],
              "campaign_complete", run["campaign_complete"], flush=True)


def replay(ref, *, before=False, legacy=None):
    commit = git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}").decode().strip()
    print("control" if before else "candidate", commit, flush=True)
    with tempfile.TemporaryDirectory(dir=HERE, prefix=".patrol-") as folder:
        private = Path(folder)
        # Match the relative layout used by local_daemon.py without copying the binary.
        repo = private / "experiments/pi-parallel-dev/live/worktrees/snapshot"
        binary = private / "shared-dev/debug/paseo-daemon"
        binary.parent.mkdir(parents=True)
        binary.symlink_to(DAEMON.resolve(strict=True))
        extract_sources(repo, commit)
        probes = repo / HERE.relative_to(ROOT)
        probes.mkdir(parents=True)
        for name in {probe[0] for probe, _ in PROBES} | {"local_daemon.py"}:
            shutil.copyfile(HERE / name, probes / name)
        env = dict(PATH=os.defpath, LC_ALL="C.UTF-8", HOME=folder, TMPDIR=folder,
                   PASEO_HOME=str(private / "paseo"), PYTHONDONTWRITEBYTECODE="1")
        for args, reason in PROBES:
            proc = subprocess.run([sys.executable, "-B", probes / args[0], *args[1:]],
                                  cwd=repo, env=env, capture_output=True, text=True, timeout=65)
            if proc.returncode != int(before) or proc.stderr.strip() != (reason if before else ""):
                raise SystemExit(f"{' '.join(args)} unexpected result (exit {proc.returncode})")
            data = json.loads(proc.stdout[proc.stdout.index("{"):])
            print(*args[:2], "exit", proc.returncode, json.dumps(data, sort_keys=True), flush=True)
        if before:
            return legacy_file(repo, env)
        if legacy is not None:
            verify_legacy(repo, env, legacy)
        for test in ("test_chaos_harness.py", "test_bench_daemon_rss.py"):
            subprocess.run([sys.executable, "-B", "scripts/tests/" + test], cwd=repo,
                           env=env, check=True, timeout=120)
        subprocess.run([sys.executable, "-B", "scripts/soak_audit/verify.py"],
                       cwd=repo, env=env, check=True, timeout=120)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", default=FIX, help="reviewed candidate ref (default: patrol 1298)")
    parser.add_argument("--compare", action="store_true", help="first reproduce all four failures on the original parent")
    args = parser.parse_args()
    parent_file = replay(FIX + "^", before=True) if args.compare else None
    replay(args.ref, legacy=parent_file)
