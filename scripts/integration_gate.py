#!/usr/bin/env python3
"""One-shot integration planning and Cargo gates; never merges or polls."""

import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
INTEGRATOR = "merge-integration-main"
TARGET = Path("/home/ubuntu/ws/project/rust-paseo/target/shared-dev")


class IntegrationError(Exception):
    pass


def indexed(items, label):
    result = {}
    for item in items:
        name = item["id"]
        if name in result:
            raise IntegrationError(f"duplicate {label} id: {name}")
        result[name] = item
    return result


def integration_plan(config, state, resolve, is_ancestor):
    """Use supervisor verification, not an agent's self-reported done flag."""
    projects = indexed(config["subprojects"], "config")
    statuses = indexed(state["subprojects"], "state")
    if statuses.keys() - projects.keys():
        unknown = sorted(statuses.keys() - projects.keys())
        raise IntegrationError(f"state contains projects absent from config: {', '.join(unknown)}")
    non_sources = {name for name, project in projects.items() if project.get("worktree") is False}
    order, visiting, visited = [], set(), set()

    def visit(name):
        if name not in projects:
            raise IntegrationError(f"unknown dependency: {name}")
        if name in visiting:
            raise IntegrationError(f"dependency cycle at {name}")
        if name in visited:
            return
        visiting.add(name)
        dependencies = projects[name].get("depends_on", [])
        status = statuses.get(name, {})
        if "depends_on" in status and status["depends_on"] != dependencies:
            raise IntegrationError(f"state/config dependency mismatch: {name}")
        for dependency in dependencies:
            if name not in non_sources and dependency in non_sources:
                raise IntegrationError(f"code project {name} depends on non-source task: {dependency}")
            visit(dependency)
        visiting.remove(name)
        visited.add(name)
        order.append(name)

    for name in projects:
        visit(name)
    ready, integrated, waiting, accepted = [], [], [], set()
    unverified_in_head = []
    for name in order:
        if name == INTEGRATOR or name in non_sources:
            continue
        status = statuses.get(name, {})
        branch = f"pi-dev/{name}"
        if status.get("branch", branch) != branch:
            raise IntegrationError(f"unexpected source branch for {name}")
        reason = ""
        if status.get("blocked"):
            reason = "supervisor reports blocked"
        elif status.get("status") != "done":
            reason = "not done"
        elif not status.get("last_verify_status", "").startswith("✅ 通过"):
            reason = "independent supervisor verification has not passed"
        sha = resolve(branch)
        if reason:
            waiting.append({"id": name, "reason": reason})
            # An external fast-forward can put an unverified delivery in HEAD.
            # Report that history without accepting it or unlocking dependants.
            if sha is not None and is_ancestor(sha):
                unverified_in_head.append({"id": name, "branch": branch, "sha": sha,
                                           "reason": reason, "status": status.get("status"),
                                           "verification": status.get("last_verify_status")})
            continue
        if sha is None:
            waiting.append({"id": name, "reason": "local branch missing"})
            continue
        # A tip already in HEAD can still depend on a missing or unverified tip.
        unmet = [d for d in projects[name].get("depends_on", []) if d not in accepted]
        if unmet:
            waiting.append({"id": name, "reason": "dependencies not ready", "unmet": unmet})
            continue
        destination = integrated if is_ancestor(sha) else ready
        destination.append({"id": name, "branch": branch, "sha": sha,
                            "verification": status["last_verify_status"]})
        accepted.add(name)
    return {"state_updated_at": state.get("updated_at"), "ready": ready,
            "already_integrated": integrated, "waiting": waiting,
            "unverified_in_head": unverified_in_head, "non_sources": sorted(non_sources)}


def git(*args, check=True):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=check,
                          text=True, capture_output=True)


def resolve(branch):
    result = git("rev-parse", "--verify", "--end-of-options",
                 f"refs/heads/{branch}^{{commit}}", check=False)
    return result.stdout.strip() if result.returncode == 0 else None


def main_tip():
    result = git("rev-parse", "--verify", "--quiet", "refs/remotes/origin/main^{commit}", check=False)
    if result.returncode == 1:
        return None
    result.check_returncode()
    return result.stdout.strip()


def is_ancestor(sha, tip="HEAD"):
    result = git("merge-base", "--is-ancestor", sha, tip, check=False)
    if result.returncode not in (0, 1):
        raise IntegrationError(result.stderr.strip())
    return result.returncode == 0


def check_plan_sources(plan):
    # An integrated prerequisite can advance independently of the ready branch.
    expected = {f"refs/heads/{source['branch']}": source["sha"]
                for group in ("ready", "already_integrated") for source in plan[group]}
    if not expected:
        return
    refs = git("for-each-ref", "--format=%(refname) %(objectname)", *expected)
    current = dict(line.split(" ", 1) for line in refs.stdout.splitlines())
    for ref, sha in expected.items():
        if current.get(ref) != sha:
            raise IntegrationError(f"{ref} changed during planning; rerun the integration plan")


def fingerprint():
    # Includes staged and unstaged tracked content, plus HEAD. Gate evidence must
    # not certify a tree that changed while cargo was compiling it.
    digest = hashlib.sha256()
    for args in [("rev-parse", "HEAD"), ("diff", "--binary", "HEAD", "--"),
                 ("status", "--porcelain=v1", "--untracked-files=all")]:
        digest.update(git(*args).stdout.encode())
    return digest.hexdigest()


def candidate():
    """Pin the staged tree, ordered parents and fetched main for this gate."""
    if git("branch", "--show-current").stdout.strip() != f"pi-dev/{INTEGRATOR}":
        raise IntegrationError("gate requires the isolated pi-dev/merge-integration-main branch")
    head = git("rev-parse", "HEAD").stdout.strip()
    parents = [head]
    # Linked worktrees have separate MERGE_HEAD files. A merge can be quit
    # without changing either the index or the working files.
    path = git("rev-parse", "--path-format=absolute", "--git-path", "MERGE_HEAD").stdout.rstrip("\n")
    try:
        sources = Path(path).read_text(encoding="ascii").splitlines()
    except FileNotFoundError:
        pass
    else:
        if len(sources) != 1:
            raise IntegrationError("MERGE_HEAD must contain exactly one source commit")
        source = sources[0]
        if (len(source) != len(head) or any(c not in "0123456789abcdef" for c in source)
                or source == head or git("cat-file", "-t", source, check=False).stdout.strip() != "commit"):
            raise IntegrationError("MERGE_HEAD must identify a distinct source commit")
        parents.append(source)
    # Remote-tracking refs are shared across worktrees. Another fetch can
    # advance main without changing this worktree's HEAD, index or MERGE_HEAD.
    origin_main = main_tip()
    if origin_main is None:
        raise IntegrationError("cannot resolve origin/main; run git fetch origin main before the gate")
    if origin_main not in parents and not is_ancestor(origin_main, head):
        raise IntegrationError(f"merge origin/main ({origin_main}) into the integration branch first")
    return {"tree": git("write-tree").stdout.strip(), "parents": parents, "origin_main": origin_main}


def run_gate(report_path):
    if git("diff", "--name-only", "--diff-filter=U").stdout.strip():
        raise IntegrationError("resolve all merge conflicts before running the gate")
    if git("ls-files", "--others", "--exclude-standard").stdout.strip():
        raise IntegrationError("stage new files before running the gate so their contents are certified")
    if git("diff", "--name-only").stdout.strip():
        raise IntegrationError("stage tracked changes before running the gate so the index matches the tested tree")
    report_path = report_path.resolve()
    if not report_path.is_relative_to(ROOT / "target" / "integration"):
        raise IntegrationError("reports must stay inside this worktree's target/integration/")
    workspace = ["--locked", "--workspace", "--config", "scripts/integration-cargo.toml"]
    tests = ["cargo", "test", *workspace]
    build = [*tests, "--no-run"]
    commands = [
        ["cargo", "fmt", "--all", "--", "--check"],
        build,
        [sys.executable, "-B", "-m", "unittest", "discover", "-s", "scripts/tests", "-v"],
        tests,
        ["cargo", "clippy", *workspace, "--all-targets", "--", "-D", "warnings"],
        ["git", "diff", "--check", "HEAD"],
    ]
    evidence = ROOT / "target/integration"
    evidence.mkdir(parents=True, exist_ok=True)
    with (evidence / "integration-gate.lock").open("w") as lock, \
            tempfile.TemporaryDirectory(prefix="paseo-gate-") as home:
        binary = Path(home) / "rust-paseo"
        # Keep this worktree's checks on the local queue. The host shim can
        # offload Clippy or inject sccache before it reaches that queue.
        env = dict(os.environ, CARGO_INCREMENTAL="1", CARGO_TARGET_DIR=str(TARGET),
                   RUST_PASEO_OFFLOAD="0", RUST_PASEO_DISABLE_SCCACHE="1",
                   RUST_PASEO_ISOLATE_HEAVY_WORKTREES="0", RUST_TEST_THREADS="1",
                   HOME=home, PASEO_HOME=f"{home}/.paseo", PASEO_TEST_BINARY=str(binary))
        env.setdefault("CARGO_HOME", str(Path.home() / ".cargo"))
        env.setdefault("RUSTUP_HOME", str(Path.home() / ".rustup"))
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise IntegrationError("another integration gate is running") from error
        staged = candidate()
        before = fingerprint()
        report = {"started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                  "head": staged["parents"][0], "candidate": staged, "target_dir": str(TARGET),
                  "incremental": env["CARGO_INCREMENTAL"], "before_fingerprint": before,
                  "checks": [], "passed": False}
        report_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            for command in commands:
                print("+ " + " ".join(command), flush=True)
                started = time.monotonic()
                # CARGO_BIN_EXE_* points at unhashed shared-dev/debug binaries.
                # Keep the queue's target slot until Cargo has run the last test.
                phase_env = dict(env, RUST_PASEO_SPLIT_TEST="0") if command == tests else env
                result = subprocess.run(command, cwd=ROOT, env=phase_env, check=False)
                report["checks"].append({"command": command, "returncode": result.returncode,
                                         "duration_sec": round(time.monotonic() - started, 3)})
                if result.returncode:
                    return result.returncode
                if command == build:
                    # Integration tests build CARGO_BIN_EXE_rust-paseo. Pin it now:
                    # another queued worktree can replace debug/ during discovery.
                    shutil.copy2(TARGET / "debug/rust-paseo", binary)
                    if not os.access(binary, os.X_OK):
                        raise IntegrationError("prebuilt rust-paseo is not executable")
                    with binary.open("rb") as executable:
                        report["cli_sha256"] = hashlib.file_digest(executable, "sha256").hexdigest()
            report["after_fingerprint"] = fingerprint()
            report["after_candidate"] = candidate()
            if report["after_fingerprint"] != before or report["after_candidate"] != staged:
                raise IntegrationError("worktree or commit candidate changed during gate; rerun against the final tree")
            report["passed"] = True
            return 0
        except Exception as error:
            report["error"] = str(error)
            raise
        finally:
            report["finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
            print(f"Gate report: {report_path}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="print one read-only supervisor state snapshot")
    plan.add_argument("--state", type=Path, required=True)
    plan.add_argument("--config", type=Path, default=ROOT / "scripts/pi_parallel_rust_paseo.json",
                      help="explicit reviewed supervisor config snapshot (default: versioned config)")
    gate = commands.add_parser("gate", help="run workspace gates; leave commits to the integrator")
    gate.add_argument("--report", type=Path, default=ROOT / "target/integration/gate.json")
    args = parser.parse_args()
    try:
        if args.command == "gate":
            return run_gate(args.report)
        config_bytes = args.config.read_bytes()
        state_bytes = args.state.read_bytes()
        # A long scan must classify every source against the same integration commit.
        head = git("rev-parse", "--verify", "HEAD").stdout.strip()
        origin_main = main_tip()
        result = integration_plan(json.loads(config_bytes), json.loads(state_bytes), resolve,
                                  lambda sha: is_ancestor(sha, head))
        result["head"] = head
        result["origin_main"] = origin_main
        result["config_sha256"] = hashlib.sha256(config_bytes).hexdigest()
        result["state_sha256"] = hashlib.sha256(state_bytes).hexdigest()
        check_plan_sources(result)
        if main_tip() != origin_main:
            raise IntegrationError("origin/main changed during planning; rerun the integration plan")
        if git("rev-parse", "--verify", "HEAD").stdout.strip() != head:
            raise IntegrationError("HEAD changed during planning; rerun the integration plan")
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (IntegrationError, OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"Integration gate: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
