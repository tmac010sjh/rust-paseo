"""One isolated seed → real daemon → restart → cold/hot CLI trial (Linux)."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
from time import monotonic, monotonic_ns

from fixture import CASES, STAMP, WIDTH, agent, check, listing, message, page, pages, seed, tail, verify_disk

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from benchlib.process import isolated_env
from benchlib.real import PaseoSession
from benchlib.websocket import local_endpoint

START = ["daemon", "start", "--foreground", "--listen", "127.0.0.1:0"]
LS = ["ls", "-g"]
LOGS = ["logs", agent(0), "--tail", str(WIDTH)]
STAGES = ("ready", "list", "tail", "hot_list", "hot_tail")
IO = ("rchar", "syscr", "read_bytes")


def snapshot(pid):
    proc = Path("/proc") / str(pid)
    status = {line.split(":")[0]: int(line.split()[1]) for line in (proc / "status").read_text().splitlines()
              if line.startswith(("VmHWM:", "VmRSS:"))}
    io = {key: int(number) for key, number in (line.split(":") for line in (proc / "io").read_text().splitlines())}
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    return {"hwm_kib": status["VmHWM"], "rss_kib": status["VmRSS"],
            "cpu_ticks": int(stat[11]) + int(stat[12]), **{key: io[key] for key in IO}}


def ready(child, home):
    # --json is pretty-printed; wait for the complete object, not the first line.
    deadline = monotonic() + 10
    data = bytearray()
    while not data.endswith(b"}\n"):
        left = deadline - monotonic()
        check(left > 0 and select.select([child.stdout], [], [], left)[0], "ready timeout")
        data_part = os.read(child.stdout.fileno(), 4096)
        check(data_part and len(data) < 16384, "truncated or oversized ready")
        data.extend(data_part)
    record = json.loads(data)
    check(record["action"] == "started" and record["pid"] == child.pid and record["home"] == str(home),
          "wrong ready identity")
    endpoint = f"ws://{record['listen']}/ws"
    local_endpoint(endpoint)
    published = json.loads((home / "paseo.pid").read_bytes())
    check(published["pid"] == child.pid and published["listen"] == record["listen"]
          and child.poll() is None, "ready before PID publication")
    return endpoint


@asynccontextmanager
async def connection(endpoint, home):
    async with asyncio.timeout(30):
        session = await PaseoSession.connect(endpoint, (home / "local-credential").read_text().strip())
        try:
            yield session
        finally:
            await session.close()


async def cursor_reads(endpoint, home, count, rows, old, projection):
    async with connection(endpoint, home) as session:
        return await pages(session, count, rows, old, projection)


async def raw_tail(endpoint, home, rows):
    async with connection(endpoint, home) as session:
        (start, _), items = await page(session, 0, rows, "canonical")
        return [item["messageId"] for item in items], start


def canonical_epoch(epochs, start, *, restarted):
    # page() checks both sequence numbers and their shared epoch on each read.
    # Number epochs by first sight, keeping their actual values out of the report.
    number = epochs.setdefault(start["epoch"], len(epochs))
    check(number == int(restarted), "canonical epoch must change only on restart")
    return number


class Trial:
    def __init__(self, binary, root):
        env = isolated_env(root)
        # No inherited config, provider programs, proxies, tokens or Git repository.
        commands = root / "bin"
        commands.mkdir()
        (commands / "git").symlink_to("/usr/bin/git")
        env.update(PATH=str(commands), LANG="C.UTF-8", GIT_CEILING_DIRECTORIES=env["HOME"])
        self.home = Path(env["PASEO_HOME"])
        self.work = Path(env["HOME"]) / "work"
        self.work.mkdir()
        self.argv = [binary, "--home", self.home, "--json"]
        self.options = dict(env=env, cwd=self.work, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

    @contextmanager
    def daemon(self):
        argv = self.argv + START
        start = monotonic_ns()
        child = subprocess.Popen(argv, **self.options)
        try:
            endpoint = ready(child, self.home)
            check(os.path.samefile(f"/proc/{child.pid}/exe", self.argv[0]), "different daemon executable")
            yield child, start, endpoint
            check(child.poll() is None, "unexpected daemon exit")
        finally:
            try:
                if child.poll() is None:
                    child.terminate()
                check(child.wait(timeout=10) == 0, "daemon shutdown failed")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
                child.stdout.close()

    def cli(self, args):
        result = subprocess.run(self.argv + args, timeout=10, **self.options)
        check(result.returncode == 0, f"{args[0]} exit {result.returncode}")
        return json.loads(result.stdout)

    def projection_rejection(self):
        # Record only the verified diagnostic, never raw stderr from a peer.
        result = subprocess.run(self.argv + LOGS, timeout=10, **dict(self.options, stderr=subprocess.PIPE))
        check(result.returncode == 1 and not result.stdout and json.loads(result.stderr)["error"] == {
            "code": "INTERNAL_ERROR", "message": "Timeline projection exceeds working-set budget"
        }, "unexpected over-budget CLI result")
        return "INTERNAL_ERROR: projection budget"

    def measure(self, count, rows, sample, *, read_counters=snapshot):
        split = sample["case"] == "10k_cli"
        raw = sample["case"] == "10k"
        projection = "canonical" if raw else "projected"
        sample["reader"] = "ws_canonical" if raw else "cli_logs"
        seed(self.home, self.work, count, rows, split)

        epochs = {}

        def record_cursor(start, *, restarted):
            number = canonical_epoch(epochs, start, restarted=restarted)
            sample.setdefault("canonical_epochs", []).append(number)

        def read_tail(*, restarted):
            if raw:
                items, start_cursor = asyncio.run(raw_tail(endpoint, self.home, rows))
                record_cursor(start_cursor, restarted=restarted)
                return items
            return tail(self.cli(LOGS), 0, rows)

        sample["phase"] = "seed"
        with self.daemon() as (_, _, endpoint):
            ids = listing(self.cli(LS), count)
            suffix = read_tail(restarted=False)
            if raw:
                projected = tail(self.cli(LOGS), 0, rows)
                check(projected == suffix, "projected tail differs from canonical")
                sample["projected_tail_items"] = [len(projected)]
            old, anchors, seed_split = asyncio.run(cursor_reads(endpoint, self.home, count, rows, None, projection))
            if raw:
                record_cursor(old[0], restarted=False)
        digest = verify_disk(self.home, count, rows, split)
        sample["phase"] = "restart"
        points = sample["points"] = {}
        with self.daemon() as (child, start, endpoint):
            def mark(name):
                points[name] = dict(ns=monotonic_ns() - start, **read_counters(child.pid))

            mark("ready")
            for prefix in ("", "hot_"):
                sample["phase"] = prefix + "list"
                check(listing(self.cli(LS), count) == ids, "list changed")
                mark(prefix + "list")
                sample["phase"] = prefix + "tail"
                check(read_tail(restarted=True) == suffix, "tail changed")
                mark(prefix + "tail")
            sample["phase"] = "followup"
            fresh, after, restart_split = asyncio.run(cursor_reads(endpoint, self.home, count, rows, old, projection))
            check(anchors == after and seed_split == restart_split, "anchor mismatch on restart")
            if raw:
                record_cursor(fresh[0], restarted=True)
            mark("followup")
            if raw:
                # Verify CLI projection and the following canonical read outside the timed window.
                sample["phase"] = "restart_projection"
                projected = tail(self.cli(LOGS), 0, rows)
                check(projected == suffix, "restarted projection differs from canonical")
                sample["projected_tail_items"].append(len(projected))
                sample["phase"] = "restart_canonical"
                check(read_tail(restarted=True) == suffix, "canonical tail changed after projected read")
        check(verify_disk(self.home, count, rows, split) == digest, "disk mismatch")
        if raw:
            sample["phase"] = "projection_budget"
            with tempfile.TemporaryDirectory(dir=self.home.parent) as tmp:
                sample["budget_probe"] = projection_budget_probe(self.argv[0], Path(tmp))
        if split:
            sample["split_anchors"] = [seed_split, restart_split]
        sample.update(phase="complete", history_sha256=digest, ids=ids, anchors=after,
                      last_id=suffix[-1] if suffix else None, tail_items=len(suffix),
                      stale_resets=sum(cursor is not None for cursor in old))


def projection_budget_probe(binary, directory):
    # Row count alone no longer exhausts the projection cache. Keep each
    # row below the response ceiling, but exceed 4 MiB of resident turn IDs
    # even after the small leading row folds. Leave a readable raw suffix.
    trial = Trial(binary, directory)
    seed(trial.home, trial.work, 1, 1, False)
    path = trial.home / "timelines" / f"{agent(0)}.jsonl"
    rows = 4 + WIDTH
    with path.open("a") as out:
        for seq in range(2, rows + 1):
            row = dict(seq=seq, provider="pi", timestamp=STAMP, item=message(0, seq))
            if seq <= 4:
                row["turnId"] = str(seq) * 1_500_000
            out.write(json.dumps(row, separators=(",", ":")) + "\n")
    original = path.read_bytes()
    evidence = []
    for _ in range(2):
        with trial.daemon() as (_, _, endpoint):
            listing(trial.cli(LS), 1)
            refusal = trial.projection_rejection()
            ids, _ = asyncio.run(raw_tail(endpoint, trial.home, rows))
            evidence.append(dict(rejection=refusal, recovered=len(ids)))
        check(path.read_bytes() == original, "budget probe history changed")
    return evidence


def empty_probe(binary, directory):
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        trial = Trial(binary, Path(tmp))
        for _ in range(2):
            with trial.daemon():
                listing(trial.cli(LS), 0)


def run(binary, directory, sample):
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        Trial(binary, Path(tmp)).measure(*CASES[sample["case"]], sample)


if __name__ == "__main__":
    import argparse
    import hashlib

    parser = argparse.ArgumentParser(description="Diagnostic only, not a performance verdict")
    parser.add_argument("binary", type=Path, help="fixed local rust-paseo executable copy")
    parser.add_argument("cases", nargs="*", help="empty 1k 10k 10k_cli multi (default: all)")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    (HERE / ".local").mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as directory:
        empty_probe(binary, directory)
        for case in args.cases or CASES:
            check(case in CASES, "unknown case")
            sample = {"case": case, "diagnostic_sha256": digest}
            try:
                run(binary, directory, sample)
            finally:
                print(json.dumps(sample), flush=True)
