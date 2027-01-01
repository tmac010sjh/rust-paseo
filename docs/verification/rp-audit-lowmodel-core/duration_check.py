"""Check the real campaign timer with one requested round and a short minimum duration."""
import argparse
import json
from pathlib import Path
import random
import tempfile
import time

from recheck import HERE, harness


class FileRun:
    seed = 17

    def __init__(self, root):
        self.root = root
        self.rng = random.Random(self.seed)

    def run_once(self):
        before = harness.fd_count()
        with (self.root / "sample").open("wb") as out:
            out.write(b"sample")
            assert before is not None and harness.fd_count() == before + 1
        assert harness.fd_count() == before
        return {"scenarios": [{"name": "resource_leak_check", "status": "passed",
                               "harness_fd_delta": 0}]}


def check(root):
    seconds = 0.5
    path = root / "latest.json"
    samples = []

    def save(report):
        harness.write_report(path, report)
        elapsed = time.monotonic() - started
        saved = json.loads(path.read_bytes())
        assert saved["iterations"] == len(saved["reports"]) == len(samples) + 1
        samples.append((elapsed, saved["acceptance_eligible"]))

    run = FileRun(root)
    started = time.monotonic()
    final = harness.run_campaign(run, 1, seconds / 3600, on_iteration=save)
    assert time.monotonic() - started >= seconds
    harness.write_report(path, final)
    saved = json.loads(path.read_bytes())
    assert saved["iterations"] == len(samples) and saved["passed"] and saved["acceptance_eligible"]
    early = [eligible for elapsed, eligible in samples if elapsed < seconds]
    assert early, "host did not persist a checkpoint before the deadline, repeat the observation"
    return dict(minimum_ms=500, requested=1, callbacks=len(samples), before_deadline=len(early),
                eligible_before_deadline=sum(early), final_eligible=saved["acceptance_eligible"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-complete", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires normal Python assertions")
    with tempfile.TemporaryDirectory(dir=HERE, prefix=".duration-") as tmp:
        data = check(Path(tmp))
    print(json.dumps(data, sort_keys=True), flush=True)
    if args.require_complete and data["eligible_before_deadline"]:
        raise SystemExit("time requirement was not met when the checkpoint became eligible")
