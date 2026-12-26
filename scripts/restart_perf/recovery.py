"""Untimed probe for a recovery deferred until the first client request."""
import json
from pathlib import Path
import tempfile

from audit import HASHES
from fixture import agent, check, listing, message, seed, tail, verify_disk
from measure import LOGS, LS, Trial


def record_path(home):
    # Storage can move the original flat fixture into a project subdirectory.
    paths = list((home / "agents").rglob(agent(0) + ".json"))
    check(len(paths) == 1, "missing or duplicate recovery record")
    return paths[0]


def execution(home, child):
    owner = json.loads((home / "daemon-execution.json").read_bytes())
    published = json.loads((home / "paseo.pid").read_bytes())
    server = (home / "server-id").read_text().strip()
    check(server and server == published["serverId"] == owner["serverId"]
          and owner["process"]["pid"] == child.pid and owner["executionId"], "wrong execution at ready")
    return owner


def check_recovered(record, owner, previous):
    check(record["id"] == agent(0) and record["lastStatus"] == "error"
          and record.get("lastError") == "Daemon interrupted before the session completed",
          "interruption not persisted at ready")
    check(record.get("ownerExecutionId") == owner["executionId"]
          and record.get("ownerServerId") == owner["serverId"], "changed recovery owner")
    check(previous is None or record == previous, "recovery not idempotent")


def recovery_probe(binary, directory):
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        trial = Trial(binary, Path(tmp))
        home = trial.home
        seed(home, trial.work, 1, 1000, False)
        with trial.daemon() as (child, _, _):
            owner = execution(home, child)
            listing(trial.cli(LS), 1)
            suffix = tail(trial.cli(LOGS), 0, 1000)

        # Prepare an interrupted on-disk state only after the old process exits.
        path = record_path(home)
        pending = json.loads(path.read_bytes())
        pending.update(lastStatus="running", ownerExecutionId=owner["executionId"], ownerServerId=owner["serverId"])
        path.write_text(json.dumps(pending))

        seen = {owner["executionId"]}
        previous = None
        statuses = []
        for _ in range(2):
            with trial.daemon() as (child, _, _):
                # No RPC, polling or grace period between ready and this read.
                record = json.loads(record_path(home).read_bytes())
                check_recovered(record, owner, previous)
                previous = record
                statuses.append(record["lastStatus"])
                current = execution(home, child)
                check(current["serverId"] == owner["serverId"] and current["executionId"] not in seen,
                      "execution did not rotate on restart")
                seen.add(current["executionId"])
                listing(trial.cli(LS), 1, status="error")
                check(tail(trial.cli(LOGS), 0, 1000) == suffix, "recovery changed tail")
            digest = verify_disk(home, 1, 1000, False)
        return dict(ready_status=statuses, last_id=suffix[-1], history_sha256=digest)


def audit_recovery(results):
    expected = dict(ready_status=["error", "error"], last_id=message(0, 1000)["messageId"],
                    history_sha256=HASHES["1k"])
    check(results == {"A": expected, "B": expected}, "invalid recovery probe evidence")
