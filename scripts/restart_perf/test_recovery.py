"""Run with the fixed local release and a fresh temporary home per test."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from build import BASE, PIN, copy_pin, pin_metadata, source
from fixture import Failure, seed
from measure import HERE, Trial
from recovery import audit_recovery, check_recovered, execution, record_path
from verify import run_probes


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=HERE)
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.binary = self.root / "candidate"
        copy_pin(PIN, self.binary, pin_metadata(source(BASE)))

    def test_both_arms_must_show_two_recovered_reads(self):
        report = {"empty_directory": []}
        run_probes(report, dict.fromkeys("AB", self.binary), self.root)
        self.assertEqual(report["empty_directory"], ["A", "B"])
        results = report["recovery"]
        audit_recovery(json.loads(json.dumps(results)))
        for arm in "AB":
            with self.subTest(missing=arm), self.assertRaisesRegex(Failure, "probe evidence"):
                audit_recovery({arm: results[arm]})
            for field, value in (("ready_status", ["error"]), ("ready_status", ["running", "error"]),
                                 ("last_id", ""), ("history_sha256", "")):
                changed = deepcopy(results)
                changed[arm][field] = value
                with self.subTest(arm=arm, field=field), self.assertRaisesRegex(Failure, "probe evidence"):
                    audit_recovery(changed)

    def test_pending_wrong_owner_and_repeat_recovery_are_rejected(self):
        trial = Trial(self.binary, self.root)
        home = trial.home
        seed(home, trial.work, 1, 1000, False)
        with trial.daemon() as (child, _, _):
            owner = execution(home, child)
        path = record_path(home)
        pending = json.loads(path.read_bytes())
        pending.update(lastStatus="running", ownerExecutionId=owner["executionId"], ownerServerId=owner["serverId"])
        path.write_text(json.dumps(pending))
        with self.assertRaisesRegex(Failure, "not persisted"):
            check_recovered(json.loads(path.read_bytes()), owner, None)
        with trial.daemon():
            actual = json.loads(record_path(home).read_bytes())
            check_recovered(actual, owner, None)
        for key in ("ownerExecutionId", "ownerServerId", "lastError"):
            with self.subTest(key=key), self.assertRaises(Failure):
                check_recovered({**actual, key: "wrong"}, owner, None)
        with self.assertRaisesRegex(Failure, "not idempotent"):
            check_recovered(dict(actual, updatedAt=pending["updatedAt"]), owner, actual)


if __name__ == "__main__":
    unittest.main()
