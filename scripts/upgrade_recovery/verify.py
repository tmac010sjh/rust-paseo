#!/usr/bin/env python3
"""Offline process-crash drill against the checkout's real Deployment implementation."""

from collections import Counter
import json
import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from release import deploy
from fixtures import check_state, equal, leftovers, package
from interrupt import interrupt


BASELINES = {"first": "", "upgrade": "AB", "rollback": "ABC", "prune": "ABC"}
TARGET = {"first": "A-", "upgrade": "CB", "rollback": "BC"}


def checkpoints(operation):
    """Expected boundary, current+previous, versions, last audit, and durable phase."""
    if operation == "prune":
        yield "prune.before-rename", "CB", "ABC", "verified", "prune"
        for point in ("isolated", "before-unlink", "binary-unlinked", "version-removed"):
            yield "prune." + point, "CB", "BC", "verified", "prune"
        yield "audit.pruned", "CB", "BC", "pruned", None
        return

    before = BASELINES[operation][-2:][::-1] or "--"
    after = TARGET[operation]
    if operation == "rollback":
        versions, last, intent = "ABC", "rollback_requested", "rollback"
        yield "audit.rollback_requested", before, versions, last, None
    else:
        last, intent = "install_requested", "install"
        for point in ("audit.install_requested", "stage.binary-synced", "stage.ready"):
            yield point, before, BASELINES[operation], last, None
        versions = BASELINES[operation] + after[0]
        yield "stage.published", before, versions, last, None
    if operation == "first":
        yield "current.linked", before, versions, last, None
        yield "current.replaced", before, versions, last, None
        last = "adopted"
        yield "audit.adopted", before, versions, last, None
    else:
        yield "pin.old", before, versions, last, "cleanup"
    yield "pin.target", before, versions, last, "cleanup"
    if operation != "first":
        yield "pin.prior", before, versions, last, "cleanup"
    yield "switch.intent", before, versions, last, intent
    yield "audit.switching", before, versions, "switching", intent
    pending = before[0] * 2
    if operation != "first":
        yield "previous.linked", before, versions, "switching", intent
        yield "previous.replaced", pending, versions, "switching", intent
    yield "entry.linked", pending, versions, "switching", intent
    yield "entry.replaced", after, versions, "switching", intent
    yield "audit.switched", after, versions, "switched", intent
    yield "audit.verified", after, versions, "verified", intent
    yield "pin.target-removed", after, versions, "verified", "cleanup"


def interrupted_objects(d, packages, operation, point, phase):
    """Check the raw transaction before taking the recovery lock. Return unowned leftovers."""
    observed = leftovers(d)
    if phase == "prune":
        record = json.loads(d.prune_journal.read_bytes())
        equal(record["version"], packages["A"].directory, "isolated version")
        expected = {d.prune_journal.name}
        if point not in ("prune.before-rename", "prune.version-removed"):
            expected.add(d.trash.name)
            names = {p.name for p in d.trash.iterdir()}
            if point == "prune.binary-unlinked":
                equal(names <= packages["A"].members.keys() - {deploy.BINARY}, True, "torn trash")
            else:
                equal(names, set(packages["A"].members), "isolated members")
            for name in names:
                equal((d.trash / name).read_bytes(), packages["A"].members[name], "trash content")
    elif phase:
        equal(json.loads(d.journal.read_bytes())["phase"], phase, "switch phase")
        before = BASELINES[operation][-2:][::-1] or "--"
        pins = {"old": before[0], "target": TARGET[operation][0], "prior": before[1]}
        expected = {d.journal.name}
        for name, tag in pins.items():
            if tag != "-" and not (point == "pin.target-removed" and name != "prior"):
                path = d.pins[name]
                expected.add(path.name)
                equal(path.is_symlink(), False, "pin type")
                equal(path.samefile(d.versions / packages[tag].directory / deploy.BINARY), True, name)
            if point == "pin." + name:
                break
        if point in ("previous.linked", "entry.linked"):
            expected.add(deploy.NEXT_LINK)
            pin = d.pins["old" if point == "previous.linked" else "target"]
            equal((d.root / deploy.NEXT_LINK).samefile(pin), True, "pending publication")
    else:
        # Random staging names have no transaction owner and must not be deleted by recovery.
        expected = {"stage.binary-synced": [".stage"], "stage.ready": [".stage"],
                    "current.linked": [".current"]}.get(point, [])
        equal([name.rsplit("-", 1)[0] for name in observed], expected, "unowned objects")
        return observed
    equal(set(observed), expected, "transaction objects")
    return {}


def prune(d, packages, pair, versions):
    kept = "".join(sorted(set(pair) - {"-"}))
    removed = sorted(set(versions) - set(kept))
    equal(sorted(d.prune(keep=0)), sorted(packages[t].directory for t in removed), "pruned")
    check_state(d, packages, pair, kept, "pruned")
    return "pruned=" + ("".join(removed) or "-")


def retry(d, packages, operation, pair, versions, linked, confirm):
    if operation == "prune":
        result = prune(d, packages, "CB", versions)
        packages["A"].install(d)
        check_state(d, packages, "AC", "ABC", "verified")
        return result + " install=AC(verified) " + prune(d, packages, "AC", "ABC")

    target = TARGET[operation]
    if operation == "rollback":
        # Inspect and prune must not consume a pending rollback acknowledgement.
        result = prune(d, packages, pair, versions)
        d.rollback(service=None)
        action = "rollback_confirmed" if confirm else "verified"
        check_state(d, packages, target, "BC", action)
        result += f" rollback={target}({action})"
    else:
        if pair == "--":
            try:
                d.prune(keep=0)
            except deploy.DeployError as error:
                reason = "a current executable" if linked else "a managed current entry"
                equal(str(error), "prune requires " + reason, "prune refusal")
            else:
                raise AssertionError("prune accepted an unpublished entry")
        packages[target[0]].install(d)
        action = "unchanged" if pair == target else "verified"
        versions = BASELINES[operation] + target[0]
        check_state(d, packages, target, versions, action)
        result = f"install={target}({action}) " + prune(d, packages, target, versions)
    if operation != "first":
        d.rollback(service=None)
        check_state(d, packages, target[::-1], "BC", "verified")
        result += " new-rollback=" + target[::-1]
    return result


def exercise(root, packages, operation, point, pair, versions, last, phase):
    baseline = BASELINES[operation]
    d = deploy.Deployment(root)
    for tag in baseline:
        packages[tag].install(d)
    before = baseline[-2:][::-1] or "--"
    if baseline:
        check_state(d, packages, before, baseline, "verified")
    actions = {"first": lambda: packages["A"].install(d),
               "upgrade": lambda: packages["C"].install(d),
               "rollback": lambda: d.rollback(service=None),
               "prune": lambda: d.prune(keep=0)}
    interrupt(d, point, actions[operation])

    d = deploy.Deployment(root)
    linked = not (operation == "first" and last == "install_requested" and point != "current.replaced")
    check_state(d, packages, pair, versions, last, linked=linked)
    orphans = interrupted_objects(d, packages, operation, point, phase)

    # A rollback commits on publishing intent; installs commit on replacing the entry.
    confirm = operation == "rollback" and (phase == "rollback" or point == "pin.target-removed")
    if phase in ("install", "rollback"):
        last = "switch_recovered"
        if confirm:
            pair = TARGET[operation]
        elif pair != TARGET[operation]:
            pair = before
    with d.locked() as receipt:
        equal(receipt is not None, confirm, "pending rollback confirmation")
        check_state(d, packages, pair, versions, last, linked=linked)
    expected = dict(orphans)
    if confirm:
        expected[d.journal.name] = d.journal.stat().st_ino
    equal(leftovers(d), expected, "objects after locked recovery")
    result = retry(d, packages, operation, pair, versions, linked, confirm)
    equal(leftovers(d), orphans, "objects after retry and prune")
    return f"recovered={pair} {result} unowned={len(orphans)}"


def main():
    if len(sys.argv) != 1:
        raise SystemExit("This drill accepts no arguments.")
    counts = Counter()
    with tempfile.TemporaryDirectory(prefix="upgrade-recovery-", dir="/tmp") as tmp:
        os.environ.clear()
        os.environ.update(HOME=tmp, PASEO_HOME=tmp, TMPDIR=tmp, PATH="/usr/bin:/bin", PI_OFFLINE="1")
        tempfile.tempdir = tmp
        home = Path(tmp)
        packages = {t: package(home, t) for t in "ABC"}
        print("SIGKILL | pair=current/previous, -=absent | locked recovery and retry")
        for operation in BASELINES:
            for row in checkpoints(operation):
                point, pair, versions, last, phase = row
                print(f"{operation:8} {point:25} ", end="", flush=True)
                with tempfile.TemporaryDirectory(dir=home) as root:
                    result = exercise(Path(root), packages, operation, *row)
                print(f"{pair} versions={versions or '-'} log={last} phase={phase or '-'} | {result}")
                counts[operation] += 1
    print(f"PASS: {sum(counts.values())} confirmed child SIGKILLs {dict(counts)}; service=None")


if __name__ == "__main__":
    main()
