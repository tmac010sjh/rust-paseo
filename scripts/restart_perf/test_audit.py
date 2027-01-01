"""Gate invariants. Measurement mutations use an actual trial, never a fake CLI."""
import asyncio
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import os
from pathlib import Path
import re
import tempfile
import time
import unittest

from audit import HASHES, PAIRS, analyze, budget, describe, schedule, summarize_metric, validate
from build import BASE, copy_pin, pin_metadata, source
from fixture import WIDTH, Failure, agent, check_page_metadata, check_split, page, seed, split_page
from measure import HERE, Trial, canonical_epoch, connection, raw_tail, run
from observe import record_boundary
from verify import (HEAVY_JOB, HEAVY_JOBS, HEAVY_PATTERN, audit_window, compiler_count, cpu_ticks,
                    eligible, idle_fraction, process_count, quiet_window)


class BudgetTests(unittest.TestCase):
    def test_independent_windows_do_not_bridge_builds(self):
        self.assertTrue(eligible([.75, .75], [0, 0, 0]))
        self.assertTrue(eligible([.4, .75, .8], [3, 0, 0, 0]))
        for builds in ([1, 0, 0], [0, 2, 0], [0, 0, 1], [0, 0]):
            with self.subTest(builds=builds):
                self.assertFalse(eligible([.8, .9], builds))
        self.assertFalse(eligible([.8, .749, .9], [0, 0, 0, 0]))

    def test_formal_window_needs_every_compiler_boundary(self):
        report = dict(preflight_idle_5s=[.5, .75, .8], preflight_compilers=[2, 0, 0, 0],
                      sampling_compilers=[0] * (PAIRS + 1))
        audit_window(report)
        for field, reason in (("preflight_compilers", "quiet window"), ("sampling_compilers", "sampling window")):
            counts = report[field]
            for invalid in (None, counts[:-1], counts + [0]):
                with self.subTest(field=field, invalid=invalid), self.assertRaisesRegex(Failure, reason):
                    audit_window({**report, field: invalid})
            for i, count in enumerate(counts):
                if count:
                    continue  # A build before the qualifying intervals is allowed.
                for value in (1, -1, False, 0.0):
                    broken = counts.copy()
                    broken[i] = value
                    with self.subTest(field=field, i=i, value=value), self.assertRaisesRegex(Failure, reason):
                        audit_window({**report, field: broken})

    def test_process_counter_on_local_host(self):
        # Read our own process name. Neither the test nor its pass condition requires an active build.
        name = Path("/proc/self/comm").read_text().strip()
        self.assertGreaterEqual(compiler_count(name), 1)
        self.assertEqual(compiler_count("^$"), 0)
        self.assertEqual(process_count("-f", "^$"), 0)
        with self.assertRaisesRegex(Failure, "process count failed"):
            process_count("-f", "[")

    def test_observer_records_conflict_before_rejecting_it(self):
        self.assertEqual(HEAVY_JOBS, ("mixed_soak", "release_load"))
        for job in HEAVY_JOBS:
            command = f"python3 -B scripts/{job}/verify.py"
            self.assertRegex(command, HEAVY_JOB)
            self.assertEqual([name for name in HEAVY_JOBS
                              if re.search(HEAVY_PATTERN.format(name), command)], [job])
        self.assertNotRegex("python3 -B scripts/restart_perf/verify.py", HEAVY_JOB)
        ticks = cpu_ticks()
        for mixed, load in ((0, 0), (1, 0), (0, 1), (2, 1)):
            for idle in (None, .99):
                evidence = StringIO()
                jobs = dict(mixed_soak=mixed, release_load=load)
                with self.subTest(jobs=jobs, idle=idle), redirect_stdout(evidence):
                    if mixed or load:
                        with self.assertRaisesRegex(Failure, "mixed soak or release load"):
                            record_boundary("test", ticks, idle, jobs, 1, 2)
                    else:
                        record_boundary("test", ticks, idle, jobs, 1, 2)
                    self.assertEqual(json.loads(evidence.getvalue()),
                                     dict(at="test", ticks=list(ticks), idle=idle, **jobs, cargo=1, rustc=2))

    def test_preflight_cpu_accounting(self):
        before = cpu_ticks()
        time.sleep(.1)
        self.assertTrue(0 <= idle_fraction(before, cpu_ticks()) <= 1)
        start = (0,) * 8
        # iowait and steal are not idle.
        self.assertEqual(idle_fraction(start, (1, 0, 1, 75, 11, 0, 0, 12)), .75)
        for end in (start, (2, 0, 0, -1, 0, 0, 0, 0)):
            with self.assertRaises(Failure):
                idle_fraction(start, end)
        self.assertTrue(quiet_window([.1, .75, .9]))
        for history in ([], [1.0], [.99, .74, .99], [.99, .75, .74], [1.0] * 37, [float('nan'), 1.0]):
            self.assertFalse(quiet_window(history))

    def test_nearest_rank_and_dispersion(self):
        self.assertEqual(describe(list(range(1, 21))), dict(n=20, median=10.5, p95=19, min=1,
                                                             max=20, iqr=9.5, mad=5))
        with self.assertRaises(Failure):
            describe([1] * 19)

    def test_time_limits_inclusive_to_the_nanosecond(self):
        # Exercise the actual ns conversion on a diagnostic, outside any formal schedule.
        row = json.loads((HERE / "evidence/round9-smoke.jsonl").read_text().splitlines()[0])
        row["points"]["ready"]["ns"] = 1
        row["points"]["list"]["ns"] = 2

        def duration(ns, name):
            row["points"]["tail"]["ns"] = ns + 2 if name == "tail_ms" else ns
            return validate(row)[name]

        for name in ("tail_ms", "to_tail_ms"):
            for low, high, upper_count, reason in (
                    (10_000_005, 12_000_006, 20, "median regression"),
                    (30_000_020, 40_500_027, 2, "p95 regression"),
                    (10_000_020, 16_000_032, 7, "unstable time"),
                    (10_000_010, 35_000_010, 2, "unstable time"),
                    (20_000_010, 50_000_025, 2, "unstable time")):
                with self.subTest(name=name, low=low, high=high):
                    base = [duration(low, name)] * PAIRS
                    unstable = reason == "unstable time"
                    expected = ["A unstable time", "B unstable time"] if unstable else [reason]
                    for extra in (0, 1):
                        b = base[:-upper_count] + [duration(high + extra, name)] * upper_count
                        _, problems = summarize_metric(name, b if unstable else base, b)
                        self.assertEqual(problems, expected if extra else [])

        # A half-nanosecond median must not be rounded to an integer before comparison.
        a = [duration(ns, "tail_ms") for ns in (10_000_002, 10_000_003)] * 10
        b = [duration(12_000_003, "tail_ms")] * PAIRS
        stats, problems = summarize_metric("tail_ms", a, b)
        self.assertEqual(problems, [])
        report = json.loads(json.dumps(stats, allow_nan=False))
        self.assertIs(type(report["A"]["n"]), int)
        self.assertEqual(report["A"]["median"], 10.0000025)
        self.assertEqual(report["paired_median_delta"], 2.0000005)
        b[::2] = [duration(12_000_004, "tail_ms")] * 10
        self.assertEqual(summarize_metric("tail_ms", a, b)[1], ["median regression"])

    def test_control_stability_and_regressions(self):
        baseline = describe([100] * PAIRS)
        threshold = describe([120] * 18 + [135] * 2)
        self.assertEqual(budget("to_tail_ms", baseline, threshold), [])
        for values in ([121] * 20, [100] * 18 + [136] * 2):
            self.assertTrue(budget("to_tail_ms", baseline, describe(values)))
        for noisy in ([10] * 10 + [100] * 10, [10] * 18 + [36] * 2):
            noisy = describe(noisy)
            self.assertIn("A unstable time", budget("hot_tail_ms", noisy, baseline))
            self.assertIn("B unstable time", budget("list_ms", baseline, noisy))
        for key, floor in (("hwm_kib", 1024), ("rchar", 65536), ("syscr", 32), ("read_bytes", 1048576)):
            self.assertEqual(budget("tail_" + key, baseline, describe([100 + floor] * PAIRS)), [])
            self.assertTrue(budget("hot_tail_" + key, baseline, describe([101 + floor] * PAIRS)))
        self.assertIn("A unstable resources", budget("tail_hwm_kib", describe([1] * 10 + [4096] * 10), baseline))

    def test_busy_window_reports_cannot_qualify(self):
        for name in ("round6.json", "round7.json", "round8.json", "round9.json"):
            with self.subTest(name=name):
                report = json.loads((HERE / "evidence" / name).read_bytes())
                history = report["preflight_idle_5s"]
                self.assertEqual(len(history), 36)
                self.assertFalse(any(quiet_window(history[:i]) for i in range(2, len(history) + 1)))
                self.assertIs(report["passed"], False)
                with self.assertRaisesRegex(Failure, "five workloads"):
                    analyze(report["samples"])

    def test_seed_only_smoke_lacks_restart_evidence(self):
        lines = (HERE / "evidence/release-smoke.jsonl").read_text().splitlines()
        raw = next(row for row in map(json.loads, lines) if row["case"] == "10k")
        with self.assertRaisesRegex(Failure, "raw vs projected contract"):
            validate(raw)

    def test_merged_page_needs_both_cursor_pairs(self):
        lines = (HERE / "evidence/round8-smoke.jsonl").read_text().splitlines()
        old = next(row for row in map(json.loads, lines) if row["case"] == "10k_cli")
        with self.assertRaisesRegex(Failure, "merged cursor evidence"):
            validate(old)
        lines = (HERE / "evidence/round9-smoke.jsonl").read_text().splitlines()
        smoke = {row["case"]: row for row in map(json.loads, lines)}
        row = smoke["10k_cli"]
        validate(row)
        before, after = row["split_anchors"]
        for bounds in ([before], [[4998, 5000], after], [before, [4997, 4999]], [before, [4997, 5000.0]]):
            with self.subTest(bounds=bounds), self.assertRaisesRegex(Failure, "merged cursor evidence"):
                validate(dict(row, split_anchors=bounds))
        with self.assertRaisesRegex(Failure, "unexpected merged cursor evidence"):
            validate(dict(smoke["10k"], split_anchors=[before, after]))

    def test_release_smoke_cannot_be_relabelled_as_formal(self):
        lines = (HERE / "evidence/round9-smoke.jsonl").read_text().splitlines()
        smoke = {row["case"]: row for row in map(json.loads, lines)}
        self.assertEqual(len(lines), len(HASHES))
        self.assertEqual(smoke.keys(), HASHES.keys())
        for case, row in smoke.items():
            if case == "10k":
                with self.assertRaisesRegex(Failure, "raw vs projected contract"):
                    validate(row)
            else:
                validate(row)
        relabelled = [dict(smoke[case], pair=pair, arm=arm) for pair, case, arm in schedule()]
        with self.assertRaisesRegex(Failure, "diagnostic sample"):
            analyze(relabelled)

    def test_order_and_missing_samples(self):
        plan = list(schedule())
        self.assertEqual(len(plan), 200)
        for case in HASHES:
            self.assertEqual([arm for _, key, arm in plan if key == case], list("ABBA" * 10))
        for size in (0, 1, 199, 201):
            with self.subTest(size=size), self.assertRaisesRegex(Failure, "five workloads"):
                analyze([{}] * size)
        with self.assertRaisesRegex(Failure, "reordered"):
            analyze([dict(pair=0, arm="B", case="empty")] * 200)


class RealTrial(unittest.TestCase):
    def test_empty_page_requires_array_and_integer_window(self):
        async def read_empty(endpoint, home):
            async with connection(endpoint, home) as session:
                return await session.request(dict(type="fetch_agent_timeline_request", agentId=agent(0),
                                                  projection="projected", direction="tail", limit=WIDTH))

        binary = Path(os.environ["RESTART_TEST_CLI"]).resolve(strict=True)
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            trial = Trial(binary, Path(directory))
            seed(trial.home, trial.work, 1, 0, False)
            with trial.daemon() as (_, _, endpoint):
                result = asyncio.run(read_empty(endpoint, trial.home))

        def validate_page(response):
            check_page_metadata(response, 0, 0, "projected", None, 1, 0)

        validate_page(result)
        self.assertEqual(result["entries"], [])
        for invalid in ({}, ""):
            with self.subTest(entries=invalid), self.assertRaisesRegex(Failure, "entries"):
                validate_page(dict(result, entries=invalid))
        for field, seq in result["window"].items():
            for invalid in (bool(seq), float(seq)):
                with self.subTest(field=field, value=invalid), self.assertRaisesRegex(Failure, "window"):
                    validate_page(dict(result, window={**result["window"], field: invalid}))

    def test_merged_page_checks_real_cursor_and_flags(self):
        async def read_merged(endpoint, home):
            async with connection(endpoint, home) as session:
                (first, _), _ = await page(session, 0, 10000, "projected")
                return await split_page(session, first)

        binary = Path(os.environ["RESTART_TEST_CLI"]).resolve(strict=True)
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            trial = Trial(binary, Path(directory))
            seed(trial.home, trial.work, 1, 10000, True)
            with trial.daemon() as (_, _, endpoint):
                result, cursor = asyncio.run(read_merged(endpoint, trial.home))
        self.assertEqual(check_split(result, cursor), [4997, 5000])
        for key in ("startCursor", "endCursor", "hasOlder", "hasNewer", "epoch", "reset", "staleCursor",
                    "gap", "window", "direction", "projection", "agentId"):
            broken = result.copy()
            del broken[key]
            with self.subTest(missing=key), self.assertRaises(Failure):
                check_split(broken, cursor)
        for key, value in (("startCursor", dict(result["startCursor"], seq=4998)),
                           ("endCursor", dict(result["endCursor"], epoch="old")),
                           ("hasNewer", False), ("staleCursor", True), ("gap", True),
                           ("window", dict(result["window"], maxSeq=5000)), ("error", "failure")):
            with self.subTest(changed=key), self.assertRaises(Failure):
                check_split(dict(result, **{key: value}), cursor)

    def test_release_pin_rejects_mismatch(self):
        pin = pin_metadata(source(BASE))
        with self.assertRaisesRegex(Failure, "provenance"):
            pin_metadata("different source")
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            root = Path(directory)
            truncated = root / "truncated"
            with Path(os.environ["RESTART_TEST_CLI"]).open("rb") as stream:
                truncated.write_bytes(stream.read(1024))
            with self.assertRaisesRegex(Failure, "digest mismatch"):
                copy_pin(truncated, root / "bad", pin)
            link = root / "link"
            link.symlink_to(Path(os.environ["RESTART_TEST_CLI"]).resolve(strict=True))
            with self.assertRaisesRegex(Failure, "regular release"):
                copy_pin(link, root / "linked", pin)

    def trial(self, case):
        binary = Path(os.environ["RESTART_TEST_CLI"]).resolve(strict=True)
        sample = dict(case=case, arm="A", pair=0)
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            run(binary, directory, sample)
        return sample

    def test_relabeling_does_not_create_a_pair(self):
        first = self.trial("empty")
        with self.assertRaisesRegex(Failure, "reused sample"):
            analyze([first, dict(first, arm="B")] + [{}] * 198)
        with self.assertRaisesRegex(Failure, "reordered"):
            analyze([dict(first, pair=False)] + [{}] * 199)

    def test_canonical_epoch_must_change_only_on_restart(self):
        binary = Path(os.environ["RESTART_TEST_CLI"]).resolve(strict=True)
        with tempfile.TemporaryDirectory(dir=HERE) as directory:
            trial = Trial(binary, Path(directory))
            seed(trial.home, trial.work, 1, 1000, False)
            with trial.daemon() as (_, _, endpoint):
                ids, before = asyncio.run(raw_tail(endpoint, trial.home, 1000))
            with trial.daemon() as (_, _, endpoint):
                cold, after = asyncio.run(raw_tail(endpoint, trial.home, 1000))
                hot, again = asyncio.run(raw_tail(endpoint, trial.home, 1000))
        self.assertEqual(ids, cold)
        self.assertEqual(cold, hot)
        epochs = {}
        self.assertEqual(canonical_epoch(epochs, before, restarted=False), 0)
        with self.assertRaisesRegex(Failure, "canonical epoch"):
            canonical_epoch(epochs.copy(), after, restarted=False)
        with self.assertRaisesRegex(Failure, "canonical epoch"):
            canonical_epoch(epochs.copy(), before, restarted=True)
        self.assertEqual(canonical_epoch(epochs, after, restarted=True), 1)
        self.assertEqual(canonical_epoch(epochs, again, restarted=True), 1)
        with self.assertRaisesRegex(Failure, "canonical epoch"):
            canonical_epoch(epochs, before, restarted=True)

    def test_raw_trial_requires_both_projection_rejections(self):
        original = self.trial("10k")
        validate(original)
        epochs = original["canonical_epochs"]
        self.assertEqual(epochs, [0, 0, 1, 1, 1, 1])
        for index in range(len(epochs)):
            for value in (1 - epochs[index], 2, bool(epochs[index]), float(epochs[index])):
                changed = epochs.copy()
                changed[index] = value
                with self.subTest(index=index, value=value), self.assertRaisesRegex(Failure, "canonical epoch"):
                    validate(dict(original, canonical_epochs=changed))
        with self.assertRaisesRegex(Failure, "canonical epoch"):
            validate(dict(original, canonical_epochs=epochs[:-1]))
        self.assertEqual(original["projected_tail_items"], [WIDTH, WIDTH])
        self.assertEqual(original["budget_probe"],
                         [dict(rejection="INTERNAL_ERROR: projection budget", recovered=WIDTH)] * 2)
        for key in ("projected_tail_items", "budget_probe"):
            missing = original.copy()
            del missing[key]
            for broken in (missing, dict(original, **{key: original[key][:1]})):
                with self.subTest(key=key), self.assertRaisesRegex(Failure, "raw vs projected contract"):
                    validate(broken)
        for index in (0, 1):
            for field, value in ((None, WIDTH - 1), (None, float(WIDTH)), ("rejection", "timeout"),
                                 ("recovered", WIDTH - 1), ("recovered", float(WIDTH))):
                changed = deepcopy(original)
                if field is None:
                    changed["projected_tail_items"][index] = value
                else:
                    changed["budget_probe"][index][field] = value
                with self.subTest(index=index, field=field), self.assertRaisesRegex(
                        Failure, "raw vs projected contract"):
                    validate(changed)
        for key in ("projection_rejection", "restart_projection_rejection"):
            with self.assertRaisesRegex(Failure, "raw vs projected contract"):
                validate(dict(original, **{key: "INTERNAL_ERROR: projection budget"}))

    def test_trial_and_rejections(self):
        original = self.trial("1k")
        metrics = validate(original)
        with self.assertRaisesRegex(Failure, "unexpected canonical epoch"):
            validate(dict(original, canonical_epochs=[0, 0, 1, 1, 1, 1]))
        self.assertGreater(metrics["to_tail_ms"], metrics["tail_ms"])
        self.assertGreater(metrics["tail_delta_rchar"], 0)
        for index, seq in enumerate(original["anchors"][0]):
            changed = deepcopy(original)
            changed["anchors"][0][index] = float(seq)
            with self.subTest(index=index), self.assertRaisesRegex(Failure, "cursor evidence"):
                validate(changed)
        for key, value in [("anchors", [[901, 950, 952, 1000]]), ("stale_resets", 0), ("ids", []),
                           ("stale_resets", True), ("projection_rejection", "INTERNAL_ERROR: projection budget"),
                           ("restart_projection_rejection", "INTERNAL_ERROR: projection budget"),
                           ("reader", "ws_canonical"), ("phase", "timeout"), ("last_id", ""),
                           ("history_sha256", ""), ("tail_items", 0)]:
            with self.subTest(key=key), self.assertRaises(Failure):
                validate(dict(original, **{key: value}))
        for key, value in [("ns", 0), ("ns", 11 * 10**9), ("hwm_kib", 0), ("rchar", 1),
                           ("syscr", False), ("read_bytes", -1), ("rss_kib", float("nan"))]:
            broken = deepcopy(original)
            broken["points"]["tail"][key] = value
            with self.subTest(key=key), self.assertRaises(Failure):
                validate(broken)
        del original["points"]["hot_tail"]
        with self.assertRaises(Failure):
            validate(original)


if __name__ == "__main__":
    unittest.main()
