"""Hand-written oracles in seconds. None in the maximum column is not zero."""

from dataclasses import replace
import unittest

import yaml

from replay import ALERTS, BACKLOG, RSS, SECOND, Point, Scrape, parse_rules, replay

LIMIT = 35 * 1024 * 1024
HIGH = LIMIT + 1


def sample(t, queue=None, rss=None, *, job="pool", instance="a", boot=1):
    return Scrape(t * SECOND, job, instance, boot, queue, rss)


class RuleTests(unittest.TestCase):
    def test_current_contract(self):
        rules = parse_rules(ALERTS.read_text())
        self.assertEqual({r.name: (r.threshold, r.hold_ns) for r in rules},
                         {BACKLOG: (16, 300 * SECOND), RSS: (LIMIT, 600 * SECOND)})

    def test_values_and_duration_come_from_yaml(self):
        text = """groups:
- name: example
  rules:
  - alert: PaseoPersistentBacklog
    expr: max by (job) (paseo_daemon_queue_depth) > 3 * 7
    for: 2s
  - alert: PaseoResidentMemoryHigh
    expr: max by (job) (paseo_daemon_process_rss_bytes) > 40
    for: 1h
"""
        rules = parse_rules(text)
        traces = replay(rules, [sample(0, 21, 41), sample(1, 22, 40)], [0, SECOND, 3 * SECOND])
        self.assertEqual([p.state for p in traces["pool", BACKLOG]], ["inactive", "pending", "firing"])
        self.assertEqual([p.state for p in traces["pool", RSS]], ["pending", "inactive", "inactive"])
        self.assertEqual(rules[1].hold_ns, 3600 * SECOND)

    def test_reject_missing_duplicate_or_unsupported_target_rules(self):
        config = yaml.safe_load(ALERTS.read_text())
        group = config["groups"][0]
        original = group["rules"]
        queue = next(r for r in original if r.get("alert") == BACKLOG)
        others = [r for r in original if r != queue]
        for updates in ({"for": "0m"}, {"for": "-1m"}, {"keep_firing_for": "1m"},
                        {"labels": {"job": "other"}},
                        {"expr": queue["expr"].replace(">", ">=")},
                        {"expr": queue["expr"].replace("job", "instance")},
                        {"expr": queue["expr"].replace("queue_depth", "process_rss_bytes")},
                        {"expr": queue["expr"] + " or vector(1)"}):
            group["rules"] = others + [queue | updates]
            with self.subTest(updates=updates), self.assertRaises(ValueError):
                parse_rules(yaml.safe_dump(config))
        for entries in (others, original + [queue]):
            group["rules"] = entries
            with self.assertRaises(ValueError):
                parse_rules(yaml.safe_dump(config))
        with self.assertRaises(ValueError):
            parse_rules("groups: []\ngroups: []\n")


class TimelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rules = parse_rules(ALERTS.read_text())

    def expect(self, scrapes, alert, rows, job="pool"):
        # Each row: evaluation second, job max, state, first true evaluation,
        # firing -> inactive edge. No expected value is calculated by replay.
        ticks = [row[0] * SECOND for row in rows]
        trace = replay(self.rules, scrapes, ticks)[job, alert]
        for actual, (t, value, state, since, resolved) in zip(trace, rows, strict=True):
            with self.subTest(job=job, alert=alert, t=t):
                self.assertEqual(actual, Point(t * SECOND, value, state,
                                               None if since is None else since * SECOND, resolved))

    def test_queue_irregular_evaluations_recovery_and_refire(self):
        # First over-limit scrape is at 5, but the first true evaluation is 9.
        scrapes = [sample(2, 16), sample(5, 17), sample(240, 20), sample(315, 16),
                   sample(320, 17), sample(500, 18), sample(640, 0)]
        self.expect(scrapes, BACKLOG, [
            (0, None, "inactive", None, False),
            (2, 16, "inactive", None, False),
            (9, 17, "pending", 9, False),
            (308, 20, "pending", 9, False),
            (309, 20, "firing", 9, False),
            (314, 20, "firing", 9, False),
            (315, 16, "inactive", None, True),
            (316, 16, "inactive", None, False),
            (320, 17, "pending", 320, False),
            (619, 18, "pending", 320, False),
            (623, 18, "firing", 320, False),
            (640, 0, "inactive", None, True),
        ])

    def test_rss_bytes_exact_threshold_and_duration(self):
        scrapes = [sample(0, rss=LIMIT), sample(1, rss=HIGH), sample(200, rss=HIGH),
                   sample(400, rss=HIGH), sample(602, rss=LIMIT), sample(605, rss=HIGH)]
        self.expect(scrapes, RSS, [
            (0, LIMIT, "inactive", None, False),
            (1, HIGH, "pending", 1, False),
            (301, HIGH, "pending", 1, False),
            (600, HIGH, "pending", 1, False),
            (601, HIGH, "firing", 1, False),
            (602, LIMIT, "inactive", None, True),
            (605, HIGH, "pending", 605, False),
        ])

    def test_rss_handoff_then_expiry_and_full_hold_before_refire(self):
        # Losing the larger series does not stop the job timer while b is high.
        # Once b expires, a's next boot needs a fresh ten minutes above limit.
        scrapes = [sample(0, rss=HIGH + 1), sample(270, rss=HIGH, instance="b"),
                   sample(275), sample(550, rss=HIGH, instance="b"),
                   sample(851, rss=HIGH, boot=2), sample(1140, rss=HIGH, boot=2),
                   sample(1420, rss=HIGH, boot=2), sample(1452, rss=LIMIT, boot=2)]
        self.expect(scrapes, RSS, [
            (0, HIGH + 1, "pending", 0, False),
            (270, HIGH + 1, "pending", 0, False),
            (275, HIGH, "pending", 0, False),
            (550, HIGH, "pending", 0, False),
            (599, HIGH, "pending", 0, False),
            (600, HIGH, "firing", 0, False),
            (849, HIGH, "firing", 0, False),
            (850, None, "inactive", None, True),
            (851, HIGH, "pending", 851, False),
            (1140, HIGH, "pending", 851, False),
            (1420, HIGH, "pending", 851, False),
            (1450, HIGH, "pending", 851, False),
            (1451, HIGH, "firing", 851, False),
            (1452, LIMIT, "inactive", None, True),
        ])

    def test_no_marker_lookback_expiry_before_and_after_firing(self):
        scrapes = [sample(0, 19), sample(320, 17), sample(500, 18), sample(803, 19)]
        self.expect(scrapes, BACKLOG, [
            (0, 19, "pending", 0, False),
            (299, 19, "pending", 0, False),
            (300, None, "inactive", None, False),
            (320, 17, "pending", 320, False),
            (620, 18, "firing", 320, False),
            (799, 18, "firing", 320, False),
            (800, None, "inactive", None, True),
            (803, 19, "pending", 803, False),
        ])

    def test_missing_rss_then_failed_scrape(self):
        scrapes = [sample(t, 17, HIGH) for t in (0, 200, 400, 600)]
        scrapes.extend([sample(601, 18), sample(602, 19, HIGH), sample(603), sample(604, 0, 0)])
        self.expect(scrapes, RSS, [
            (0, HIGH, "pending", 0, False),
            (300, HIGH, "pending", 0, False),
            (600, HIGH, "firing", 0, False),
            (601, None, "inactive", None, True),
            (602, HIGH, "pending", 602, False),
            (603, None, "inactive", None, False),
            (604, 0, "inactive", None, False),
        ])
        self.expect(scrapes, BACKLOG, [
            (0, 17, "pending", 0, False),
            (300, 17, "firing", 0, False),
            (600, 17, "firing", 0, False),
            (601, 18, "firing", 0, False),
            (602, 19, "firing", 0, False),
            (603, None, "inactive", None, True),
            (604, 0, "inactive", None, False),
        ])

    def test_restart_with_and_without_an_evaluation_in_the_outage(self):
        scrapes = [sample(0, 25), sample(250), sample(270, 20, boot=2),
                   sample(550, boot=2), sample(560, 17, boot=3)]
        self.expect(scrapes, BACKLOG, [
            (0, 25, "pending", 0, False),
            (255, None, "inactive", None, False),
            (270, 20, "pending", 270, False),
            (300, 20, "pending", 270, False),
            (569, 17, "pending", 270, False),
            (570, 17, "firing", 270, False),
        ])

    def test_staggered_instances_handoff_and_independent_jobs(self):
        # a expires exactly at 300, but b has already taken over the same job.
        scrapes = [sample(0, 30), sample(60, 16, instance="b"), sample(285, 17, instance="b"),
                   sample(305, 1), sample(310, instance="b"),
                   sample(100, 90, job="other"), sample(301, 91, job="other")]
        shuffled = [*reversed(scrapes), *scrapes]
        self.expect(shuffled, BACKLOG, [
            (0, 30, "pending", 0, False),
            (100, 30, "pending", 0, False),
            (299, 30, "pending", 0, False),
            (300, 17, "firing", 0, False),
            (305, 17, "firing", 0, False),
            (310, 1, "inactive", None, True),
            (400, 1, "inactive", None, False),
        ])
        self.expect(shuffled, BACKLOG, [
            (0, None, "inactive", None, False),
            (100, 90, "pending", 100, False),
            (300, 90, "pending", 100, False),
            (310, 91, "pending", 100, False),
            (400, 91, "firing", 100, False),
        ], job="other")

    def test_invalid_events_or_clock(self):
        first = sample(0, 17, boot=2)
        for other in (sample(0, 18, boot=2), sample(0, 17, boot=3), sample(1, 19)):
            with self.assertRaises(ValueError):
                replay(self.rules, [other, first], [0])
        for ticks in ([1, 1], [2, 1], [-1], [True], [0.5]):
            with self.assertRaises(ValueError):
                replay(self.rules, [first], ticks)
        for fields in ({"rss": -1}, {"queue": True}, {"rss": float("nan")}, {"generation": 0},
                       {"at_ns": -1}, {"job": ""}, {"instance": ""}):
            with self.assertRaises(ValueError):
                replace(first, **fields)


if __name__ == "__main__":
    unittest.main()
