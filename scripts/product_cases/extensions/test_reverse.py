"""Offline negative controls for the RP-13L discovery step, not a parity suite."""

import unittest

from scripts.product_cases.extensions.reverse import Gap, differences


class ReverseDiscovery(unittest.TestCase):
    def test_both_directions_even_when_counts_match(self):
        node = [("command", "agent ls", True), ("command", "wait", True)]
        rust = [("command", "agent ls", True), ("command", "agent surprise", True)]
        self.assertEqual(differences(node, rust), [
            Gap("command", "agent surprise", "rust_only"),
            Gap("command", "wait", "node_only"),
        ])

    def test_new_event_and_extra_response_field(self):
        common = [("response", "list", {"items": []})]
        rust = [("event", "unexpected", {}), ("response", "list", {"items": [], "next": None})]
        self.assertEqual(differences(common, rust), [
            Gap("event", "unexpected", "rust_only"),
            Gap("response", "list", "changed"),
        ])

    def test_do_not_erase_semantic_changes(self):
        for surface, key, before, after in [
            ("default", "enabled", False, True),
            ("default", "enabled", False, 0),
            ("default", "options", {}, {"enabled": None}),
            ("capability", "features", {"available": True}, {"available": 1}),
            ("alias", "ls", "agent ls", "workspace ls"),
            ("events", "turn", ["start", "end"], ["end", "start"]),
            ("events", "turn", ["start", "end"], ["start", "start", "end"]),
        ]:
            with self.subTest(surface=surface, key=key, before=before, after=after):
                self.assertEqual(differences([(surface, key, before)], [(surface, key, after)]),
                                 [Gap(surface, key, "changed")])

    def test_added_null_is_not_absence(self):
        node = [("command", "ls", True)]
        self.assertEqual(differences(node, node + [("default", "ls", None)]),
                         [Gap("default", "ls", "rust_only")])

    def test_inventory_and_object_key_order_are_not_event_order(self):
        node = [("config", "a", {"x": 1, "y": 2}), ("config", "b", [2, 1])]
        rust = [("config", "b", [2, 1]), ("config", "a", {"y": 2, "x": 1})]
        self.assertEqual(differences(node, rust), [])

    def test_invalid_inventory_does_not_become_an_empty_diff(self):
        valid = [("command", "ls", True)]
        for invalid in ([], valid * 2, [("", "ls", True)], [("command", " ", True)],
                        [("default", "limit", float("nan"))]):
            for left, right in ((invalid, valid), (valid, invalid)):
                with self.subTest(left=left, right=right), self.assertRaises(ValueError):
                    differences(left, right)
