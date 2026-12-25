"""Pin the static inventory to the actual v0.21 CLI and Zod exports."""
from collections import defaultdict
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.parity import matrix as m


class InventoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        snapshot = m._load_json(Path(m.__file__).parent / "contracts.json")
        cls.pages = m._page_map(snapshot["cli"])
        cls.interfaces = snapshot["ws"]["interfaces"]
        cls.wires = {s["wire"]: s for s in cls.interfaces}

    def test_real_commander_pages_and_undocumented_rows(self):
        self.assertEqual(len(self.pages), 132)
        expected = {("host",): {"ls", "add", "update", "inspect", "enable", "disable", "rm"},
                    ("daemon", "config"): {"get", "set", "unset"},
                    ("hub", "permissions"): {"grant", "list", "revoke"}}
        binary = m._find_cli_bin(m.DEFAULT_UPSTREAM)
        for path in [*expected, ("host", "add"), ("host", "update"), ("hub",), ("plugin",)]:
            with self.subTest(path=path):
                code, out, err = m._run_help(binary, path, 20)
                self.assertEqual(code, 0)
                page = m.parse_cli_help(out or err, path)
                self.assertEqual({**page, "returncode": 0, "stderr_tail": ""}, self.pages[path])
                children = {c["name"] for c in page["commands"]} - {"help"}
                if path in expected:
                    self.assertEqual(children, expected[path])
                for child in children:
                    self.assertIn((*path, child), self.pages)
        self.assertIn(("hub", "disconnect"), self.pages)
        self.assertIn(("hub", "status"), self.pages)
        self.assertIn(("plugin", "install"), self.pages)
        self.assertNotIn(("plugin", "install|add"), self.pages)
        options = {o["id"]: o for o in self.pages["host", "add"]["options"]}
        self.assertEqual(options["--label"]["value"], "name")

    def test_snapshot_equals_full_scan_and_runtime_union_shapes(self):
        self.assertTrue(m._schema_catalog(m.DEFAULT_UPSTREAM) == self.interfaces, "WS snapshot drift")
        self.assertEqual(len(self.wires), 542)
        # Independent of declaration indentation, regexes, file selection and
        # schema names: ask the real runtime for every alternative's own keys.
        script = """
const api = await import(process.argv[1]);
const shapes = {};
for (const name of process.argv.slice(2)) {
    shapes[name] = api[name].options.map(o => [o.shape.type.value, Object.keys(o.shape)]);
}
console.log(JSON.stringify(shapes));
"""
        url = (m.DEFAULT_UPSTREAM / "protocol/dist/messages.js").as_uri()
        with tempfile.TemporaryDirectory() as home:
            result = subprocess.run(["node", "--input-type=module", "-e", script, url, *sorted(m._WIRE_UNIONS)],
                                    env={"PATH": os.environ["PATH"], "HOME": home, "PASEO_HOME": home},
                                    cwd=home, capture_output=True, text=True, timeout=20, check=True)
        shapes = json.loads(result.stdout)
        expected = defaultdict(set)
        for name, members in shapes.items():
            self.assertCountEqual((wire for wire, _ in members),
                                  (wire for wire, row in self.wires.items() if name in row["unions"]))
            for wire, keys in members:
                expected[wire].add(tuple(sorted(keys)))
        self.assertEqual(set(expected), set(self.wires))
        for wire, row in self.wires.items():
            keys = {tuple(sorted(f["path"] for f in variant["fields"] if "." not in f["path"]))
                    for variant in [row, *row.get("alternatives", [])]}
            self.assertEqual(keys, expected[wire], wire)

    def test_nested_types_do_not_become_routes_or_shadow_the_discriminator(self):
        self.assertFalse({"stdio", "forge_change_request", "thread_started"}.intersection(self.wires))
        create = self.wires["agent.create.request"]
        self.assertEqual(create["schema"], "AgentCreateRequestSchema")
        self.assertEqual([f["type"] for f in create["fields"] if f["path"] == "config.mcpServers.type"],
                         ['literal:"stdio"', 'literal:"http"', 'literal:"sse"'])
        self.assertEqual(len(self.wires["daemon.clients.list.request"]["fields"]), 4)
        self.assertEqual(sum(wire.startswith("hosts.") for wire in self.wires), 18)
        self.assertEqual(self.wires["hosts.list.request"]["source"]["path"], "protocol/dist/hosts.d.ts")
        fields = m._field_map(self.wires["hosts.list.response"]["fields"])
        self.assertEqual(fields["payload.directory.hosts"]["type"], "array")
        self.assertEqual(fields["payload.directory.hosts.metadata"]["type"], "record")
        self.assertFalse(fields["payload.directory.self.label"]["nullable"])
        self.assertTrue(fields["payload.directory.hosts.label"]["nullable"])
        self.assertEqual(self.wires["schedule/list"]["kind"], "request")
        self.assertEqual(self.wires["schedule/list/response"]["kind"], "response")

    def test_opaque_rust_object_is_not_evidence_of_missing_children(self):
        wire = "hosts.add.request"
        row = self.wires[wire]
        top = [f for f in row["fields"] if "." not in f["path"]]
        rust = {"wire_names": [wire], "routes": {wire: [{}]}, "fields": {wire: top}}
        items, repairs = m.compare_ws([row], rust)
        self.assertEqual(items[0]["status"], "unverified")
        self.assertEqual(items[0]["field_diff"]["missing"], [])
        self.assertIn("input.connection", items[0]["field_diff"]["unverified"])
        self.assertFalse(repairs)
